//! The engine: listens for paired computers and sends files and folders to them.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout, timeout_at};

use crate::activity::{ActivityEntry, ActivityLog, ActivityResult, Direction};
use crate::settings::{Settings, SettingsStore};
use crate::discovery::{self, Announcement, Discovery, MdnsDiscovery};
use crate::gate::Gate;
use crate::identity::Identity;
use crate::pairing::{self, Pairing};
use crate::secrets::SecretBackend;
use crate::secure;
use crate::store::{Peer, Store};
use crate::transfer;
use crate::transfer::receive::Receiving;
use crate::transfer::send::{Outcome, SendPlan};
use crate::types::{
    Clock, Event, EventSink, PairTarget, PairingCandidate, PeerId, PeerStatus, SendId,
    WaitingItem, WaitingState,
};
use crate::queue::{self, Queue};
use crate::wire::TransferId;
use tokio::task::AbortHandle;

/// How long a new connection has, from the moment it arrives, to pass the peer gate or claim a
/// pairing. One deadline covers every wait before that point.
const UNPROVEN_DEADLINE: Duration = Duration::from_secs(15);
/// How often the background task looks for changes.
const TICK: Duration = Duration::from_millis(500);
/// How often every paired computer is checked again, whether or not anything seemed to change.
const REFRESH_EVERY: Duration = Duration::from_secs(15);
/// The longest one check of one address may take.
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
/// How long a computer that is not paired is left alone after it has been seen once.
const STRANGER_MEMORY: Duration = Duration::from_secs(60);
/// How long a send waits for a computer it has no address for, looking every 100 ms.
const LOOK_FOR: Duration = Duration::from_secs(5);
const LOOK_EVERY: Duration = Duration::from_millis(100);
/// How many probes run at once, and the most computers and addresses looked at in one pass.
const MAX_PROBES: usize = 8;
const MAX_INSTANCES: usize = 32;
const MAX_ADDRS_PROBED: usize = 8;
/// A whole pass ends by this time, whatever is still waiting.
const PASS_LIMIT: Duration = Duration::from_secs(20);
/// Silent computers are looked at again after 15 s, then 30 s, doubling up to this.
const SILENT_BACKOFF_BASE: Duration = Duration::from_secs(15);
const SILENT_BACKOFF_MAX: Duration = Duration::from_secs(300);
/// How often a failed start of discovery is tried again.
const DISCOVERY_RETRY: Duration = Duration::from_secs(3);
/// A TXT value is limited to 255 bytes.
const MAX_ANNOUNCED_NAME_BYTES: usize = 200;

pub struct EngineConfig {
    pub data_dir: PathBuf,
    pub device_name: String,
    pub secrets: SecretBackend,
    /// The port to try first. Any free port is used when it is taken, and 0 asks for one directly.
    pub listen_port: u16,
    /// Whether to announce this computer on the local network and look for others. Off, only
    /// addresses already remembered or given by hand are used.
    pub discovery: bool,
    /// Seeds the receive folder setting on first start only. Absent, it is the system Downloads
    /// folder plus `Nearby`. After that the setting is the one that counts.
    pub receive_folder: Option<PathBuf>,
    /// Tests supply one they can move.
    pub clock: Arc<dyn Clock>,
    /// Test use only; the app and the command line always leave this false. Engines in a test
    /// share one computer, so a discovered address is reached at 127.0.0.1 on the announced port,
    /// while finding it still goes over real multicast. That keeps tests off the computer's
    /// firewall list, which knows each test program by a name that changes with its dependencies.
    pub same_machine_for_tests: bool,
}

/// Marks the engine as quitting before the runtime is dropped, however the engine goes away.
struct QuitGuard(Arc<Shared>);

impl Drop for QuitGuard {
    fn drop(&mut self) {
        self.0.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

pub struct Engine {
    _quit: QuitGuard,
    runtime: Runtime,
    port: u16,
    shared: Arc<Shared>,
}

struct Shared {
    identity: Identity,
    store: Store,
    settings: SettingsStore,
    activity: ActivityLog,
    receiving: Receiving,
    sink: Arc<dyn EventSink>,
    pairing: Pairing,
    clock: Arc<dyn Clock>,
    port: u16,
    instance: String,
    /// How to start looking for computers, when this engine is meant to.
    start_discovery: Option<DiscoveryFactory>,
    discovery: Mutex<Option<Arc<dyn Discovery>>>,
    /// Why discovery is not running, when it was asked for and could not start.
    discovery_problem: Mutex<Option<String>>,
    same_machine_for_tests: bool,
    announced: Mutex<Option<Announcement>>,
    gate: Gate,
    /// What the last check found. Reading it never touches the network.
    reach: Mutex<HashMap<PeerId, Reach>>,
    /// What the app was last told, so `Event::PeersChanged` is raised only for a real change.
    shown: Mutex<Vec<(PeerId, String, bool)>>,
    network: Mutex<[u8; 16]>,
    /// Where each paired computer last connected from. Only a place to look: the address is
    /// trusted for sending only after a handshake there proves the paired key.
    heard_from: Mutex<HashMap<PeerId, IpAddr>>,
    /// Asks the background task for a pass. Many asks before it starts make one pass.
    wake: Notify,
    /// What the last passes learned about each announced computer.
    memory: Mutex<HashMap<String, Memory>>,
    probe_slots: Semaphore,
    passes: std::sync::atomic::AtomicU64,
    queue: Queue,
    /// Seals waiting text on disk.
    text_key: [u8; 32],
    /// Set when the engine is quitting: a try cut short then is not a failure.
    stopping: std::sync::atomic::AtomicBool,
    /// Wakes the dispatcher: a computer became reachable, or a send was added or finished.
    dispatch: Notify,
    /// The send under way for each computer. One at a time per computer.
    active: Mutex<HashMap<PeerId, (SendId, AbortHandle)>>,
    /// When an interrupted send may be tried again, and how many tries it has had.
    retry: Mutex<HashMap<SendId, (Instant, u32)>>,
    /// Sends whose skipped entries the app has already been told about.
    skipped_told: Mutex<HashSet<SendId>>,
}

/// Starts looking for computers. Called again later if it fails.
pub type DiscoveryFactory = Box<dyn Fn() -> Result<Arc<dyn Discovery>> + Send + Sync>;

#[derive(Clone, Copy)]
enum Memory {
    /// A paired key answered there.
    Paired,
    /// Another key answered. Left alone for a while.
    Stranger(PeerId, Instant),
    /// Nothing answered, this many passes in a row.
    Silent(u32, Instant),
}

/// What one pass has learned so far.
struct Pass {
    network: [u8; 16],
    peers: HashSet<PeerId>,
    answered: Mutex<HashMap<SocketAddr, Option<PeerId>>>,
    verified: Mutex<HashSet<PeerId>>,
}

#[derive(Clone, Copy, Default)]
struct Reach {
    /// Where a handshake with the pinned key just succeeded.
    addr: Option<SocketAddr>,
    last_seen: Option<SystemTime>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Engine {
    pub fn start(cfg: EngineConfig, sink: Arc<dyn EventSink>) -> Result<Engine> {
        let factory: Option<DiscoveryFactory> = cfg.discovery.then(|| {
            Box::new(|| MdnsDiscovery::start().map(|found| Arc::new(found) as Arc<dyn Discovery>))
                as DiscoveryFactory
        });
        Engine::start_with(cfg, sink, factory)
    }

    /// Like [`Engine::start`], with another way to start looking for computers (or none). The
    /// factory is called again every few seconds for as long as it fails.
    pub fn start_with(
        cfg: EngineConfig,
        sink: Arc<dyn EventSink>,
        start_discovery: Option<DiscoveryFactory>,
    ) -> Result<Engine> {
        let store = Store::open(&cfg.data_dir)?;
        let (settings, settings_problem) = SettingsStore::open(&cfg.data_dir, cfg.receive_folder);
        let activity = ActivityLog::open(&cfg.data_dir, cfg.clock.clone());
        for problem in settings_problem.into_iter().chain(store.check().err().map(|e| format!("{e:#}"))) {
            activity.record(Direction::Problem, None, Vec::new(), 0, ActivityResult::Failed, &problem);
        }
        activity.prune(settings.get().log_retention_days);
        let identity = Identity::load_or_create(&cfg.secrets)?;
        let runtime = Runtime::new().context("Could not start the engine.")?;
        let listener = runtime.block_on(bind(cfg.listen_port))?;
        let port = listener.local_addr()?.port();
        let shared = Arc::new(Shared {
            identity,
            store,
            settings,
            activity,
            receiving: Receiving::default(),
            pairing: Pairing::new(cfg.device_name, cfg.clock.clone(), sink.clone()),
            sink,
            clock: cfg.clock,
            port,
            instance: discovery::new_instance()?,
            start_discovery,
            discovery: Mutex::new(None),
            discovery_problem: Mutex::new(None),
            same_machine_for_tests: cfg.same_machine_for_tests,
            announced: Mutex::new(None),
            gate: Gate::new(),
            reach: Mutex::default(),
            shown: Mutex::default(),
            network: Mutex::new(discovery::network_key()),
            heard_from: Mutex::default(),
            wake: Notify::new(),
            memory: Mutex::default(),
            probe_slots: Semaphore::new(MAX_PROBES),
            passes: std::sync::atomic::AtomicU64::new(0),
            queue: Queue::open(&cfg.data_dir)?,
            text_key: queue::text_key(&cfg.secrets)?,
            stopping: std::sync::atomic::AtomicBool::new(false),
            dispatch: Notify::new(),
            active: Mutex::default(),
            retry: Mutex::default(),
            skipped_told: Mutex::default(),
        });
        // Remembered and given addresses still work without it, and it is tried again later.
        shared.maintain_discovery();
        shared.sync_announcement();
        runtime.spawn(accept_loop(listener, shared.clone()));
        runtime.spawn(announce_loop(shared.clone()));
        runtime.spawn(background(shared.clone()));
        runtime.spawn(dispatcher(shared.clone()));
        runtime.spawn(prune_daily(shared.clone()));
        Ok(Engine {
            _quit: QuitGuard(shared.clone()),
            runtime,
            port,
            shared,
        })
    }

    /// How to reach this engine from this same computer. It listens on every network interface,
    /// on this port.
    pub fn listen_addr(&self) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::LOCALHOST, self.port))
    }

    pub fn device_id(&self) -> PeerId {
        self.shared.identity.id()
    }

    /// The paired computers, from memory at once. A computer is reachable only when a handshake
    /// with its pinned key has just passed.
    pub fn peers(&self) -> Vec<PeerStatus> {
        self.shared.statuses()
    }

    /// Checks every paired computer again, now. Returns at once; `Event::PeersChanged` follows
    /// if anything changed.
    pub fn refresh_now(&self) {
        self.shared.request_refresh();
    }

    /// How many passes over the paired computers have finished since start. For diagnosis and
    /// tests that need to know a pass is over.
    pub fn passes_finished(&self) -> u64 {
        self.shared
            .passes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Why this computer is not looking for others, if it was meant to and could not start.
    /// Cleared once a later try works.
    pub fn discovery_problem(&self) -> Option<String> {
        lock(&self.shared.discovery_problem).clone()
    }

    /// Looks at this computer and the network and names the most likely reason a computer can't
    /// be seen. With no id, checks the network alone. Tries one short connection, so it may take
    /// a couple of seconds.
    pub fn diagnose(&self, id: Option<&PeerId>) -> crate::diagnose::Diagnosis {
        let shared = &self.shared;
        let network = *lock(&shared.network);
        let sees_own = lock(&shared.announced).as_ref().and_then(|_| {
            shared
                .discovery()
                .map(|d| d.found().iter().any(|f| f.instance == shared.instance))
        });
        let (peer_reachable, seen, addr) = match id {
            Some(id) => (
                shared.statuses().iter().any(|s| s.id == *id && s.reachable),
                shared.store.address_on(id, &network).is_some()
                    || shared.store.typed_address_on(id, &network).is_some(),
                shared
                    .store
                    .address_on(id, &network)
                    .or_else(|| shared.store.typed_address_on(id, &network))
                    .or_else(|| shared.store.peer(id).and_then(|p| p.addr)),
            ),
            None => (false, false, None),
        };
        let snapshot = crate::diagnose::collect(crate::diagnose::Known {
            discovery_problem: self.discovery_problem(),
            sees_own_announcement: sees_own,
            peer_asked: id.is_some(),
            peer_reachable,
            peer_seen_on_this_network: seen,
            peer_addr: addr,
        });
        crate::diagnose::explain(&snapshot)
    }

    /// Computers in pairing mode on this network, for the person pairing to choose from.
    pub fn pairing_candidates(&self) -> Vec<PairingCandidate> {
        self.shared.pairing_candidates()
    }

    /// Tells the engine where a paired computer is on the network this computer is on now, for
    /// when it can't be found by itself. It becomes reachable, and replaces the address that
    /// worked before, only if a handshake with its pinned key passes there.
    pub fn set_manual_address(&self, id: &PeerId, addr: SocketAddr) -> Result<()> {
        self.shared
            .store
            .peer(id)
            .context("That computer is not paired.")?;
        let network = *lock(&self.shared.network);
        // Kept apart from the verified address until a handshake there passes.
        self.shared
            .store
            .remember_typed_address(id, &network, addr)?;
        self.refresh_now();
        Ok(())
    }

    /// Makes a new pairing code and puts this computer in pairing mode until it is used, expires
    /// or is cancelled. Any earlier code stops working. If the code ends without a pairing and
    /// without the app asking, `Event::PairingEnded` says so.
    pub fn begin_pairing(&self) -> Result<String> {
        let (code, issued) = self.shared.pairing.begin()?;
        self.shared.sync_announcement();
        let shared = self.shared.clone();
        self.runtime
            .spawn(async move { shared.pairing.watch_expiry(issued).await });
        Ok(code)
    }

    /// Ends pairing mode, and any pairing attempt running on this computer. Raises no event: the
    /// app asked for it.
    pub fn cancel_pairing(&self) {
        self.shared.pairing.cancel();
        self.shared.sync_announcement();
    }

    /// Pairs with the computer showing `code`. Blocks until it has finished, so call it from a
    /// plain thread, not from inside an async runtime.
    pub fn complete_pairing(&self, target: PairTarget, code: &str) -> Result<PeerId> {
        let shared = &self.shared;
        let addr = match target {
            PairTarget::Address(addr) => addr,
            PairTarget::Candidate(id) => shared
                .pairing_candidates()
                .into_iter()
                .find(|candidate| candidate.id == id)
                .map(|candidate| candidate.addr)
                .context("That computer is no longer in pairing mode.")?,
        };
        let peer = self.runtime.block_on(shared.pairing.join(
            addr,
            code,
            &shared.identity,
            &shared.store,
        ))?;
        let network = *lock(&shared.network);
        // Only a hint: the pairing itself is already saved.
        let _ = shared.store.remember_address(&peer, &network, addr);
        shared.sink.on_event(Event::PairingFinished { peer });
        self.refresh_now();
        Ok(peer)
    }

    /// Stops trusting a computer. It is refused from now on, until it pairs again.
    pub fn forget(&self, id: &PeerId) -> Result<()> {
        self.shared.store.remove_peer(id)
    }

    pub fn stop(self) {
        self.shared.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
        self.runtime.shutdown_timeout(Duration::from_secs(2));
    }

    /// Starts sending files and folders to a paired computer and returns at once. Links and other
    /// special entries are left out, and `Event::Skipped` names them. The outcome arrives as
    /// `Event::Sent`, `Event::Blocked` or `Event::Failed`. Nothing here tries again after a lost
    /// line: that is the waiting list's job (Task 8), and it picks up where this stopped.
    pub fn send_paths(&self, to: &PeerId, paths: Vec<PathBuf>) -> Result<SendId> {
        if paths.is_empty() {
            bail!("There is nothing to send.");
        }
        self.shared
            .store
            .peer(to)
            .context("That computer is not paired.")?;
        let mut random = [0u8; 16];
        getrandom::fill(&mut random).context("Could not get random bytes.")?;
        let send_id = SendId(u128::from_ne_bytes(random));

        let created = self
            .shared
            .clock
            .now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());
        let mut transfer_id = [0u8; 16];
        getrandom::fill(&mut transfer_id).context("Could not get random bytes.")?;
        self.shared.queue.add(&queue::Entry {
            id: queue::id_text(send_id),
            to: *to,
            created,
            sources: queue::fingerprints(&paths),
            blocked: None,
            sealed: None,
            text_len: 0,
            paths,
            transfer_id,
        })?;
        self.shared.dispatch.notify_one();
        Ok(send_id)
    }

    /// Sends chosen text to a paired computer and returns at once. Like files, it waits on the
    /// list (sealed on disk) until the computer is back, and Cancel and expiry work the same.
    /// The outcome arrives as `Event::Sent`. The text is never written to the log.
    pub fn send_text(&self, to: &PeerId, text: String) -> Result<SendId> {
        if text.is_empty() {
            bail!("There is no text to send.");
        }
        if text.len() > crate::wire::MAX_TEXT_BYTES {
            bail!("That text is too long to send. The limit is 1 MB.");
        }
        self.shared
            .store
            .peer(to)
            .context("That computer is not paired.")?;
        let mut random = [0u8; 16];
        getrandom::fill(&mut random).context("Could not get random bytes.")?;
        let send_id = SendId(u128::from_ne_bytes(random));
        let created = self
            .shared
            .clock
            .now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());
        self.shared.queue.add(&queue::Entry {
            id: queue::id_text(send_id),
            to: *to,
            created,
            paths: Vec::new(),
            transfer_id: [0u8; 16],
            sources: Vec::new(),
            blocked: None,
            sealed: Some(queue::seal(&self.shared.text_key, &text)?),
            text_len: text.len() as u64,
        })?;
        self.shared.dispatch.notify_one();
        Ok(send_id)
    }

    /// What has been sent and received, newest first. Names and sizes, never contents.
    pub fn activity(&self, limit: usize) -> Vec<ActivityEntry> {
        self.shared.activity.recent(limit)
    }

    pub fn settings(&self) -> Settings {
        self.shared.settings.get()
    }

    /// Saves the settings. A shorter log time takes effect at once.
    pub fn set_settings(&self, new: Settings) -> Result<()> {
        self.shared.settings.set(new.clone())?;
        self.shared.activity.prune(new.log_retention_days);
        Ok(())
    }

    /// Whether the disk is encrypted. Any trouble finding out gives `Unknown`.
    pub fn disk_encryption(&self) -> crate::system::DiskEncryption {
        crate::system::disk_encryption()
    }

    /// Sends that have not finished, oldest first. They survive a restart.
    pub fn waiting(&self) -> Vec<WaitingItem> {
        let active = lock(&self.shared.active);
        self.shared
            .queue
            .list()
            .into_iter()
            .map(|entry| {
                let id = entry.send_id();
                let sending = active.get(&entry.to).is_some_and(|(now, _)| *now == id);
                WaitingItem {
                    names: if entry.sealed.is_some() {
                        vec!["Text".into()]
                    } else {
                        entry.paths.iter().map(|p| p.file_name().unwrap_or_default().to_string_lossy().into_owned()).collect()
                    },
                    total_bytes: if entry.sealed.is_some() {
                        entry.text_len
                    } else {
                        entry.sources.iter().fold(0u64, |total, f| total.saturating_add(f.size))
                    },
                    expires: SystemTime::UNIX_EPOCH + Duration::from_secs(entry.created.saturating_add(EXPIRY.as_secs())),
                    id,
                    to: entry.to,
                    created: SystemTime::UNIX_EPOCH + Duration::from_secs(entry.created),
                    state: if let Some(reason) = entry.blocked {
                        WaitingState::Blocked(reason)
                    } else if sending {
                        WaitingState::Sending
                    } else {
                        WaitingState::Waiting
                    },
                }
            })
            .collect()
    }

    /// Sends what is there now as a new send with a new transfer id, and takes the old one off the
    /// list. Meant for a send that was blocked because its files changed.
    pub fn resend_latest(&self, id: SendId) -> Result<SendId> {
        let entry = self
            .shared
            .queue
            .get(id)
            .context("That send is not waiting any more.")?;
        let new = self.send_paths(&entry.to, entry.paths.clone())?;
        self.cancel(id)?;
        Ok(new)
    }

    /// Takes a send off the list, and stops it if it is under way. What the other computer holds
    /// of it is cleared by age over there.
    pub fn cancel(&self, id: SendId) -> Result<()> {
        if !self.shared.queue.remove(id) {
            bail!("That send is not waiting any more.");
        }
        {
            // An aborted task never reaches its own clean-up, so the computer is freed here, in
            // the same lock that finds the send.
            let mut active = lock(&self.shared.active);
            let running: Vec<PeerId> = active
                .iter()
                .filter(|(_, (now, _))| *now == id)
                .map(|(to, _)| *to)
                .collect();
            for to in running {
                if let Some((_, handle)) = active.remove(&to) {
                    handle.abort();
                }
            }
        }
        lock(&self.shared.retry).remove(&id);
        Ok(())
    }
}

/// The port Nearby listens on unless something else already holds it.
pub const DEFAULT_PORT: u16 = 47820;

/// Where to look for a computer that connected from `ip`: the same address, on Nearby's usual
/// port. Nothing for loopback, which is this computer itself.
fn heard_addr(ip: IpAddr) -> Option<SocketAddr> {
    (!ip.is_loopback() && !ip.is_unspecified()).then(|| SocketAddr::new(ip, DEFAULT_PORT))
}

async fn bind(port: u16) -> Result<TcpListener> {
    match TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await {
        Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
            Ok(TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0)).await?)
        }
        result => result.with_context(|| format!("Could not listen on port {port}.")),
    }
}

async fn accept_loop(listener: TcpListener, shared: Arc<Shared>) {
    loop {
        match listener.accept().await {
            Ok((tcp, from)) => {
                let shared = shared.clone();
                tokio::spawn(async move {
                    // A paired sender hears refusals and failures over the link. What ends up
                    // here has nobody to tell: a stranger, a lost link or a broken protocol.
                    // The log that will record these arrives in Task 9.
                    let _ = serve_connection(tcp, from.ip(), &shared).await;
                });
            }
            // Usually out of file handles: wait for some to free up rather than spin.
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

async fn serve_connection(tcp: TcpStream, from: IpAddr, shared: &Shared) -> Result<()> {
    let slot = shared.gate.enter(from);
    let deadline = Instant::now() + UNPROVEN_DEADLINE;
    let stage = async {
        let wants = timeout_at(deadline, pairing::wants_pairing(&tcp))
            .await
            .context("The other computer said nothing.")??;
        if wants {
            let peer = shared
                .pairing
                .respond(tcp, &shared.identity, &shared.store, deadline, || {
                    slot.release()
                })
                .await?;
            shared.heard(peer, from);
            shared.sink.on_event(Event::PairingFinished { peer });
            shared.request_refresh();
            return anyhow::Ok(None);
        }
        let (stream, remote) = timeout_at(deadline, secure::accept(tcp, &shared.identity))
            .await
            .context("The handshake timed out.")??;
        // Returning here drops the socket before a single frame has been read.
        peer_gate(&shared.store, &remote)?;
        shared.heard(remote, from);
        slot.release();
        anyhow::Ok(Some(stream))
    };
    let stream = tokio::select! {
        biased;
        () = slot.evicted() => bail!("Too many unproven connections from one address: this one waited longest."),
        stage = stage => stage?,
    };
    match stream {
        Some(mut stream) => {
            let peer_name = shared
                .store
                .peer(&stream.remote_id())
                .map(|peer| peer.name)
                .unwrap_or_default();
            let _hold = crate::system::AwakeHold::new();
            transfer::receive::run(
                &mut stream,
                &shared.settings.get().receive_folder,
                &shared.receiving,
                shared.sink.as_ref(),
                &shared.activity,
                &peer_name,
            )
            .await
        }
        None => Ok(()),
    }
}

/// The only way past a handshake: the key must belong to a paired computer.
fn peer_gate(store: &Store, remote: &PeerId) -> Result<Peer> {
    store
        .peer(remote)
        .with_context(|| format!("Refused a computer that is not paired: {remote}"))
}

/// How long the first handshake with a computer may take before the address is given up on.
const CONNECT_LIMIT: Duration = Duration::from_secs(5);
/// How long a send waits, and how long an unfinished receive is kept, before it is cleared.
pub const EXPIRY: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// The least time between two progress events for one send.
const PROGRESS_EVERY: Duration = Duration::from_millis(250);
/// The longest an interrupted send waits before another try, when nothing wakes it sooner.
const RETRY_MAX: Duration = Duration::from_secs(30);

/// Removes old log entries once a day.
async fn prune_daily(shared: Arc<Shared>) {
    loop {
        tokio::time::sleep(Duration::from_secs(24 * 60 * 60)).await;
        shared.activity.prune(shared.settings.get().log_retention_days);
    }
}

/// Runs sends from the waiting list: on a wake-up, and at least once a second it looks for a
/// send that is due. One send per computer at a time.
async fn dispatcher(shared: Arc<Shared>) {
    loop {
        shared.dispatch_due();
        tokio::select! {
            () = tokio::time::sleep(Duration::from_secs(1)) => {}
            () = shared.dispatch.notified() => lock(&shared.retry).clear(),
        }
    }
}

/// One try at one waiting send. The item leaves the list unless the line was lost or the
/// computer could not be reached, in which case it waits for the next try.
async fn run_entry(shared: Arc<Shared>, entry: queue::Entry) {
    let (send_id, to) = (entry.send_id(), entry.to);
    let hold = crate::system::AwakeHold::new();
    let result = plan_and_send(&shared, send_id, &entry).await;
    if shared.stopping.load(std::sync::atomic::Ordering::SeqCst)
        && !matches!(result, Ok(Outcome::Done))
    {
        // Quitting cut this try short. The item stays for the next start.
        return;
    }
    let blocked = matches!(result, Ok(Outcome::Blocked(_)));
    let event = match result {
        Ok(Outcome::Done) => Some(Event::Sent { send_id, peer: to }),
        Ok(Outcome::Blocked(reason)) => {
            shared.queue.set_blocked(send_id, reason);
            Some(Event::Blocked { send_id, reason })
        }
        Ok(Outcome::Interrupted) => None,
        Err(error) => Some(Event::Failed {
            send_id,
            reason: format!("{error:#}"),
        }),
    };
    drop(hold);
    if let Some(event) = &event {
        shared.log_send(&entry, event);
    }
    let finished = event.is_some();
    if finished {
        if !blocked {
            shared.queue.remove(send_id);
        }
        lock(&shared.retry).remove(&send_id);
        lock(&shared.skipped_told).remove(&send_id);
    } else {
        let mut retry = lock(&shared.retry);
        let tries = retry.get(&send_id).map_or(0, |(_, tries)| *tries) + 1;
        let wait = Duration::from_secs(1u64 << tries.min(5)).min(RETRY_MAX);
        retry.insert(send_id, (Instant::now() + wait, tries));
    }
    {
        let mut active = lock(&shared.active);
        if active.get(&to).is_some_and(|(now, _)| *now == send_id) {
            active.remove(&to);
        }
    }
    if let Some(event) = event {
        // Cancelled while it ran: nothing more to say.
        shared.sink.on_event(event);
        shared.dispatch.notify_one();
    }
}

/// Works out what to send, says what it left out, then sends the rest.
async fn plan_and_send(
    shared: &Arc<Shared>,
    send_id: SendId,
    entry: &queue::Entry,
) -> Result<Outcome> {
    if let Some(sealed) = &entry.sealed {
        let text = queue::open_sealed(&shared.text_key, sealed)?;
        return send_text_to(shared, entry.to, &text).await;
    }
    // Before every attempt, a resume included: what is there must be what was asked for.
    if let Some(reason) = queue::check_sources(entry) {
        return Ok(Outcome::Blocked(reason));
    }
    let paths = entry.paths.clone();
    let mut plan = tokio::task::spawn_blocking(move || transfer::send::plan(&paths))
        .await
        .context("Could not look through what was chosen.")??;
    // The same transfer on every try, so the other computer can pick up what it holds.
    plan.transfer_id = TransferId(entry.transfer_id);
    if !plan.skipped.is_empty() && lock(&shared.skipped_told).insert(send_id) {
        shared.sink.on_event(Event::Skipped {
            send_id,
            paths: plan.skipped.clone(),
        });
    }
    if plan.items.is_empty() {
        bail!("There is nothing to send: only links or other special entries were chosen.");
    }
    send_to(shared, send_id, entry.to, &plan).await
}

/// One try at sending waiting text. Any trouble on the way means it waits for the next try.
async fn send_text_to(shared: &Arc<Shared>, to: PeerId, text: &str) -> Result<Outcome> {
    let Some(addr) = shared.address_of(&to) else {
        shared.request_refresh();
        return Ok(Outcome::Interrupted);
    };
    let connected = timeout(CONNECT_LIMIT, secure::connect(addr, &shared.identity)).await;
    let Ok(Ok(mut stream)) = connected else {
        shared.request_refresh();
        return Ok(Outcome::Interrupted);
    };
    if stream.remote_id() != to {
        shared.request_refresh();
        return Ok(Outcome::Interrupted);
    }
    match transfer::send::run_text(&mut stream, text).await {
        Ok(()) => Ok(Outcome::Done),
        Err(_) => Ok(Outcome::Interrupted),
    }
}

/// Finds the computer, then sends. A computer with no address known gets a few seconds of
/// looking first. If it can't be found or doesn't answer, that is not a failure: another look
/// is asked for and the send is tried again, because the remembered address may be stale.
async fn send_to(
    shared: &Arc<Shared>,
    send_id: SendId,
    to: PeerId,
    plan: &SendPlan,
) -> Result<Outcome> {
    let mut addr = shared.address_of(&to);
    if addr.is_none() && shared.start_discovery.is_some() {
        shared.request_refresh();
        let end = Instant::now() + LOOK_FOR;
        while addr.is_none() && Instant::now() < end {
            tokio::time::sleep(LOOK_EVERY).await;
            addr = shared.address_of(&to);
        }
    }
    let Some(addr) = addr else {
        shared.request_refresh();
        return Ok(Outcome::Interrupted);
    };
    let connected = timeout(CONNECT_LIMIT, secure::connect(addr, &shared.identity)).await;
    let Ok(Ok(mut stream)) = connected else {
        shared.request_refresh();
        return Ok(Outcome::Interrupted);
    };
    if stream.remote_id() != to {
        // Another paired computer may hold a reused address. Nothing is sent to it; the send waits.
        shared.request_refresh();
        return Ok(Outcome::Interrupted);
    }
    // About four a second at most; the last one (done == total) always goes, once.
    let mut last_at: Option<Instant> = None;
    let mut last_done = None;
    let mut report = |done: u64, total: u64| {
        let finished = done == total;
        let due = last_at.is_none_or(|at| at.elapsed() >= PROGRESS_EVERY);
        if last_done == Some(done) || !(finished || due) {
            return;
        }
        last_at = Some(Instant::now());
        last_done = Some(done);
        shared.sink.on_event(Event::Progress { send_id, done, total });
    };
    transfer::send::run_reporting(&mut stream, plan, true, &mut report).await
}

impl Shared {
    /// Writes one line in the activity log for a send that has ended. Names and sizes only.
    fn log_send(&self, entry: &queue::Entry, event: &Event) {
        let (result, detail) = match event {
            Event::Sent { .. } => (ActivityResult::Succeeded, String::new()),
            Event::Failed { reason, .. } => (ActivityResult::Failed, reason.clone()),
            Event::Blocked { reason, .. } => (ActivityResult::Blocked, format!("{reason:?}")),
            _ => return,
        };
        if entry.sealed.is_some() {
            let name = self.store.peer(&entry.to).map(|peer| peer.name).unwrap_or_default();
            self.activity.record(
                Direction::Sent,
                Some((entry.to, name)),
                vec!["Text".to_string()],
                entry.text_len,
                result,
                &detail,
            );
            return;
        }
        let items = entry
            .paths
            .iter()
            .map(|path| path.file_name().unwrap_or(path.as_os_str()).to_string_lossy().into_owned())
            .collect();
        let name = self.store.peer(&entry.to).map(|peer| peer.name).unwrap_or_default();
        let bytes = entry.sources.iter().map(|seen| seen.size).sum();
        self.activity.record(
            Direction::Sent,
            Some((entry.to, name)),
            items,
            bytes,
            result,
            &detail,
        );
    }

    /// Starts every waiting send that is due and whose computer is free.
    fn dispatch_due(self: &Arc<Shared>) {
        self.expire_old();
        self.sweep_partials();
        for entry in self.queue.list() {
            let (send_id, to) = (entry.send_id(), entry.to);
            if entry.blocked.is_some() {
                continue;
            }
            if self.store.peer(&to).is_none() {
                continue;
            }
            if lock(&self.retry)
                .get(&send_id)
                .is_some_and(|(due, _)| *due > Instant::now())
            {
                continue;
            }
            let mut active = lock(&self.active);
            if active.contains_key(&to) {
                continue;
            }
            let handle = tokio::spawn(run_entry(self.clone(), entry));
            active.insert(to, (send_id, handle.abort_handle()));
        }
    }
    /// Takes off the list what has waited longer than `EXPIRY`. Only the list item goes: the
    /// files themselves are never touched.
    fn expire_old(&self) {
        let now = self
            .clock
            .now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());
        for entry in self.queue.list() {
            if entry.created + EXPIRY.as_secs() > now {
                continue;
            }
            let id = entry.send_id();
            if self.queue.remove(id) {
                {
                    let mut active = lock(&self.active);
                    if active.get(&entry.to).is_some_and(|(running, _)| *running == id) {
                        if let Some((_, handle)) = active.remove(&entry.to) {
                            handle.abort();
                        }
                    }
                }
                lock(&self.retry).remove(&id);
                self.sink.on_event(Event::Expired { send_id: id });
            }
        }
    }

    fn sweep_partials(&self) {
        crate::transfer::receive::sweep_old_partials(&self.settings.get().receive_folder, self.clock.now(), EXPIRY);
    }

    fn discovery(&self) -> Option<Arc<dyn Discovery>> {
        lock(&self.discovery).clone()
    }

    /// The computers seen, with the addresses to connect to them on. Everything that connects to
    /// a discovered computer reads them here.
    fn found(&self) -> Vec<discovery::Found> {
        let mut found = self.discovery().map(|d| d.found()).unwrap_or_default();
        if self.same_machine_for_tests {
            for computer in &mut found {
                for addr in &mut computer.addrs {
                    addr.set_ip(IpAddr::V4(Ipv4Addr::LOCALHOST));
                }
                computer.addrs.dedup();
            }
        }
        found
    }

    /// Starts discovery if it is wanted and not running, and keeps the reason if it fails.
    fn maintain_discovery(&self) {
        let Some(start) = &self.start_discovery else {
            return;
        };
        if self.discovery().is_some() {
            return;
        }
        match start() {
            Ok(discovery) => {
                *lock(&self.discovery) = Some(discovery);
                *lock(&self.discovery_problem) = None;
                *lock(&self.announced) = None;
                self.request_refresh();
            }
            Err(error) => *lock(&self.discovery_problem) = Some(format!("{error:#}")),
        }
    }

    /// Where to try first for `id`: where it was just verified, then where it was last verified
    /// on this network, then one a person typed, then the address given when pairing. Whatever
    /// answers there is checked against the pinned key before anything is sent.
    fn address_of(&self, id: &PeerId) -> Option<SocketAddr> {
        if let Some(addr) = lock(&self.reach).get(id).and_then(|reach| reach.addr) {
            return Some(addr);
        }
        let network = *lock(&self.network);
        self.store
            .address_on(id, &network)
            .or_else(|| self.store.typed_address_on(id, &network))
            .or_else(|| self.store.peer(id)?.addr)
    }

    fn statuses(&self) -> Vec<PeerStatus> {
        let reach = lock(&self.reach);
        self.store
            .peers()
            .into_iter()
            .map(|peer| {
                let seen = reach.get(&peer.id).copied().unwrap_or_default();
                PeerStatus {
                    id: peer.id,
                    name: peer.name,
                    reachable: seen.addr.is_some(),
                    last_seen: seen.last_seen,
                }
            })
            .collect()
    }

    fn pairing_candidates(&self) -> Vec<PairingCandidate> {
        let mut candidates: Vec<PairingCandidate> = self
            .found()
            .into_iter()
            .filter(|found| found.instance != self.instance)
            .filter_map(|found| {
                let name = found.pairing_name?;
                let addr = found.addrs.iter().copied().min_by_key(rank)?;
                Some(PairingCandidate {
                    id: found.instance,
                    name: pairing::clean_device_name(&name),
                    addr,
                })
            })
            .collect();
        candidates.sort_by(|a, b| (&a.name, &a.id).cmp(&(&b.name, &b.id)));
        candidates
    }

    /// Makes the announcement match the engine: the name goes out only while in pairing mode.
    fn sync_announcement(&self) {
        let Some(discovery) = self.discovery() else {
            return;
        };
        let pairing_name = self
            .pairing
            .is_showing()
            .then(|| truncate(self.pairing.device_name(), MAX_ANNOUNCED_NAME_BYTES));
        let wanted = Announcement {
            instance: self.instance.clone(),
            port: self.port,
            pairing_name,
        };
        let mut announced = lock(&self.announced);
        if announced.as_ref() != Some(&wanted) && discovery.announce(&wanted).is_ok() {
            *announced = Some(wanted);
        }
    }

    /// Asks for a pass. Asking is deliberate, so computers that were silent get another try now
    /// rather than after their back-off.
    fn request_refresh(&self) {
        lock(&self.memory).retain(|_, memory| !matches!(memory, Memory::Silent(..)));
        self.wake.notify_one();
    }

    /// Raises `Event::PeersChanged` if what `peers()` says differs from what the app last heard.
    fn announce_changes(&self) {
        let status: Vec<_> = self
            .statuses()
            .into_iter()
            .map(|peer| (peer.id, peer.name, peer.reachable))
            .collect();
        let changed = std::mem::replace(&mut *lock(&self.shown), status.clone()) != status;
        if changed {
            self.sink.on_event(Event::PeersChanged);
        }
    }

    /// A handshake with `id`'s own key passed at `addr`: say so at once, without waiting for the
    /// rest of the pass.
    /// A paired computer just connected from `from`. If that is news, look for it there: this is
    /// what lets the computer that showed the pairing code, or one whose partner moved to a new
    /// address, send back even when nothing is announced on the network.
    fn heard(&self, id: PeerId, from: IpAddr) {
        if heard_addr(from).is_none() {
            return;
        }
        let news = lock(&self.heard_from).insert(id, from) != Some(from);
        let reachable = lock(&self.reach).get(&id).is_some_and(|reach| reach.addr.is_some());
        if news || !reachable {
            self.request_refresh();
        }
    }

    fn mark_reachable(&self, id: PeerId, addr: SocketAddr, network: &[u8; 16]) {
        lock(&self.reach).insert(
            id,
            Reach {
                addr: Some(addr),
                last_seen: Some(self.clock.now()),
            },
        );
        // Only a hint: failing to save it costs a lookup next time.
        let _ = self.store.verified_address(&id, network, addr);
        self.announce_changes();
        self.dispatch.notify_one();
    }

    /// One handshake, and nothing else sent: no frame, so no offer, ever. Remembers who answered
    /// for the rest of the pass.
    async fn probe_addr(&self, pass: &Pass, addr: SocketAddr) -> Option<PeerId> {
        if let Some(known) = lock(&pass.answered).get(&addr) {
            return *known;
        }
        let _slot = self.probe_slots.acquire().await.ok()?;
        let answer = timeout(PROBE_TIMEOUT, secure::connect(addr, &self.identity))
            .await
            .ok()
            .and_then(Result::ok)
            .map(|stream| stream.remote_id());
        lock(&pass.answered).insert(addr, answer);
        if let Some(id) = answer
            && pass.peers.contains(&id)
        {
            lock(&pass.verified).insert(id);
            self.mark_reachable(id, addr, &pass.network);
        }
        answer
    }

    /// Tries an announced computer's addresses all at once, so a silent one costs the others
    /// nothing, until a paired key answers. Anyone on the network can add an address to an
    /// announcement, so one stranger's answer proves nothing about the rest. What is learned is
    /// written down as it comes, so a pass cut short still leaves a record: silence is
    /// recorded before the first probe, and replaced by whatever answers.
    async fn probe_instance(
        self: &Arc<Shared>,
        pass: &Arc<Pass>,
        instance: String,
        addrs: Vec<SocketAddr>,
    ) {
        {
            let mut memory = lock(&self.memory);
            let silent_before = match memory.get(&instance) {
                Some(Memory::Silent(count, _)) => *count,
                _ => 0,
            };
            // A computer that has answered as paired is probed every pass, so nothing to note.
            if !matches!(memory.get(&instance), Some(Memory::Paired)) {
                memory.insert(
                    instance.clone(),
                    Memory::Silent(silent_before + 1, Instant::now()),
                );
            }
        }
        let mut probes = JoinSet::new();
        for addr in addrs.into_iter().take(MAX_ADDRS_PROBED) {
            let (shared, pass) = (self.clone(), pass.clone());
            probes.spawn(async move { shared.probe_addr(&pass, addr).await });
        }
        let mut stranger_noted = false;
        while let Some(done) = probes.join_next().await {
            let Ok(Some(id)) = done else { continue };
            if pass.peers.contains(&id) {
                lock(&self.memory).insert(instance.clone(), Memory::Paired);
                if let Some(discovery) = self.discovery() {
                    discovery.mark_proven(&instance);
                }
                return;
            }
            if !stranger_noted {
                stranger_noted = true;
                lock(&self.memory).insert(instance.clone(), Memory::Stranger(id, Instant::now()));
            }
        }
    }

    /// One pass: looks for every paired computer at every address that might be it. A computer is
    /// reachable only if the handshake there proves it holds the pinned key, and is marked the
    /// moment it does. Those that did not answer are cleared at the end.
    async fn refresh(self: &Arc<Shared>) {
        let network = tokio::task::spawn_blocking(discovery::network_key)
            .await
            .unwrap_or_else(|_| *lock(&self.network));
        *lock(&self.network) = network;

        let peers = self.store.peers();
        let pass = Arc::new(Pass {
            network,
            peers: peers.iter().map(|peer| peer.id).collect(),
            answered: Mutex::default(),
            verified: Mutex::default(),
        });

        // Computers announced on the network, those that answered as a paired one before first.
        // Strangers and silent ones are left alone for a while, so a busy or hostile network
        // doesn't cost a handshake each time. Memory of computers no longer announced is dropped.
        let mut announced: Vec<(String, Vec<SocketAddr>, bool)> = Vec::new();
        let found = self.found();
        {
            let mut memory = lock(&self.memory);
            let present: HashSet<&str> = found.iter().map(|f| f.instance.as_str()).collect();
            memory.retain(|instance, _| present.contains(instance.as_str()));
            for found in found.iter().filter(|f| f.instance != self.instance) {
                let state = memory.get(&found.instance).copied();
                let skip = match state {
                    Some(Memory::Stranger(id, at)) => {
                        !pass.peers.contains(&id) && at.elapsed() < STRANGER_MEMORY
                    }
                    Some(Memory::Silent(count, at)) => {
                        at.elapsed()
                            < (SILENT_BACKOFF_BASE * 2u32.pow(count.min(5)) / 2)
                                .min(SILENT_BACKOFF_MAX)
                    }
                    _ => false,
                };
                if !skip {
                    let mut addrs = found.addrs.clone();
                    addrs.sort_by_key(rank);
                    announced.push((
                        found.instance.clone(),
                        addrs,
                        matches!(state, Some(Memory::Paired)),
                    ));
                }
            }
        }
        announced.sort_by_key(|(_, _, paired)| !*paired);
        announced.truncate(MAX_INSTANCES);

        // Addresses remembered or typed earlier. Each is tried even if an announcement lists it
        // too: the pass remembers answers, so nothing is asked twice.
        let mut remembered: Vec<SocketAddr> = Vec::new();
        for peer in &peers {
            remembered.extend(self.store.address_on(&peer.id, &network));
            remembered.extend(self.store.typed_address_on(&peer.id, &network));
            remembered.extend(peer.addr);
            remembered.extend(lock(&self.heard_from).get(&peer.id).and_then(|ip| heard_addr(*ip)));
        }
        let mut seen = HashSet::new();
        remembered.retain(|addr| seen.insert(*addr));

        let mut probes = JoinSet::new();
        for addr in remembered {
            let (shared, pass) = (self.clone(), pass.clone());
            probes.spawn(async move {
                shared.probe_addr(&pass, addr).await;
            });
        }
        for (instance, addrs, _) in announced {
            let (shared, pass) = (self.clone(), pass.clone());
            probes.spawn(async move { shared.probe_instance(&pass, instance, addrs).await });
        }
        let end = Instant::now() + PASS_LIMIT;
        while let Ok(Some(_)) = timeout_at(end, probes.join_next()).await {}
        drop(probes);

        // Whoever did not answer is no longer reachable. `last_seen` stays.
        let verified = lock(&pass.verified).clone();
        for reach in lock(&self.reach)
            .iter_mut()
            .filter(|(id, _)| !verified.contains(id))
            .map(|(_, reach)| reach)
        {
            reach.addr = None;
        }
        self.announce_changes();
        self.passes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Keeps the announcement right, apart from the passes: a slow pass must never keep a pairing
/// name on the network after pairing mode has ended. Also tries again to start discovery.
async fn announce_loop(shared: Arc<Shared>) {
    let mut last_try = Instant::now();
    loop {
        if shared.start_discovery.is_some()
            && shared.discovery().is_none()
            && last_try.elapsed() >= DISCOVERY_RETRY
        {
            last_try = Instant::now();
            shared.maintain_discovery();
        }
        shared.sync_announcement();
        tokio::time::sleep(TICK).await;
    }
}

/// Keeps the list of computers fresh: when a computer shows up or leaves, when asked, and at
/// least every [`REFRESH_EVERY`].
async fn background(shared: Arc<Shared>) {
    let mut last_check: Option<Instant> = None;
    let mut last_seen = Vec::new();
    loop {
        let mut around: Vec<_> = shared
            .discovery()
            .iter()
            .flat_map(|discovery| discovery.found())
            .map(|found| (found.instance, found.addrs))
            .collect();
        around.sort();
        let due = last_check.is_none_or(|at| at.elapsed() >= REFRESH_EVERY);
        if due || around != last_seen {
            last_seen = around;
            last_check = Some(Instant::now());
            shared.refresh().await;
        }
        tokio::select! {
            () = tokio::time::sleep(TICK) => {}
            () = shared.wake.notified() => last_check = None,
        }
    }
}

/// Which address to try first: a normal one before a link-local or loopback one.
fn rank(addr: &SocketAddr) -> u8 {
    match addr.ip() {
        ip if ip.is_loopback() => 2,
        std::net::IpAddr::V4(ip) if ip.is_link_local() => 1,
        _ => 0,
    }
}

fn truncate(text: &str, max_bytes: usize) -> String {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_computer_that_connected_is_looked_for_at_its_address_on_the_usual_port() {
        let lan: IpAddr = "192.168.1.20".parse().unwrap();
        assert_eq!(heard_addr(lan), Some("192.168.1.20:47820".parse().unwrap()));
        assert_eq!(heard_addr("127.0.0.1".parse().unwrap()), None);
        assert_eq!(heard_addr("0.0.0.0".parse().unwrap()), None);
    }
}
