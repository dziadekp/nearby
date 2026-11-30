//! The Swift-facing layer over `nearby-core`. It only translates: ids become text, paths become
//! strings, and the engine is held so that `stop` can consume it.
//!
//! Deliberately absent: `Store::add_peer`. It skips pairing, and pairing is the only way onto the
//! peer list.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::UNIX_EPOCH;

use nearby_core as core;

uniffi::setup_scaffolding!();

#[derive(Debug, uniffi::Error)]
pub enum NearbyError {
    Failed { message: String },
}

impl std::fmt::Display for NearbyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self::Failed { message } = self;
        f.write_str(message)
    }
}

impl From<core::Error> for NearbyError {
    fn from(error: core::Error) -> Self {
        NearbyError::Failed { message: format!("{error:#}") }
    }
}

fn failed(message: &str) -> NearbyError {
    NearbyError::Failed { message: message.to_string() }
}

#[derive(uniffi::Record)]
pub struct EngineConfig {
    pub data_dir: String,
    pub device_name: String,
    /// Tests only: a folder to keep the device key in as a plain file. Leave it nil in the app,
    /// which then keeps the key in the system secret store.
    pub test_secrets_dir: Option<String>,
    pub listen_port: u16,
    pub discovery: bool,
    pub receive_folder: Option<String>,
}

/// A paired computer. `id` is 64 hex characters.
#[derive(uniffi::Record)]
pub struct PeerStatus {
    pub id: String,
    pub name: String,
    pub reachable: bool,
    /// Seconds since 1970, if ever seen.
    pub last_seen: Option<u64>,
}

#[derive(uniffi::Record)]
pub struct PairingCandidate {
    pub id: String,
    pub name: String,
    pub addr: String,
}

#[derive(uniffi::Enum)]
pub enum PairTarget {
    Candidate { id: String },
    Address { addr: String },
}

/// Where a waiting send stands.
#[derive(uniffi::Enum)]
pub enum WaitingState {
    Waiting,
    Blocked { reason: BlockReason },
    Sending,
}

/// A send that has not finished. `id` and `to` are text; `created` is seconds since 1970.
#[derive(uniffi::Record)]
pub struct WaitingItem {
    pub names: Vec<String>,
    pub total_bytes: u64,
    pub expires: u64,
    pub id: String,
    pub to: String,
    pub created: u64,
    pub state: WaitingState,
}

#[derive(uniffi::Enum)]
pub enum BlockReason {
    Changed,
    Missing,
}

#[derive(uniffi::Enum)]
pub enum ActivityDirection {
    Sent,
    Received,
    Problem,
}

#[derive(uniffi::Enum)]
pub enum ActivityOutcome {
    Succeeded,
    Failed,
    Blocked,
}

/// One line of the activity log. `when` is seconds since 1970. `peer_id` is empty when the line
/// is not about a computer. Text sends carry the single item name "Text", never the content.
#[derive(uniffi::Record)]
pub struct ActivityItem {
    pub when: u64,
    pub direction: ActivityDirection,
    pub peer_name: String,
    pub peer_id: String,
    pub items: Vec<String>,
    pub total_bytes: u64,
    pub result: ActivityOutcome,
    pub detail: String,
}

#[derive(uniffi::Record)]
pub struct SettingsValues {
    pub receive_folder: String,
    pub log_retention_days: u32,
}

#[derive(uniffi::Enum)]
pub enum DiagnosisCause {
    Firewall,
    MacPermissionDenied,
    Vpn,
    RouterBlocking,
    OtherComputerOff,
    NoNetwork,
    AllGood,
}

#[derive(uniffi::Record)]
pub struct Finding {
    pub cause: DiagnosisCause,
    pub message: String,
    pub fix: Option<String>,
}

#[derive(uniffi::Enum)]
pub enum DiskState {
    On,
    Off,
    Unknown,
}

/// `send_id` is a decimal number in text.
#[derive(uniffi::Enum)]
pub enum Event {
    PeersChanged,
    Sent { send_id: String, peer: String },
    Failed { send_id: String, reason: String },
    Progress { send_id: String, done: u64, total: u64 },
    Blocked { send_id: String, reason: BlockReason },
    Expired { send_id: String },
    Skipped { send_id: String, paths: Vec<String> },
    ItemsReceived { from: String, paths: Vec<String> },
    TextReceived { from: String, text: String },
    OfferChanged { from: String },
    PairingFinished { peer: String },
    PairingEnded { reason: String },
}

#[uniffi::export(with_foreign)]
pub trait EventSink: Send + Sync {
    fn on_event(&self, event: Event);
}

fn paths(list: Vec<PathBuf>) -> Vec<String> {
    list.into_iter().map(|p| p.to_string_lossy().into_owned()).collect()
}

fn translate(event: core::Event) -> Event {
    use core::Event as E;
    match event {
        E::PeersChanged => Event::PeersChanged,
        E::Sent { send_id, peer } => Event::Sent { send_id: send_id.0.to_string(), peer: peer.to_string() },
        E::Failed { send_id, reason } => Event::Failed { send_id: send_id.0.to_string(), reason },
        E::Progress { send_id, done, total } => Event::Progress { send_id: send_id.0.to_string(), done, total },
        E::Blocked { send_id, reason } => Event::Blocked {
            send_id: send_id.0.to_string(),
            reason: match reason {
                core::BlockReason::Changed => BlockReason::Changed,
                core::BlockReason::Missing => BlockReason::Missing,
            },
        },
        E::Expired { send_id } => Event::Expired { send_id: send_id.0.to_string() },
        E::Skipped { send_id, paths: p } => Event::Skipped { send_id: send_id.0.to_string(), paths: paths(p) },
        E::ItemsReceived { from, paths: p } => Event::ItemsReceived { from: from.to_string(), paths: paths(p) },
        E::TextReceived { from, text } => Event::TextReceived { from: from.to_string(), text },
        E::OfferChanged { from } => Event::OfferChanged { from: from.to_string() },
        E::PairingFinished { peer } => Event::PairingFinished { peer: peer.to_string() },
        E::PairingEnded { reason } => Event::PairingEnded { reason },
    }
}

struct Forward(Arc<dyn EventSink>);

impl core::EventSink for Forward {
    fn on_event(&self, event: core::Event) {
        self.0.on_event(translate(event));
    }
}

fn peer_id(text: &str) -> Result<core::PeerId, NearbyError> {
    text.parse::<core::PeerId>().map_err(NearbyError::from)
}

fn addr(text: &str) -> Result<SocketAddr, NearbyError> {
    // Just an address, without a port, means Nearby's usual port.
    if let Ok(ip) = text.trim().parse::<std::net::IpAddr>() {
        return Ok(SocketAddr::new(ip, 47820));
    }
    text.parse().map_err(|_| failed("That is not a valid address."))
}

#[derive(uniffi::Object)]
pub struct Engine {
    inner: RwLock<Option<core::Engine>>,
}

impl Engine {
    fn with<T>(&self, f: impl FnOnce(&core::Engine) -> Result<T, NearbyError>) -> Result<T, NearbyError> {
        // Calls share the read lock, so a pairing that is waiting does not hold up anything else.
        // `stop` takes the write lock, so it never runs underneath a call.
        let guard = self.inner.read().unwrap_or_else(|p| p.into_inner());
        f(guard.as_ref().ok_or_else(|| failed("The engine has stopped."))?)
    }
}

fn send_id(text: &str) -> Result<core::SendId, NearbyError> {
    text.parse::<u128>().map(core::SendId).map_err(|_| failed("That is not a valid send id."))
}

#[uniffi::export]
impl Engine {
    #[uniffi::constructor]
    pub fn start(config: EngineConfig, sink: Arc<dyn EventSink>) -> Result<Arc<Engine>, NearbyError> {
        let cfg = core::EngineConfig {
            data_dir: config.data_dir.into(),
            device_name: config.device_name,
            secrets: match config.test_secrets_dir {
                Some(dir) => core::SecretBackend::FileForTests(dir.into()),
                None => core::SecretBackend::Os { service: "com.nalepalabs.nearby".to_string() },
            },
            listen_port: config.listen_port,
            discovery: config.discovery,
            receive_folder: config.receive_folder.map(PathBuf::from),
            clock: Arc::new(core::SystemClock),
            same_machine_for_tests: false,
        };
        let engine = core::Engine::start(cfg, Arc::new(Forward(sink)))?;
        Ok(Arc::new(Engine { inner: RwLock::new(Some(engine)) }))
    }

    pub fn listen_addr(&self) -> Result<String, NearbyError> {
        self.with(|e| Ok(e.listen_addr().to_string()))
    }

    pub fn device_id(&self) -> Result<String, NearbyError> {
        self.with(|e| Ok(e.device_id().to_string()))
    }

    /// Stops the engine. Every later call fails with "The engine has stopped."
    pub fn stop(&self) {
        // A pairing in progress holds a read lock until it ends or times out. End it first, or
        // the write lock below would wait for all of its time.
        if let Some(engine) = self.inner.read().unwrap_or_else(|p| p.into_inner()).as_ref() {
            engine.cancel_pairing();
        }
        let taken = self.inner.write().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(engine) = taken {
            engine.stop();
        }
    }

    pub fn peers(&self) -> Result<Vec<PeerStatus>, NearbyError> {
        self.with(|e| {
            Ok(e.peers()
                .into_iter()
                .map(|p| PeerStatus {
                    id: p.id.to_string(),
                    name: p.name,
                    reachable: p.reachable,
                    last_seen: p.last_seen.and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_secs()),
                })
                .collect())
        })
    }

    pub fn refresh_now(&self) -> Result<(), NearbyError> {
        self.with(|e| Ok(e.refresh_now()))
    }

    pub fn begin_pairing(&self) -> Result<String, NearbyError> {
        self.with(|e| Ok(e.begin_pairing()?))
    }

    pub fn cancel_pairing(&self) -> Result<(), NearbyError> {
        self.with(|e| Ok(e.cancel_pairing()))
    }

    pub fn pairing_candidates(&self) -> Result<Vec<PairingCandidate>, NearbyError> {
        self.with(|e| {
            Ok(e.pairing_candidates()
                .into_iter()
                .map(|c| PairingCandidate { id: c.id, name: c.name, addr: c.addr.to_string() })
                .collect())
        })
    }

    /// Blocks until pairing has finished. Call it from a plain thread, never the main thread.
    pub fn complete_pairing(&self, target: PairTarget, code: String) -> Result<String, NearbyError> {
        let target = match target {
            PairTarget::Candidate { id } => core::PairTarget::Candidate(id),
            PairTarget::Address { addr: text } => core::PairTarget::Address(addr(&text)?),
        };
        self.with(|e| Ok(e.complete_pairing(target, &code)?.to_string()))
    }

    pub fn forget(&self, id: String) -> Result<(), NearbyError> {
        self.with(|e| Ok(e.forget(&peer_id(&id)?)?))
    }

    pub fn send_paths(&self, to: String, paths: Vec<String>) -> Result<String, NearbyError> {
        let to = peer_id(&to)?;
        self.with(|e| Ok(e.send_paths(&to, paths.into_iter().map(PathBuf::from).collect())?.0.to_string()))
    }

    /// Sends text to a paired computer. It waits on the list like files do.
    pub fn send_text(&self, to: String, text: String) -> Result<String, NearbyError> {
        let to = peer_id(&to)?;
        self.with(|e| Ok(e.send_text(&to, text)?.0.to_string()))
    }

    /// Sends that have not finished, oldest first.
    pub fn waiting(&self) -> Result<Vec<WaitingItem>, NearbyError> {
        self.with(|e| {
            Ok(e.waiting()
                .into_iter()
                .map(|w| WaitingItem {
                    names: w.names,
                    total_bytes: w.total_bytes,
                    expires: w.expires.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs()),
                    id: w.id.0.to_string(),
                    to: w.to.to_string(),
                    created: w.created.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs()),
                    state: match w.state {
                        core::WaitingState::Waiting => WaitingState::Waiting,
                        core::WaitingState::Sending => WaitingState::Sending,
                        core::WaitingState::Blocked(reason) => WaitingState::Blocked {
                            reason: match reason {
                                core::BlockReason::Changed => BlockReason::Changed,
                                core::BlockReason::Missing => BlockReason::Missing,
                            },
                        },
                    },
                })
                .collect())
        })
    }

    /// Takes a send off the list, and stops it if it is under way.
    pub fn cancel(&self, send_id_text: String) -> Result<(), NearbyError> {
        let id = send_id(&send_id_text)?;
        self.with(|e| Ok(e.cancel(id)?))
    }

    /// What was sent and received, newest first. Names and sizes, never contents.
    pub fn activity(&self, limit: u32) -> Result<Vec<ActivityItem>, NearbyError> {
        use core::{ActivityResult as R, Direction as D};
        self.with(|e| {
            Ok(e.activity(limit as usize)
                .into_iter()
                .map(|a| ActivityItem {
                    when: a.when.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs()),
                    direction: match a.direction {
                        D::Sent => ActivityDirection::Sent,
                        D::Received => ActivityDirection::Received,
                        D::Problem => ActivityDirection::Problem,
                    },
                    peer_name: a.peer_name,
                    peer_id: a.peer_id.map(|id| id.to_string()).unwrap_or_default(),
                    items: a.items,
                    total_bytes: a.total_bytes,
                    result: match a.result {
                        R::Succeeded => ActivityOutcome::Succeeded,
                        R::Failed => ActivityOutcome::Failed,
                        R::Blocked => ActivityOutcome::Blocked,
                    },
                    detail: a.detail,
                })
                .collect())
        })
    }

    pub fn settings(&self) -> Result<SettingsValues, NearbyError> {
        self.with(|e| {
            let s = e.settings();
            Ok(SettingsValues {
                receive_folder: s.receive_folder.to_string_lossy().into_owned(),
                log_retention_days: s.log_retention_days,
            })
        })
    }

    pub fn set_settings(&self, s: SettingsValues) -> Result<(), NearbyError> {
        self.with(|e| {
            Ok(e.set_settings(core::Settings {
                receive_folder: PathBuf::from(s.receive_folder),
                log_retention_days: s.log_retention_days,
            })?)
        })
    }

    /// Can take a couple of seconds: call it off the main thread. With no id, checks the network
    /// alone.
    pub fn diagnose(&self, id: Option<String>) -> Result<Finding, NearbyError> {
        let id = id.as_deref().map(peer_id).transpose()?;
        self.with(|e| {
            let d = e.diagnose(id.as_ref());
            Ok(Finding {
                cause: match d.cause {
                    core::Cause::Firewall => DiagnosisCause::Firewall,
                    core::Cause::MacPermissionDenied => DiagnosisCause::MacPermissionDenied,
                    core::Cause::Vpn => DiagnosisCause::Vpn,
                    core::Cause::RouterBlocking => DiagnosisCause::RouterBlocking,
                    core::Cause::OtherComputerOff => DiagnosisCause::OtherComputerOff,
                    core::Cause::NoNetwork => DiagnosisCause::NoNetwork,
                    core::Cause::AllGood => DiagnosisCause::AllGood,
                },
                message: d.message,
                fix: d.fix,
            })
        })
    }

    pub fn disk_encryption(&self) -> Result<DiskState, NearbyError> {
        self.with(|e| {
            Ok(match e.disk_encryption() {
                core::DiskEncryption::On => DiskState::On,
                core::DiskEncryption::Off => DiskState::Off,
                core::DiskEncryption::Unknown => DiskState::Unknown,
            })
        })
    }

    /// `addr` is `ip:port`. It only counts if the computer answers there with its pinned key.
    pub fn set_manual_address(&self, id: String, addr_text: String) -> Result<(), NearbyError> {
        let id = peer_id(&id)?;
        let address = addr(&addr_text)?;
        self.with(|e| Ok(e.set_manual_address(&id, address)?))
    }

    /// Sends what is there now as a new send and takes the old one off the list. Returns the new id.
    pub fn resend_latest(&self, send_id_text: String) -> Result<String, NearbyError> {
        let id = send_id(&send_id_text)?;
        self.with(|e| Ok(e.resend_latest(id)?.0.to_string()))
    }
}
