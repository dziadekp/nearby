//! Task 3: finding paired computers, remembering where they were, and proving who answered.
//! Real engines, real multicast DNS on this computer's network, real sockets.

use std::fs;
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use mdns_sd::{ServiceDaemon, ServiceEvent};
use nearby_core::discovery::{SERVICE_TYPE, network_key};
use nearby_core::secure;
use nearby_core::{
    Engine, EngineConfig, Event, EventSink, Identity, PairTarget, Peer, PeerId, SecretBackend,
    SendId, Store, SystemClock,
};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

/// Tests that use real multicast take turns, so engines from one test never queue up probes for
/// engines of another. Different processes cannot meet: every instance name is random.
static ON_THE_AIR: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn on_the_air() -> std::sync::MutexGuard<'static, ()> {
    ON_THE_AIR.lock().unwrap_or_else(|p| p.into_inner())
}

struct ChannelSink(mpsc::Sender<Event>);

impl EventSink for ChannelSink {
    fn on_event(&self, event: Event) {
        let _ = self.0.send(event);
    }
}

struct Node {
    engine: Engine,
    inbox: PathBuf,
    events: mpsc::Receiver<Event>,
    dir: TempDir,
}

impl Node {
    fn start(name: &str, discovery: bool) -> Node {
        Node::start_in(TempDir::new().unwrap(), name, discovery)
    }

    fn start_in(dir: TempDir, name: &str, discovery: bool) -> Node {
        Node::start_on(dir, name, discovery, 0)
    }

    fn start_on(dir: TempDir, name: &str, discovery: bool, listen_port: u16) -> Node {
        let inbox = dir.path().join("inbox");
        fs::create_dir_all(&inbox).unwrap();
        let (tx, events) = mpsc::channel();
        let engine = Engine::start(
            EngineConfig {
                data_dir: dir.path().join("data"),
                device_name: name.to_string(),
                secrets: SecretBackend::FileForTests(dir.path().join("secrets")),
                listen_port,
                discovery,
                receive_folder: Some(inbox.clone()),
                clock: Arc::new(SystemClock),
                same_machine_for_tests: true,
            },
            Arc::new(ChannelSink(tx)),
        )
        .unwrap();
        Node {
            engine,
            inbox,
            events,
            dir,
        }
    }

    /// Stops and starts again with the same key and saved computers.
    fn restart(self, discovery: bool) -> Node {
        let Node { engine, dir, .. } = self;
        engine.stop();
        Node::start_in(dir, "restarted", discovery)
    }

    fn id(&self) -> PeerId {
        self.engine.device_id()
    }

    fn addr(&self) -> SocketAddr {
        self.engine.listen_addr()
    }

    fn reachable(&self, id: &PeerId) -> bool {
        self.engine
            .peers()
            .iter()
            .any(|peer| peer.id == *id && peer.reachable)
    }

    fn outcome(&self, send_id: SendId) -> Result<PeerId, String> {
        loop {
            match self.events.recv_timeout(WAIT).expect("no event") {
                Event::Sent { send_id: id, peer } if id == send_id => return Ok(peer),
                Event::Failed {
                    send_id: id,
                    reason,
                } if id == send_id => return Err(reason),
                _ => {}
            }
        }
    }

    fn source(&self, name: &str, contents: &[u8]) -> PathBuf {
        let folder = self.dir.path().join("outgoing");
        fs::create_dir_all(&folder).unwrap();
        let path = folder.join(name);
        fs::write(&path, contents).unwrap();
        path
    }
}

/// Polls until `check` holds or `within` has passed.
fn eventually(within: Duration, mut check: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + within;
    loop {
        if check() {
            return true;
        }
        if Instant::now() >= end {
            return false;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

/// `shower` shows a code and `joiner` types it, over the shower's own address.
fn pair(shower: &Node, joiner: &Node) {
    let code = shower.engine.begin_pairing().unwrap();
    joiner
        .engine
        .complete_pairing(PairTarget::Address(shower.addr()), &code)
        .unwrap();
}

#[test]
fn paired_engines_find_each_other() {
    let _turn = on_the_air();
    let shower = Node::start("shower", true);
    let joiner = Node::start("joiner", true);
    pair(&shower, &joiner);

    // The shower was never told where the joiner is: only the network can say.
    assert!(
        eventually(Duration::from_secs(3), || shower.reachable(&joiner.id())),
        "the showing computer never found the joining one"
    );
    assert!(eventually(Duration::from_secs(3), || joiner.reachable(&shower.id())));
    let status = shower
        .engine
        .peers()
        .into_iter()
        .find(|peer| peer.id == joiner.id())
        .unwrap();
    assert!(status.last_seen.is_some());

    // The app is told, so it need not poll.
    assert!(
        shower
            .events
            .try_iter()
            .any(|event| event == Event::PeersChanged)
    );

    // Going away shows as offline.
    let gone = joiner.id();
    joiner.engine.stop();
    assert!(
        eventually(Duration::from_secs(10), || !shower.reachable(&gone)),
        "a computer that left still shows as reachable"
    );
}

#[test]
fn after_pairing_either_side_can_send() {
    let _turn = on_the_air();
    let shower = Node::start("shower", true);
    let joiner = Node::start("joiner", true);
    pair(&shower, &joiner);

    // The joiner knew where to go from the start.
    let first = joiner.source("to-shower.txt", b"from the joiner");
    let send_id = joiner.engine.send_paths(&shower.id(), vec![first]).unwrap();
    assert_eq!(joiner.outcome(send_id), Ok(shower.id()));
    assert_eq!(
        fs::read(shower.inbox.join("to-shower.txt")).unwrap(),
        b"from the joiner"
    );

    // The shower had no address for the joiner and finds one by itself.
    let second = shower.source("to-joiner.txt", b"from the shower");
    let send_id = shower
        .engine
        .send_paths(&joiner.id(), vec![second])
        .unwrap();
    assert_eq!(shower.outcome(send_id), Ok(joiner.id()));
    assert_eq!(
        fs::read(joiner.inbox.join("to-joiner.txt")).unwrap(),
        b"from the shower"
    );
}

#[test]
fn remembered_address_answers_without_mdns() {
    let _turn = on_the_air();
    let shower = Node::start("shower", true);
    let joiner = Node::start("joiner", true);
    pair(&shower, &joiner);
    // The shower learns where the joiner is from the network, and remembers it.
    assert!(eventually(Duration::from_secs(5), || shower.reachable(&joiner.id())));
    let joiner_id = joiner.id();
    let joiner_port = joiner.addr().port();

    // The joiner goes away, and the shower restarts with discovery off and settles: its start-up
    // pass finds nobody.
    let Node { engine, dir, .. } = joiner;
    engine.stop();
    let shower = shower.restart(false);
    // Wait until the start-up pass has really ended: it found nobody, and the next one is 15
    // seconds away.
    assert!(
        eventually(Duration::from_secs(10), || shower.engine.passes_finished()
            >= 1),
        "the start-up pass never ended"
    );
    assert!(!shower.reachable(&joiner_id));

    // The joiner comes back at the same place, inside the 15 second gap before the next pass.
    // Only `refresh_now` can make the shower look.
    let _joiner = Node::start_on(dir, "joiner", false, joiner_port);
    shower.engine.refresh_now();
    assert!(
        eventually(Duration::from_secs(1), || shower.reachable(&joiner_id)),
        "the remembered address did not answer"
    );
    assert!(shower.engine.pairing_candidates().is_empty());
}

#[test]
fn a_silent_address_does_not_hold_up_a_computer_that_answers() {
    let live = Node::start("live", false);
    let a = Node::start("a", false);

    // A paired computer whose only address accepts connections and never answers.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let silent_addr = silent.local_addr().unwrap();
    let held = Arc::new(std::sync::Mutex::new(Vec::new()));
    let keep = held.clone();
    thread::spawn(move || {
        for socket in silent.incoming().flatten() {
            keep.lock().unwrap().push(socket);
        }
    });
    let dead_dir = TempDir::new().unwrap();
    let dead_id = Identity::load_or_create(&SecretBackend::FileForTests(dead_dir.path().join("s")))
        .unwrap()
        .id();
    let store = Store::open(&a.dir.path().join("data")).unwrap();
    for (id, addr) in [(dead_id, silent_addr), (live.id(), live.addr())] {
        store
            .add_peer(Peer {
                id,
                name: "other".to_string(),
                addr: Some(addr),
            })
            .unwrap();
    }
    // Restart so the start-up pass sees both.
    let started = Instant::now();
    let a = a.restart(false);
    assert!(
        eventually(Duration::from_secs(1), || a.reachable(&live.id())),
        "the live computer waited for the silent one"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(
        a.events
            .try_iter()
            .any(|event| event == Event::PeersChanged),
        "the app was not told at once"
    );
    assert!(!a.reachable(&dead_id));
}

#[test]
fn copied_name_with_wrong_key_stays_offline() {
    let a = Node::start("a", false);

    // A paired computer, as far as `a` is concerned, that is not the one answering at the address.
    let pinned = TempDir::new().unwrap();
    let pinned_id = Identity::load_or_create(&SecretBackend::FileForTests(pinned.path().join("s")))
        .unwrap()
        .id();
    Store::open(&a.dir.path().join("data"))
        .unwrap()
        .add_peer(Peer {
            id: pinned_id,
            name: "Copied name".to_string(),
            addr: None,
        })
        .unwrap();

    // The impostor completes the handshake with its own key, then listens for anything else.
    let impostor_dir = TempDir::new().unwrap();
    let impostor = Identity::load_or_create(&SecretBackend::FileForTests(
        impostor_dir.path().join("secrets"),
    ))
    .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (heard_tx, heard_rx) = mpsc::channel();
    thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            listener.set_nonblocking(true).unwrap();
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            while let Ok((tcp, _)) = listener.accept().await {
                let Ok((mut stream, _)) = secure::accept(tcp, &impostor).await else {
                    continue;
                };
                let heard = tokio::time::timeout(Duration::from_secs(2), stream.recv()).await;
                let _ = heard_tx.send(matches!(heard, Ok(Ok(_))));
            }
        });
    });

    a.engine.set_manual_address(&pinned_id, addr).unwrap();
    a.engine.refresh_now();
    let handshake_done = heard_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the engine never connected to check");
    assert!(!handshake_done, "something was sent to the wrong computer");
    assert!(!a.reachable(&pinned_id));

    // And it stays that way after more checks.
    a.engine.refresh_now();
    thread::sleep(Duration::from_millis(500));
    assert!(!a.reachable(&pinned_id));
    assert!(
        a.engine
            .send_paths(&pinned_id, vec![a.source("x.txt", b"x")])
            .is_ok()
    );
    // The send waits instead of failing, and nothing reaches the wrong key.
    thread::sleep(Duration::from_secs(2));
    assert_eq!(a.engine.waiting().len(), 1);
    assert!(a.events.try_iter().all(|event| !matches!(event, Event::Failed { .. })));
}

impl Node {
    /// The reason of the next failed send.
    fn outcome_any(&self) -> String {
        loop {
            if let Event::Failed { reason, .. } = self.events.recv_timeout(WAIT).expect("no event")
            {
                return reason;
            }
        }
    }
}

#[test]
fn address_is_kept_per_network() {
    let dir = TempDir::new().unwrap();
    let id = PeerId([7; 32]);
    let (home, office) = ([1u8; 16], [2u8; 16]);
    let (at_home, at_office): (SocketAddr, SocketAddr) = (
        "192.168.1.20:47820".parse().unwrap(),
        "10.0.4.9:50001".parse().unwrap(),
    );
    {
        let store = Store::open(dir.path()).unwrap();
        store
            .add_peer(Peer {
                id,
                name: "Other".to_string(),
                addr: None,
            })
            .unwrap();
        store.remember_address(&id, &home, at_home).unwrap();
        store.remember_address(&id, &office, at_office).unwrap();
    }
    // A fresh store reads what was written, and each network has its own answer.
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(store.address_on(&id, &home), Some(at_home));
    assert_eq!(store.address_on(&id, &office), Some(at_office));
    assert_eq!(store.address_on(&id, &[3u8; 16]), None);
    assert_eq!(store.address_on(&PeerId([8; 32]), &home), None);

    // A newer address on one network replaces only that network's.
    let moved: SocketAddr = "192.168.1.21:47820".parse().unwrap();
    store.remember_address(&id, &home, moved).unwrap();
    assert_eq!(store.address_on(&id, &home), Some(moved));
    assert_eq!(store.address_on(&id, &office), Some(at_office));

    // Forgetting a computer forgets where it was.
    store.remove_peer(&id).unwrap();
    assert_eq!(store.address_on(&id, &home), None);
    assert_eq!(store.address_on(&id, &office), None);

    // The network key is steady from one call to the next.
    assert_eq!(network_key(), network_key());
}

#[test]
fn the_engine_remembers_addresses_under_the_network_it_is_on() {
    let a = Node::start("a", false);
    let b = Node::start("b", false);
    pair(&b, &a);
    let store = Store::open(&a.dir.path().join("data")).unwrap();
    assert_eq!(store.address_on(&b.id(), &network_key()), Some(b.addr()));
    assert_eq!(store.address_on(&b.id(), &[9u8; 16]), None);
}

#[test]
fn announcement_holds_no_identifying_details() {
    let _turn = on_the_air();
    let secret = "Sams Secret MacBook";
    let node = Node::start(secret, true);
    let port = node.addr().port();

    let daemon = ServiceDaemon::new().unwrap();
    let browse = daemon.browse(SERVICE_TYPE).unwrap();
    let end = Instant::now() + Duration::from_secs(10);
    let mut seen = None;
    while seen.is_none() && Instant::now() < end {
        if let Ok(ServiceEvent::ServiceResolved(info)) =
            browse.recv_timeout(Duration::from_millis(200))
            && info.get_port() == port
        {
            seen = Some(info);
        }
    }
    let info = seen.expect("the announcement never appeared");
    let everything = format!(
        "{} {} {:?}",
        info.get_fullname(),
        info.get_hostname(),
        info.get_properties()
    )
    .to_lowercase();
    for word in ["sams", "secret", "macbook", "shower"] {
        assert!(!everything.contains(word), "{everything}");
    }
    let keys: Vec<&str> = info.get_properties().iter().map(|p| p.key()).collect();
    assert_eq!(keys, ["v"], "only the version may be in the text record");
    assert!(info.get_fullname().starts_with("nb-"));
    let _ = daemon.shutdown();
}

#[test]
fn a_computer_in_pairing_mode_can_be_picked_from_a_list() {
    let _turn = on_the_air();
    let shower = Node::start("Studio iMac", true);
    let joiner = Node::start("joiner", true);

    // Not in pairing mode: not listed.
    thread::sleep(Duration::from_secs(1));
    let listed = |node: &Node| {
        node.engine
            .pairing_candidates()
            .iter()
            .any(|candidate| candidate.name == "Studio iMac")
    };
    assert!(!listed(&joiner));

    let code = shower.engine.begin_pairing().unwrap();
    let mut candidate = None;
    assert!(eventually(Duration::from_secs(5), || {
        candidate = joiner
            .engine
            .pairing_candidates()
            .into_iter()
            .find(|candidate| candidate.name == "Studio iMac");
        candidate.is_some()
    }));
    let candidate = candidate.unwrap();
    let peer = joiner
        .engine
        .complete_pairing(PairTarget::Candidate(candidate.id.clone()), &code)
        .unwrap();
    assert_eq!(peer, shower.id());

    // Out of pairing mode the name goes off the network again.
    assert!(
        eventually(Duration::from_secs(8), || !listed(&joiner)),
        "the name stayed announced after pairing mode ended"
    );
    assert!(
        joiner
            .engine
            .complete_pairing(PairTarget::Candidate(candidate.id), &code)
            .is_err()
    );
}

#[test]
fn flood_of_silent_connections_does_not_block_a_paired_send() {
    let a = Node::start("a", false);
    let b = Node::start("b", false);
    for (node, other) in [(&a, &b), (&b, &a)] {
        Store::open(&node.dir.path().join("data"))
            .unwrap()
            .add_peer(Peer {
                id: other.id(),
                name: "other".to_string(),
                addr: Some(other.addr()),
            })
            .unwrap();
    }

    let mut flood: Vec<TcpStream> = (0..200)
        .map(|_| TcpStream::connect(b.addr()).unwrap())
        .collect();

    let source = a.source("through-the-flood.txt", b"still arrives");
    let send_id = a.engine.send_paths(&b.id(), vec![source]).unwrap();
    let started = Instant::now();
    assert_eq!(a.outcome(send_id), Ok(b.id()));
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(
        fs::read(b.inbox.join("through-the-flood.txt")).unwrap(),
        b"still arrives"
    );

    // The oldest silent connections were let go to make room.
    use std::io::Read;
    flood[0]
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut byte = [0u8; 1];
    match flood[0].read(&mut byte) {
        Ok(0) => {}
        Err(error)
            if !matches!(
                error.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ) => {}
        other => panic!("the oldest silent connection was still being held: {other:?}"),
    }
}

/// An address of this computer that is not loopback, so connections from it come from a
/// different source address than connections to 127.0.0.1 do.
fn lan_address() -> Option<std::net::IpAddr> {
    let probe = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    probe.connect("192.0.2.1:9").ok()?;
    let ip = probe.local_addr().ok()?.ip();
    (!ip.is_loopback() && !ip.is_unspecified()).then_some(ip)
}

#[test]
#[ignore = "connects over the LAN on purpose, so the Mac firewall must allow this test program"]
fn a_flood_that_keeps_going_does_not_block_paired_sends() {
    let _turn = on_the_air();
    let a = Node::start("a", false);
    let b = Node::start("b", false);
    // The flood comes through 127.0.0.1. The paired sender reaches `b` by this computer's own
    // network address, so the two have different source addresses.
    let lan = lan_address().expect("this computer has no network address besides loopback");
    let paired_way = SocketAddr::new(lan, b.addr().port());
    for (node, other, addr) in [(&a, &b, paired_way), (&b, &a, a.addr())] {
        Store::open(&node.dir.path().join("data"))
            .unwrap()
            .add_peer(Peer {
                id: other.id(),
                name: "other".to_string(),
                addr: Some(addr),
            })
            .unwrap();
    }
    let target = b.addr();

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flooders: Vec<_> = (0..4)
        .map(|_| {
            let stop = stop.clone();
            thread::spawn(move || {
                let mut held = std::collections::VecDeque::new();
                let mut opened = 0u64;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    if let Ok(socket) = TcpStream::connect_timeout(&target, Duration::from_secs(1))
                    {
                        opened += 1;
                        held.push_back(socket);
                        if held.len() > 300 {
                            held.pop_front();
                        }
                    }
                }
                opened
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(500));

    let mut failed = Vec::new();
    for round in 0..30 {
        let source = a.source(&format!("through-{round}.txt"), b"still arrives");
        let send_id = a.engine.send_paths(&b.id(), vec![source]).unwrap();
        if let Err(reason) = a.outcome(send_id) {
            failed.push(reason);
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let opened: u64 = flooders.into_iter().map(|f| f.join().unwrap()).sum();
    assert!(opened > 100, "the flood barely ran: {opened} connections");
    assert!(
        failed.is_empty(),
        "{} of 30 sends failed: {failed:?}",
        failed.len()
    );
}

#[test]
fn a_typed_address_never_replaces_one_that_works() {
    let a = Node::start("a", false);
    let b = Node::start("b", false);
    pair(&b, &a);
    a.engine.refresh_now();
    assert!(eventually(Duration::from_secs(3), || a.reachable(&b.id())));
    let store = Store::open(&a.dir.path().join("data")).unwrap();
    let good = store.address_on(&b.id(), &network_key()).unwrap();

    // A typo is accepted, but the good address stays the remembered one and keeps working.
    let typo: SocketAddr = "127.0.0.1:1".parse().unwrap();
    a.engine.set_manual_address(&b.id(), typo).unwrap();
    assert_eq!(store.address_on(&b.id(), &network_key()), Some(good));
    a.engine.refresh_now();
    thread::sleep(Duration::from_millis(500));
    assert!(a.reachable(&b.id()));
    assert_eq!(store.address_on(&b.id(), &network_key()), Some(good));
}

#[test]
fn a_typed_address_is_promoted_once_a_handshake_passes() {
    let a = Node::start("a", false);
    let b = Node::start("b", false);
    // `a` knows `b` is paired but not where it is.
    Store::open(&a.dir.path().join("data"))
        .unwrap()
        .add_peer(Peer {
            id: b.id(),
            name: "b".to_string(),
            addr: None,
        })
        .unwrap();
    Store::open(&b.dir.path().join("data"))
        .unwrap()
        .add_peer(Peer {
            id: a.id(),
            name: "a".to_string(),
            addr: None,
        })
        .unwrap();
    assert!(!a.reachable(&b.id()));
    a.engine.set_manual_address(&b.id(), b.addr()).unwrap();
    assert!(eventually(Duration::from_secs(3), || a.reachable(&b.id())));
    let store = Store::open(&a.dir.path().join("data")).unwrap();
    assert_eq!(store.address_on(&b.id(), &network_key()), Some(b.addr()));
    assert_eq!(store.typed_address_on(&b.id(), &network_key()), None);
    let source = a.source("typed.txt", b"found by hand");
    let send_id = a.engine.send_paths(&b.id(), vec![source]).unwrap();
    assert_eq!(a.outcome(send_id), Ok(b.id()));
}

#[test]
fn discovery_that_fails_to_start_is_retried_and_explained() {
    let _turn = on_the_air();
    let tries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = tries.clone();
    let dir = TempDir::new().unwrap();
    let (tx, _events) = mpsc::channel();
    let engine = Engine::start_with(
        EngineConfig {
            data_dir: dir.path().join("data"),
            device_name: "Flaky".to_string(),
            secrets: SecretBackend::FileForTests(dir.path().join("secrets")),
            listen_port: 0,
            discovery: true,
            receive_folder: Some(dir.path().join("inbox")),
            clock: Arc::new(SystemClock),
            same_machine_for_tests: true,
        },
        Arc::new(ChannelSink(tx)),
        Some(Box::new(move || {
            if counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 2 {
                anyhow::bail!("the network refused to start");
            }
            Ok(Arc::new(nearby_core::discovery::MdnsDiscovery::start()?)
                as Arc<dyn nearby_core::discovery::Discovery>)
        })),
    )
    .unwrap();
    // The reason is kept for the app to show.
    assert_eq!(
        engine.discovery_problem().as_deref(),
        Some("the network refused to start")
    );

    // It tries again by itself and then announces: another computer sees this one in pairing mode.
    let other = Node::start("other", true);
    engine.begin_pairing().unwrap();
    assert!(
        eventually(Duration::from_secs(20), || other
            .engine
            .pairing_candidates()
            .iter()
            .any(|candidate| candidate.name == "Flaky")),
        "discovery never came up"
    );
    assert_eq!(engine.discovery_problem(), None);
    assert!(tries.load(std::sync::atomic::Ordering::Relaxed) >= 3);
}

/// A fake network: whatever the test puts in the list is what the engine sees.
struct FakeNetwork(Arc<std::sync::Mutex<Vec<nearby_core::discovery::Found>>>);

impl nearby_core::discovery::Discovery for FakeNetwork {
    fn announce(&self, _: &nearby_core::discovery::Announcement) -> anyhow::Result<()> {
        Ok(())
    }

    fn found(&self) -> Vec<nearby_core::discovery::Found> {
        self.0.lock().unwrap().clone()
    }
}

type Shelf = Arc<std::sync::Mutex<Vec<nearby_core::discovery::Found>>>;

/// An engine that sees only what is put on the shelf.
fn node_on_a_fake_network(shelf: &Shelf) -> Node {
    fake_network_node(shelf, false)
}

fn fake_network_node(shelf: &Shelf, same_machine: bool) -> Node {
    let dir = TempDir::new().unwrap();
    let inbox = dir.path().join("inbox");
    fs::create_dir_all(&inbox).unwrap();
    let (tx, events) = mpsc::channel();
    let shelf = shelf.clone();
    let engine = Engine::start_with(
        EngineConfig {
            data_dir: dir.path().join("data"),
            device_name: "fake".to_string(),
            secrets: SecretBackend::FileForTests(dir.path().join("secrets")),
            listen_port: 0,
            discovery: true,
            receive_folder: Some(inbox.clone()),
            clock: Arc::new(SystemClock),
            same_machine_for_tests: same_machine,
        },
        Arc::new(ChannelSink(tx)),
        Some(Box::new(move || {
            Ok(Arc::new(FakeNetwork(shelf.clone())) as Arc<dyn nearby_core::discovery::Discovery>)
        })),
    )
    .unwrap();
    Node {
        engine,
        inbox,
        events,
        dir,
    }
}

fn found(instance: &str, addrs: Vec<SocketAddr>) -> nearby_core::discovery::Found {
    nearby_core::discovery::Found {
        instance: instance.to_string(),
        addrs,
        version: 1,
        pairing_name: None,
    }
}

/// An address that accepts connections and never says a word. Counts how many it was given.
fn silent_address() -> (SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = count.clone();
    thread::spawn(move || {
        let mut held = Vec::new();
        for socket in listener.incoming().flatten() {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            held.push(socket);
        }
    });
    (addr, count)
}

fn pin_both(a: &Node, b: &Node) {
    for (node, other) in [(a, b), (b, a)] {
        Store::open(&node.dir.path().join("data"))
            .unwrap()
            .add_peer(Peer {
                id: other.id(),
                name: "other".to_string(),
                addr: None,
            })
            .unwrap();
    }
}

/// The test setting moves a discovered address to this computer, and without it the announced
/// address is left exactly as heard. The app and the command line run without it.
#[test]
fn only_the_test_setting_rewrites_a_discovered_address() {
    let announced: SocketAddr = "10.0.4.9:50001".parse().unwrap();
    let shelf: Shelf = Arc::default();
    shelf.lock().unwrap().push(nearby_core::discovery::Found {
        pairing_name: Some("Studio iMac".to_string()),
        ..found("nb-other", vec![announced])
    });
    let address_on = |same_machine| {
        let node = fake_network_node(&shelf, same_machine);
        node.engine.pairing_candidates()[0].addr
    };
    assert_eq!(address_on(false), announced);
    assert_eq!(address_on(true), "127.0.0.1:50001".parse().unwrap());
}

#[test]
fn seven_silent_addresses_do_not_hide_the_real_one() {
    let shelf: Shelf = Arc::default();
    let a = node_on_a_fake_network(&shelf);
    let b = Node::start("b", false);
    pin_both(&a, &b);
    // Seven addresses added by someone else, all silent, listed ahead of the real one.
    let mut addrs: Vec<SocketAddr> = (0..7).map(|_| silent_address().0).collect();
    addrs.push(b.addr());
    shelf.lock().unwrap().push(found("nb-poisoned", addrs));
    let started = Instant::now();
    assert!(
        eventually(Duration::from_secs(8), || a.reachable(&b.id())),
        "the real address was never tried"
    );
    // One timeout at the very most, not seven in a row.
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn low_numbered_addresses_cannot_push_out_a_same_subnet_one() {
    use nearby_core::discovery::{MAX_ADDRS_PER_INSTANCE, rank_and_cap};
    let locals = [("192.168.1.5".parse().unwrap(), 24u8)];
    let port = 47820;
    let mut addrs: Vec<SocketAddr> = (1..=20)
        .map(|n| SocketAddr::from(([10, 0, 0, n], port)))
        .collect();
    let real: SocketAddr = SocketAddr::from(([192, 168, 1, 77], port));
    addrs.push(real);
    addrs.push(SocketAddr::from(([8, 8, 8, 8], port)));
    let kept = rank_and_cap(addrs, &locals, MAX_ADDRS_PER_INSTANCE);
    assert_eq!(kept.len(), MAX_ADDRS_PER_INSTANCE);
    assert_eq!(kept[0], real, "the same-subnet address comes first");
    // Other private ranges rank ahead of public ones, and loopback comes last.
    let kept = rank_and_cap(
        vec![
            SocketAddr::from(([127, 0, 0, 1], port)),
            SocketAddr::from(([8, 8, 8, 8], port)),
            SocketAddr::from(([10, 0, 0, 1], port)),
        ],
        &locals,
        3,
    );
    assert_eq!(kept[0].ip().to_string(), "10.0.0.1");
    assert_eq!(kept[2].ip().to_string(), "127.0.0.1");
}

#[test]
fn a_full_table_still_admits_a_real_computer() {
    use nearby_core::discovery::SeenTable;
    let mut table = SeenTable::new(4);
    let fake = |n: u8| {
        found(
            &format!("fake-{n}"),
            vec![SocketAddr::from(([10, 0, 0, n], 1))],
        )
    };
    for n in 0..4 {
        assert!(table.insert(format!("fake-{n}"), fake(n)));
        thread::sleep(Duration::from_millis(2));
    }
    // One of them has proven a paired key; it must stay whatever else happens.
    table.mark_proven("fake-0");
    // Keeping the others alive does not lock out a newcomer: the least recently announced goes.
    thread::sleep(Duration::from_millis(2));
    assert!(table.insert("fake-1".into(), fake(1)));
    assert!(table.insert(
        "real".into(),
        found("real", vec![SocketAddr::from(([192, 168, 1, 9], 2))])
    ));
    let kept: Vec<String> = table.all().into_iter().map(|f| f.instance).collect();
    assert_eq!(table.len(), 4);
    assert!(kept.contains(&"real".to_string()));
    assert!(
        kept.contains(&"fake-0".to_string()),
        "a proven entry was evicted"
    );
    assert!(
        !kept.contains(&"fake-2".to_string()),
        "the stalest entry stayed"
    );

    // A table holding nothing but proven computers refuses rather than evict one.
    let mut full = SeenTable::new(1);
    full.insert("a".into(), fake(1));
    full.mark_proven("fake-1");
    assert!(!full.insert("b".into(), fake(2)));
}

#[test]
fn a_computer_that_never_answers_is_left_alone_for_a_while() {
    let shelf: Shelf = Arc::default();
    let a = node_on_a_fake_network(&shelf);
    let (addr, hits) = silent_address();
    shelf.lock().unwrap().push(found("nb-silent", vec![addr]));
    assert!(eventually(Duration::from_secs(10), || a
        .engine
        .passes_finished()
        >= 1));
    let first = hits.load(std::sync::atomic::Ordering::Relaxed);
    assert!(first >= 1, "the silent address was never tried");

    // Something else on the network changes, which starts another pass on its own. The silent
    // computer was recorded as silent when its probing began, so it is not tried again.
    let (other, _) = silent_address();
    shelf.lock().unwrap().push(found("nb-other", vec![other]));
    let passes = a.engine.passes_finished();
    assert!(eventually(Duration::from_secs(10), || a
        .engine
        .passes_finished()
        > passes));
    assert_eq!(hits.load(std::sync::atomic::Ordering::Relaxed), first);
}
