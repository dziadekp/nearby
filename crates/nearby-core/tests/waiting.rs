//! Task 8, chunk A: a send waits on a list that survives a restart, and finishes when the other
//! computer shows up. Real engines, real multicast DNS, real sockets.

use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use nearby_core::{
    BlockReason, Clock, Engine, EngineConfig, Event, EventSink, PairTarget, Peer, PeerId, SecretBackend, SendId,
    Store, SystemClock, WaitingState,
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
        Node::start_clocked(dir, name, discovery, listen_port, Arc::new(SystemClock))
    }

    fn start_clocked(
        dir: TempDir,
        name: &str,
        discovery: bool,
        listen_port: u16,
        clock: Arc<dyn Clock>,
    ) -> Node {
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
                clock,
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


fn arrived(node: &Node, name: &str, contents: &[u8]) -> bool {
    eventually(Duration::from_secs(40), || {
        fs::read(node.inbox.join(name)).is_ok_and(|read| read == contents)
    })
}

fn silent_address() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        let mut held = Vec::new();
        for socket in listener.incoming().flatten() {
            held.push(socket);
        }
    });
    addr
}

fn stop_keeping_dir(node: Node) -> TempDir {
    let Node { engine, dir, .. } = node;
    engine.stop();
    dir
}

#[test]
fn send_waits_survives_restart_and_finishes() {
    let _turn = on_the_air();
    let a = Node::start("a", true);
    let b = Node::start("b", true);
    pair(&b, &a);
    let b_id = b.id();
    let b_dir = stop_keeping_dir(b);

    let source = a.source("later.txt", b"waited for you");
    let send_id = a.engine.send_paths(&b_id, vec![source.clone()]).unwrap();
    assert_eq!(a.engine.waiting().len(), 1);
    assert_eq!(a.engine.waiting()[0].id, send_id);
    assert_eq!(a.engine.waiting()[0].to, b_id);
    let before_restart = a.engine.waiting()[0].clone();
    assert_eq!(before_restart.names, vec!["later.txt"]);
    assert_eq!(before_restart.total_bytes, b"waited for you".len() as u64);
    assert_eq!(before_restart.expires.duration_since(before_restart.created).unwrap(), Duration::from_secs(7 * 86400));
    assert!(source.exists(), "the file must stay where it is");

    let a = a.restart(true);
    assert_eq!(a.engine.waiting().len(), 1, "the list did not survive");
    let restored = a.engine.waiting()[0].clone();
    assert_eq!(restored.names, before_restart.names);
    assert_eq!(restored.total_bytes, before_restart.total_bytes);
    assert_eq!(restored.created, before_restart.created);
    assert_eq!(restored.expires, before_restart.expires);
    let b = Node::start_in(b_dir, "b", true);
    assert!(arrived(&b, "later.txt", b"waited for you"));
    assert!(eventually(Duration::from_secs(10), || a
        .engine
        .waiting()
        .is_empty()));
    assert!(source.exists());
}

#[test]
fn stale_remembered_address_does_not_fail_a_send() {
    let _turn = on_the_air();
    let a = Node::start("a", true);
    let b = Node::start("b", true);
    // Each trusts the other; a remembers only an address that answers nothing.
    for (node, other, addr) in [(&a, &b, Some(silent_address())), (&b, &a, None)] {
        Store::open(&node.dir.path().join("data"))
            .unwrap()
            .add_peer(Peer {
                id: other.id(),
                name: "other".to_string(),
                addr,
            })
            .unwrap();
    }
    let source = a.source("stale.txt", b"found you anyway");
    let send_id = a.engine.send_paths(&b.id(), vec![source]).unwrap();
    assert_eq!(a.outcome(send_id), Ok(b.id()));
    assert!(arrived(&b, "stale.txt", b"found you anyway"));
    assert!(a.engine.waiting().is_empty());
}

#[test]
fn peer_moves_address_waiting_send_finishes() {
    let _turn = on_the_air();
    let a = Node::start("a", true);
    let b = Node::start("b", true);
    pair(&b, &a);
    assert!(eventually(Duration::from_secs(5), || a.reachable(&b.id())));
    let b_id = b.id();
    let old_port = b.addr().port();
    let b_dir = stop_keeping_dir(b);

    let source = a.source("moved.txt", b"new address");
    a.engine.send_paths(&b_id, vec![source]).unwrap();
    let b = Node::start_on(b_dir, "b", true, 0);
    assert_ne!(b.addr().port(), old_port);
    assert!(arrived(&b, "moved.txt", b"new address"));
    assert!(eventually(Duration::from_secs(10), || a
        .engine
        .waiting()
        .is_empty()));
}

#[test]
fn cancel_removes_a_waiting_item() {
    let _turn = on_the_air();
    let a = Node::start("a", true);
    let b = Node::start("b", true);
    pair(&b, &a);
    let b_id = b.id();
    let _b_dir = stop_keeping_dir(b);

    let source = a.source("never.txt", b"cancelled");
    let send_id = a.engine.send_paths(&b_id, vec![source.clone()]).unwrap();
    assert_eq!(a.engine.waiting().len(), 1);
    a.engine.cancel(send_id).unwrap();
    assert!(a.engine.waiting().is_empty());
    assert!(a.engine.cancel(send_id).is_err());
    assert!(source.exists());
}

#[test]
fn sends_to_two_peers_do_not_block_each_other() {
    let _turn = on_the_air();
    let a = Node::start("a", true);
    let b = Node::start("b", true);
    let c = Node::start("c", true);
    pair(&b, &a);
    pair(&c, &a);
    let (b_id, c_id) = (b.id(), c.id());
    let c_dir = stop_keeping_dir(c);

    let for_c = a.source("for-c.txt", b"c is away");
    let for_b = a.source("for-b.txt", b"b is here");
    let c_send = a.engine.send_paths(&c_id, vec![for_c]).unwrap();
    let b_send = a.engine.send_paths(&b_id, vec![for_b]).unwrap();
    assert_eq!(a.outcome(b_send), Ok(b_id));
    assert!(arrived(&b, "for-b.txt", b"b is here"));
    let still: Vec<_> = a.engine.waiting().into_iter().map(|item| item.id).collect();
    assert_eq!(still, vec![c_send]);

    let c = Node::start_in(c_dir, "c", true);
    assert!(arrived(&c, "for-c.txt", b"c is away"));
}

#[test]
fn cancelling_a_running_send_does_not_block_that_computer() {
    let _turn = on_the_air();
    let a = Node::start("a", true);
    let b = Node::start("b", true);
    pair(&b, &a);
    let big = a.source("big.bin", &vec![7u8; 300 * 1024 * 1024]);
    let first = a.engine.send_paths(&b.id(), vec![big]).unwrap();
    // Wait until it is really under way.
    assert!(eventually(WAIT, || a
        .engine
        .waiting()
        .iter()
        .any(|item| item.id == first && item.state == nearby_core::WaitingState::Sending)));
    a.engine.cancel(first).unwrap();
    let small = a.source("small.txt", b"still goes");
    let second = a.engine.send_paths(&b.id(), vec![small]).unwrap();
    assert_eq!(a.outcome(second), Ok(b.id()));
    assert!(arrived(&b, "small.txt", b"still goes"));
}

struct MovableClock(std::sync::Mutex<SystemTime>);

impl Clock for MovableClock {
    fn now(&self) -> SystemTime {
        *self.0.lock().unwrap()
    }
}

fn folder_size(path: &std::path::Path) -> u64 {
    let Ok(read) = fs::read_dir(path) else {
        return 0;
    };
    read.flatten()
        .map(|item| match item.metadata() {
            Ok(meta) if meta.is_dir() => folder_size(&item.path()),
            Ok(meta) => meta.len(),
            Err(_) => 0,
        })
        .sum()
}

/// Waits for the Blocked event of `send_id` and returns its reason.
fn blocked_reason(node: &Node, send_id: SendId) -> BlockReason {
    loop {
        match node.events.recv_timeout(WAIT).expect("no event") {
            Event::Blocked { send_id: id, reason } if id == send_id => return reason,
            Event::Sent { send_id: id, .. } if id == send_id => panic!("it was sent"),
            _ => {}
        }
    }
}

/// `a` is paired with `b`; `b` is switched off and its folder kept.
fn paired_with_absent(a_name: &str) -> (Node, PeerId, TempDir) {
    let a = Node::start(a_name, true);
    let b = Node::start("b", true);
    pair(&b, &a);
    let b_id = b.id();
    (a, b_id, stop_keeping_dir(b))
}

#[test]
fn changed_file_is_not_sent_silently() {
    let _turn = on_the_air();
    let (a, b_id, b_dir) = paired_with_absent("a");
    let source = a.source("report.txt", b"first version");
    let send_id = a.engine.send_paths(&b_id, vec![source.clone()]).unwrap();
    fs::write(&source, b"second, longer version").unwrap();
    let b = Node::start_in(b_dir, "b", true);
    assert_eq!(blocked_reason(&a, send_id), BlockReason::Changed);
    thread::sleep(Duration::from_secs(2));
    assert!(!b.inbox.join("report.txt").exists(), "the old file was sent");
    assert_eq!(
        a.engine.waiting()[0].state,
        WaitingState::Blocked(BlockReason::Changed)
    );
    let again = a.engine.resend_latest(send_id).unwrap();
    assert_ne!(again, send_id);
    assert_eq!(a.outcome(again), Ok(b.id()));
    assert!(arrived(&b, "report.txt", b"second, longer version"));
    assert!(a.engine.waiting().is_empty());
}

#[test]
fn missing_file_is_reported() {
    let _turn = on_the_air();
    let (a, b_id, b_dir) = paired_with_absent("a");
    let source = a.source("gone.txt", b"here today");
    let send_id = a.engine.send_paths(&b_id, vec![source.clone()]).unwrap();
    fs::remove_file(&source).unwrap();
    let b = Node::start_in(b_dir, "b", true);
    assert_eq!(blocked_reason(&a, send_id), BlockReason::Missing);
    thread::sleep(Duration::from_secs(1));
    assert!(!b.inbox.join("gone.txt").exists());
}

#[test]
fn waiting_files_are_not_copied() {
    let _turn = on_the_air();
    let (a, b_id, _b_dir) = paired_with_absent("a");
    let big = a.source("large.bin", &vec![1u8; 40 * 1024 * 1024]);
    let data = a.dir.path().join("data");
    let before = folder_size(&data);
    a.engine.send_paths(&b_id, vec![big]).unwrap();
    thread::sleep(Duration::from_secs(3));
    let after = folder_size(&data);
    assert!(
        after < before + 1024 * 1024,
        "the data folder grew from {before} to {after}"
    );
}

#[test]
fn expiry_clears_only_the_apps_own_items() {
    let _turn = on_the_air();
    let clock = Arc::new(MovableClock(std::sync::Mutex::new(SystemTime::now())));
    let b = Node::start("b", true);
    let a = Node::start_clocked(TempDir::new().unwrap(), "a", true, 0, clock.clone());
    pair(&b, &a);
    let b_id = b.id();
    let _b_dir = stop_keeping_dir(b);

    let source = a.source("old.txt", b"kept by the sender");
    let send_id = a.engine.send_paths(&b_id, vec![source.clone()]).unwrap();
    let done = a.inbox.join("finished.txt");
    fs::write(&done, b"already received").unwrap();
    let partial = a.inbox.join(".nearby-partial").join("abandoned");
    fs::create_dir_all(&partial).unwrap();
    fs::write(partial.join("piece"), b"part of a client file").unwrap();

    *clock.0.lock().unwrap() += Duration::from_secs(8 * 24 * 60 * 60);
    loop {
        match a.events.recv_timeout(WAIT).expect("no Expired event") {
            Event::Expired { send_id: id } if id == send_id => break,
            _ => {}
        }
    }
    assert!(a.engine.waiting().is_empty());
    assert_eq!(fs::read(&source).unwrap(), b"kept by the sender");
    assert_eq!(fs::read(&done).unwrap(), b"already received");
    assert!(eventually(Duration::from_secs(5), || !partial.exists()));
}

#[test]
fn quitting_during_an_attempt_keeps_the_item() {
    let _turn = on_the_air();
    let (mut a, b_id, _b_dir) = paired_with_absent("a");
    let source = a.source("keep.txt", b"keep me");
    for round in 1..=30 {
        a.engine.send_paths(&b_id, vec![source.clone()]).unwrap();
        a = a.restart(true);
        assert_eq!(a.engine.waiting().len(), round, "an item was lost in round {round}");
    }
}

#[cfg(unix)]
#[test]
fn sweep_does_not_follow_a_link_in_place_of_the_partial_folder() {
    let _turn = on_the_air();
    let a = Node::start("a", false);
    let outside = a.dir.path().join("originals");
    let victim = outside.join("client-file");
    fs::create_dir_all(&victim).unwrap();
    fs::write(victim.join("data"), b"must survive").unwrap();
    std::os::unix::fs::symlink(&outside, a.inbox.join(".nearby-partial")).unwrap();
    nearby_core::transfer::receive::sweep_old_partials(
        &a.inbox,
        SystemTime::now() + Duration::from_secs(30 * 24 * 60 * 60),
        Duration::from_secs(7 * 24 * 60 * 60),
    );
    assert_eq!(fs::read(victim.join("data")).unwrap(), b"must survive");
}

fn any_file_holds(dir: &std::path::Path, needle: &[u8]) -> bool {
    fs::read_dir(dir).unwrap().flatten().any(|item| {
        let path = item.path();
        if path.is_dir() {
            any_file_holds(&path, needle)
        } else {
            fs::read(&path).is_ok_and(|bytes| bytes.windows(needle.len()).any(|w| w == needle))
        }
    })
}

fn text_arrives(node: &Node, want: &str) -> bool {
    let end = Instant::now() + Duration::from_secs(40);
    while Instant::now() < end {
        if let Ok(Event::TextReceived { text, .. }) = node.events.recv_timeout(Duration::from_millis(200)) {
            return text == want;
        }
    }
    false
}

#[test]
fn waiting_text_is_encrypted_on_disk() {
    let _turn = on_the_air();
    let a = Node::start("a", true);
    let b = Node::start("b", true);
    pair(&b, &a);
    let b_id = b.id();
    let b_dir = stop_keeping_dir(b);

    let marker = "WAITING-TEXT-MARKER-dummy-48213";
    a.engine.send_text(&b_id, marker.to_string()).unwrap();
    assert_eq!(a.engine.waiting().len(), 1);
    assert!(!any_file_holds(a.dir.path(), marker.as_bytes()), "waiting text is readable on disk");
    assert_eq!(a.engine.waiting()[0].names, vec!["Text"]);
    assert_eq!(a.engine.waiting()[0].total_bytes, marker.len() as u64);

    let b = Node::start_in(b_dir, "b", true);
    assert!(text_arrives(&b, marker));
    assert!(eventually(Duration::from_secs(10), || a.engine.waiting().is_empty()));
}

#[test]
fn text_waits_survives_restart_and_arrives() {
    let _turn = on_the_air();
    let a = Node::start("a", true);
    let b = Node::start("b", true);
    pair(&b, &a);
    let b_id = b.id();
    let b_dir = stop_keeping_dir(b);

    let marker = "RESTART-TEXT-dummy-77120";
    a.engine.send_text(&b_id, marker.to_string()).unwrap();
    let a = a.restart(true);
    assert_eq!(a.engine.waiting().len(), 1, "the waiting text did not survive");
    let b = Node::start_in(b_dir, "b", true);
    assert!(text_arrives(&b, marker));
    assert!(eventually(Duration::from_secs(10), || a.engine.waiting().is_empty()));
}

#[test]
fn waiting_display_metadata_survives_restart_without_discovery() {
    let a = Node::start("metadata-sender", false);
    let b = Node::start("metadata-receiver", false);
    pair(&b, &a);
    let peer = b.id();
    let _receiver_dir = stop_keeping_dir(b);
    let source = a.source("review.pdf", b"synthetic fixture");
    let file_id = a.engine.send_paths(&peer, vec![source]).unwrap();
    let text_id = a.engine.send_text(&peer, "private synthetic message".into()).unwrap();
    let before = a.engine.waiting();
    let a = a.restart(false);
    let after = a.engine.waiting();
    let file = after.iter().find(|row| row.id == file_id).unwrap();
    assert_eq!(file.names, vec!["review.pdf"]);
    assert_eq!(file.total_bytes, b"synthetic fixture".len() as u64);
    assert_eq!(file.created, before.iter().find(|row| row.id == file_id).unwrap().created);
    assert_eq!(file.expires.duration_since(file.created).unwrap(), Duration::from_secs(7 * 86400));
    let text = after.iter().find(|row| row.id == text_id).unwrap();
    assert_eq!(text.names, vec!["Text"]);
    assert_eq!(text.total_bytes, "private synthetic message".len() as u64);
    assert!(!format!("{after:?}").contains("private synthetic message"));
    a.engine.stop();
}
