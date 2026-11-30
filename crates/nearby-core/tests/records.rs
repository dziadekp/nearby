//! Task 9, chunk A: the activity log and the settings. Real engines on real sockets, discovery off.

use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use nearby_core::{
    ActivityResult, Clock, Direction, DiskEncryption, Engine, EngineConfig, Event, EventSink, Peer, PeerId,
    SecretBackend, SendId, Settings, Store, SystemClock,
};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

// Power assertions are shared by this test process, even though engines use separate stores.
static PROCESS_ASSERTIONS: Mutex<()> = Mutex::new(());

struct ChannelSink(mpsc::Sender<Event>);

impl EventSink for ChannelSink {
    fn on_event(&self, event: Event) {
        let _ = self.0.send(event);
    }
}

struct MovableClock(Mutex<SystemTime>);

impl Clock for MovableClock {
    fn now(&self) -> SystemTime {
        *self.0.lock().unwrap()
    }
}

struct Node {
    engine: Engine,
    inbox: PathBuf,
    events: mpsc::Receiver<Event>,
    dir: TempDir,
}

impl Node {
    fn start(name: &str) -> Node {
        Node::start_with(name, Some(Arc::new(SystemClock)), true)
    }

    fn start_with(name: &str, clock: Option<Arc<dyn Clock>>, seed_folder: bool) -> Node {
        let dir = TempDir::new().unwrap();
        let inbox = dir.path().join("inbox");
        fs::create_dir_all(&inbox).unwrap();
        let (tx, events) = mpsc::channel();
        let engine = Engine::start(
            EngineConfig {
                data_dir: dir.path().join("data"),
                device_name: name.to_string(),
                secrets: SecretBackend::FileForTests(dir.path().join("secrets")),
                listen_port: 0,
                discovery: false,
                receive_folder: seed_folder.then(|| inbox.clone()),
                clock: clock.unwrap_or_else(|| Arc::new(SystemClock)),
                same_machine_for_tests: false,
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

    fn pin(&self, other: PeerId, name: &str, addr: Option<SocketAddr>) {
        Store::open(&self.dir.path().join("data"))
            .unwrap()
            .add_peer(Peer {
                id: other,
                name: name.to_string(),
                addr,
            })
            .unwrap();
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

fn paired_with(a: Node, b: Node) -> (Node, Node) {
    a.pin(b.engine.device_id(), "b-computer", Some(b.engine.listen_addr()));
    b.pin(a.engine.device_id(), "a-computer", None);
    (a, b)
}

fn paired() -> (Node, Node) {
    paired_with(Node::start("a"), Node::start("b"))
}

fn eventually(mut check: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + WAIT;
    while Instant::now() < end {
        if check() {
            return true;
        }
        thread::sleep(Duration::from_millis(50));
    }
    false
}

#[test]
fn log_records_failures_without_text() {
    let _serial = PROCESS_ASSERTIONS.lock().unwrap_or_else(|p| p.into_inner());
    let (a, b) = paired();
    let marker = b"SECRET-CONTENTS-MARKER-12345";
    let good = a.source("good.txt", marker);
    let id = a.engine.send_paths(&b.engine.device_id(), vec![good]).unwrap();
    assert!(a.outcome(id).is_ok());

    // A send that fails: only a link was chosen, and links are left out.
    #[cfg(unix)]
    {
        let link = a.dir.path().join("outgoing").join("link.txt");
        std::os::unix::fs::symlink(a.dir.path().join("outgoing").join("good.txt"), &link).unwrap();
        let id = a.engine.send_paths(&b.engine.device_id(), vec![link]).unwrap();
        assert!(a.outcome(id).is_err());
    }

    let sent = a.engine.activity(10);
    #[cfg(unix)]
    {
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].result, ActivityResult::Failed);
        assert!(!sent[0].detail.is_empty());
    }
    let ok = sent.last().unwrap();
    assert_eq!(ok.direction, Direction::Sent);
    assert_eq!(ok.result, ActivityResult::Succeeded);
    assert_eq!(ok.items, vec!["good.txt".to_string()]);
    assert_eq!(ok.total_bytes, marker.len() as u64);
    assert_eq!(ok.peer_name, "b-computer");

    assert!(eventually(|| !b.engine.activity(10).is_empty()));
    let got = &b.engine.activity(10)[0];
    assert_eq!(got.direction, Direction::Received);
    assert_eq!(got.result, ActivityResult::Succeeded);
    assert_eq!(got.peer_name, "a-computer");

    for node in [&a, &b] {
        let raw = fs::read(node.dir.path().join("data").join("activity.jsonl")).unwrap();
        assert!(!raw.windows(marker.len()).any(|w| w == marker));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(node.dir.path().join("data").join("activity.jsonl"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o077, 0);
        }
    }
}

#[test]
fn receive_folder_setting_changes_where_files_land() {
    let _serial = PROCESS_ASSERTIONS.lock().unwrap_or_else(|p| p.into_inner());
    let (a, b) = paired();
    let elsewhere = b.dir.path().join("elsewhere");
    let mut settings = b.engine.settings();
    assert_eq!(settings.receive_folder, b.inbox);
    settings.receive_folder = elsewhere.clone();
    b.engine.set_settings(settings).unwrap();
    assert_eq!(b.engine.settings().receive_folder, elsewhere);

    let file = a.source("moved.txt", b"here now");
    let id = a.engine.send_paths(&b.engine.device_id(), vec![file]).unwrap();
    assert!(a.outcome(id).is_ok());
    assert_eq!(fs::read(elsewhere.join("moved.txt")).unwrap(), b"here now");
    assert!(!b.inbox.join("moved.txt").exists());
}

#[test]
fn default_receive_folder_is_downloads_nearby() {
    let _serial = PROCESS_ASSERTIONS.lock().unwrap_or_else(|p| p.into_inner());
    let node = Node::start_with("solo", None, false);
    let folder = node.engine.settings().receive_folder;
    assert!(folder.ends_with("Downloads/Nearby") || folder.ends_with("Downloads\\Nearby"));
    assert_eq!(node.engine.settings().log_retention_days, 365);
}

#[test]
fn missing_receive_folder_is_recreated_or_reported() {
    let _serial = PROCESS_ASSERTIONS.lock().unwrap_or_else(|p| p.into_inner());
    let (a, b) = paired();
    fs::remove_dir_all(&b.inbox).unwrap();
    let file = a.source("again.txt", b"after the folder vanished");
    let id = a.engine.send_paths(&b.engine.device_id(), vec![file]).unwrap();
    match a.outcome(id) {
        Ok(_) => assert_eq!(
            fs::read(b.inbox.join("again.txt")).unwrap(),
            b"after the folder vanished"
        ),
        Err(reason) => assert!(!reason.is_empty()),
    }
    // Either way the receiver logged what happened.
    assert!(eventually(|| !b.engine.activity(10).is_empty()));
}

#[test]
fn retention_setting_prunes_old_entries() {
    let _serial = PROCESS_ASSERTIONS.lock().unwrap_or_else(|p| p.into_inner());
    let start = SystemTime::now();
    let clock = Arc::new(MovableClock(Mutex::new(start)));
    let a = Node::start_with("a", Some(clock.clone()), true);
    let b = Node::start("b");
    let (a, b) = paired_with(a, b);

    let old = a.source("old.txt", b"old");
    let id = a.engine.send_paths(&b.engine.device_id(), vec![old]).unwrap();
    assert!(a.outcome(id).is_ok());
    assert_eq!(a.engine.activity(10).len(), 1);

    *clock.0.lock().unwrap() = start + Duration::from_secs(40 * 24 * 60 * 60);
    let fresh = a.source("fresh.txt", b"fresh");
    let id = a.engine.send_paths(&b.engine.device_id(), vec![fresh]).unwrap();
    assert!(a.outcome(id).is_ok());
    assert_eq!(a.engine.activity(10).len(), 2);

    a.engine
        .set_settings(Settings {
            log_retention_days: 30,
            ..a.engine.settings()
        })
        .unwrap();
    let left = a.engine.activity(10);
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].items, vec!["fresh.txt".to_string()]);
}

#[test]
fn disk_encryption_reads_this_computer() {
    let _serial = PROCESS_ASSERTIONS.lock().unwrap_or_else(|p| p.into_inner());
    let node = Node::start_with("solo", None, false);
    let state = node.engine.disk_encryption();
    #[cfg(target_os = "macos")]
    assert!(matches!(state, DiskEncryption::On | DiskEncryption::Off), "{state:?}");
    let _ = state;
}

#[cfg(target_os = "macos")]
#[test]
fn sleep_is_held_only_while_data_moves() {
    let _serial = PROCESS_ASSERTIONS.lock().unwrap_or_else(|p| p.into_inner());
    fn held() -> bool {
        let out = std::process::Command::new("pmset").args(["-g", "assertions"]).output().unwrap();
        String::from_utf8_lossy(&out.stdout).lines().any(|line| {
            let mut words = line.split_whitespace();
            words.next() == Some("pid")
                && words.next().and_then(|word| word.split('(').next())
                    .and_then(|pid| pid.parse::<u32>().ok()) == Some(std::process::id())
                && line.contains("Nearby is moving files")
        })
    }
    let (a, b) = paired();
    assert!(!held());
    let big = a.source("big.bin", &vec![7u8; 400 * 1024 * 1024]);
    let id = a.engine.send_paths(&b.engine.device_id(), vec![big]).unwrap();
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watcher = {
        let seen = seen.clone();
        thread::spawn(move || {
            let end = Instant::now() + WAIT;
            while Instant::now() < end && !seen.load(std::sync::atomic::Ordering::SeqCst) {
                if held() {
                    seen.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                thread::sleep(Duration::from_millis(20));
            }
        })
    };
    assert!(a.outcome(id).is_ok());
    watcher.join().unwrap();
    assert!(seen.load(std::sync::atomic::Ordering::SeqCst), "no hold seen during transfer");
    assert!(eventually(|| !held()), "hold not released");
}

#[test]
fn log_never_holds_text() {
    let _serial = PROCESS_ASSERTIONS.lock().unwrap_or_else(|p| p.into_inner());
    let (a, b) = paired();
    let marker = "LOG-TEXT-MARKER-dummy-90417";
    let id = a.engine.send_text(&b.engine.device_id(), marker.to_string()).unwrap();
    assert!(a.outcome(id).is_ok());
    assert!(eventually(|| !a.engine.activity(10).is_empty()));
    assert_eq!(a.engine.activity(10)[0].total_bytes, marker.len() as u64);
    for node in [&a, &b] {
        let raw = fs::read(node.dir.path().join("data").join("activity.jsonl")).unwrap_or_default();
        assert!(!raw.windows(marker.len()).any(|w| w == marker.as_bytes()));
    }
}
