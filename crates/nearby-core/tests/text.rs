//! Task 7: chosen text travels as its own message, arrives as an event and is never saved.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use nearby_core::wire::MAX_TEXT_BYTES;
use nearby_core::{
    Engine, EngineConfig, Event, EventSink, Peer, PeerId, SecretBackend, SendId, Store, SystemClock,
};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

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
    fn start(name: &str) -> Node {
        let dir = TempDir::new().unwrap();
        let inbox = dir.path().join("inbox");
        fs::create_dir(&inbox).unwrap();
        let (tx, events) = mpsc::channel();
        let engine = Engine::start(
            EngineConfig {
                data_dir: dir.path().join("data"),
                device_name: name.to_string(),
                secrets: SecretBackend::FileForTests(dir.path().join("secrets")),
                listen_port: 0,
                discovery: false,
                receive_folder: Some(inbox.clone()),
                clock: Arc::new(SystemClock),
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

    fn pin(&self, other: PeerId, addr: Option<std::net::SocketAddr>) {
        Store::open(&self.dir.path().join("data"))
            .unwrap()
            .add_peer(Peer {
                id: other,
                name: "other".to_string(),
                addr,
            })
            .unwrap();
    }

    fn outcome(&self, send_id: SendId) -> Result<PeerId, String> {
        loop {
            match self.events.recv_timeout(WAIT).expect("no event") {
                Event::Sent { send_id: id, peer } if id == send_id => return Ok(peer),
                Event::Failed { send_id: id, reason } if id == send_id => return Err(reason),
                _ => {}
            }
        }
    }
}

fn paired() -> (Node, Node) {
    let (a, b) = (Node::start("a"), Node::start("b"));
    a.pin(b.engine.device_id(), Some(b.engine.listen_addr()));
    b.pin(a.engine.device_id(), None);
    (a, b)
}

fn any_file_holds(dir: &Path, needle: &[u8]) -> bool {
    fs::read_dir(dir).unwrap().flatten().any(|item| {
        let path = item.path();
        if path.is_dir() {
            any_file_holds(&path, needle)
        } else {
            fs::read(&path).is_ok_and(|bytes| bytes.windows(needle.len()).any(|w| w == needle))
        }
    })
}

#[test]
fn text_arrives_as_an_event_and_is_not_saved_as_a_file() {
    let (a, b) = paired();
    // Longer than one message, so the parts are put back together.
    let text = format!("plain words, dummy only: {}", "x".repeat(100_000));
    let send_id = a.engine.send_text(&b.engine.device_id(), text.clone()).unwrap();
    assert_eq!(a.outcome(send_id), Ok(b.engine.device_id()));
    let got = loop {
        match b.events.recv_timeout(WAIT).expect("no text arrived") {
            Event::TextReceived { from, text } => break (from, text),
            _ => {}
        }
    };
    assert_eq!(got.0, a.engine.device_id());
    assert_eq!(got.1, text);
    assert_eq!(fs::read_dir(&b.inbox).unwrap().count(), 0, "text became a file");
    assert!(!any_file_holds(b.dir.path(), b"plain words, dummy only"), "text was written to disk");
    assert!(!any_file_holds(a.dir.path(), b"plain words, dummy only"), "text was written to disk");
}

#[test]
fn oversized_text_is_refused_with_a_plain_message() {
    let (a, b) = paired();
    let error = a
        .engine
        .send_text(&b.engine.device_id(), "y".repeat(MAX_TEXT_BYTES + 1))
        .unwrap_err();
    assert!(format!("{error:#}").contains("too long"), "{error:#}");
    // The limit itself is fine.
    let send_id = a
        .engine
        .send_text(&b.engine.device_id(), "z".repeat(MAX_TEXT_BYTES))
        .unwrap();
    assert!(a.outcome(send_id).is_ok());
}
