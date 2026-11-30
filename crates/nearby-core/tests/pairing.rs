//! Task 2: pairing with a typed code, with real engines on real sockets and real SPAKE2 and Noise.
//!
//! The raw clients below speak the pairing protocol by hand, so a test can stop at any step. Their
//! byte layout and labels are written out here on purpose: changing them on the engine's side
//! breaks these tests, as it would break an older computer.

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use nearby_core::pairing::{CODE_LIFETIME, EXCHANGE_TIMEOUT, EXPIRY_CHECK_EVERY, PREFACE};
use nearby_core::wire::Frame;
use nearby_core::{
    Clock, Engine, EngineConfig, Event, EventSink, Identity, PairTarget, Peer, PeerId, PeerStatus,
    SecretBackend, SendId, Store, SystemClock,
};
use snow::{Builder, TransportState};
use spake2::{Ed25519Group, Identity as SpakeIdentity, Password, Spake2};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);
/// Long enough for a closing socket to be noticed, and far below [`EXCHANGE_TIMEOUT`].
const PROMPTLY: Duration = Duration::from_secs(5);
const NOISE_PAIRING_PATTERN: &str = "Noise_XXpsk3_25519_ChaChaPoly_BLAKE2s";
const SPAKE_ID_A: &[u8] = b"nearby-pair-v1-A";
const SPAKE_ID_B: &[u8] = b"nearby-pair-v1-B";
const PSK_CONTEXT: &str = "nearby-pair-v1 noise psk";

struct ChannelSink(mpsc::Sender<Event>);

impl EventSink for ChannelSink {
    fn on_event(&self, event: Event) {
        let _ = self.0.send(event);
    }
}

struct MovableClock(Mutex<SystemTime>);

impl MovableClock {
    fn new() -> Arc<MovableClock> {
        Arc::new(MovableClock(Mutex::new(SystemTime::now())))
    }

    fn advance(&self, by: Duration) {
        *self.0.lock().unwrap() += by;
    }

    fn set_back(&self, by: Duration) {
        *self.0.lock().unwrap() -= by;
    }
}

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
        Node::start_with(TempDir::new().unwrap(), name, Arc::new(SystemClock))
    }

    fn start_with(dir: TempDir, name: &str, clock: Arc<dyn Clock>) -> Node {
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
                receive_folder: Some(inbox.clone()),
                clock,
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

    /// Stops and starts again with the same key and peers, under another device name.
    fn restart_as(self, name: &str) -> Node {
        let Node { engine, dir, .. } = self;
        engine.stop();
        Node::start_with(dir, name, Arc::new(SystemClock))
    }

    fn id(&self) -> PeerId {
        self.engine.device_id()
    }

    fn target(&self) -> PairTarget {
        PairTarget::Address(self.addr())
    }

    fn addr(&self) -> SocketAddr {
        self.engine.listen_addr()
    }

    fn peers(&self) -> Vec<PeerStatus> {
        self.engine.peers()
    }

    fn store(&self) -> Store {
        Store::open(&self.dir.path().join("data")).unwrap()
    }

    fn write_source(&self, name: &str, contents: &[u8]) -> PathBuf {
        let folder = self.dir.path().join("outgoing");
        fs::create_dir_all(&folder).unwrap();
        let path = folder.join(name);
        fs::write(&path, contents).unwrap();
        path
    }

    /// Waits for the final event of `send_id`.
    fn outcome(&self, send_id: SendId) -> Result<PeerId, String> {
        loop {
            match self
                .events
                .recv_timeout(WAIT)
                .expect("no event from the engine")
            {
                Event::Sent { send_id: id, peer } if id == send_id => return Ok(peer),
                Event::Failed {
                    send_id: id,
                    reason,
                } if id == send_id => return Err(reason),
                _ => {}
            }
        }
    }

    fn wait_for_pairing_finished(&self) -> PeerId {
        loop {
            let event = self
                .events
                .recv_timeout(WAIT)
                .expect("no PairingFinished event");
            if let Event::PairingFinished { peer } = event {
                return peer;
            }
        }
    }

    /// The events so far, without waiting.
    fn drain_events(&self) -> Vec<Event> {
        self.events.try_iter().collect()
    }

    /// Waits for the showing side to hear that its code ended, and returns the reason.
    fn wait_for_pairing_ended(&self) -> String {
        loop {
            let event = self
                .events
                .recv_timeout(WAIT)
                .expect("no PairingEnded event");
            if let Event::PairingEnded { reason } = event {
                return reason;
            }
        }
    }

    /// No `PairingEnded` has arrived by now, or arrives within a few expiry checks.
    fn assert_no_pairing_ended(&self) {
        thread::sleep(EXPIRY_CHECK_EVERY * 3);
        for event in self.drain_events() {
            assert!(
                !matches!(event, Event::PairingEnded { .. }),
                "unexpected {event:?}"
            );
        }
    }

    fn assert_nothing_finished(&self) {
        for event in self.drain_events() {
            assert!(
                !matches!(event, Event::PairingFinished { .. }),
                "unexpected {event:?}"
            );
        }
    }

    /// Waits until the attempt holding the code has ended, then makes a new code.
    fn new_code_once_free(&self) -> String {
        let deadline = Instant::now() + PROMPTLY;
        loop {
            match self.engine.begin_pairing() {
                Ok(code) => return code,
                Err(error) if Instant::now() > deadline => {
                    panic!("the attempt never ended: {error:#}")
                }
                Err(_) => thread::sleep(Duration::from_millis(10)),
            }
        }
    }
}

/// `a` shows a code and `b` types it.
fn pair(a: &Node, b: &Node) -> PeerId {
    let code = a.new_code_once_free();
    b.engine.complete_pairing(a.target(), &code).unwrap()
}

/// A valid code that is not `code`.
fn other_code(code: &str) -> String {
    let number: u32 = code.parse().unwrap();
    format!("{:06}", (number + 1) % 1_000_000)
}

fn names_and_ids(node: &Node) -> Vec<(PeerId, String)> {
    let mut list: Vec<_> = node
        .peers()
        .into_iter()
        .map(|peer| (peer.id, peer.name))
        .collect();
    list.sort_by_key(|(id, _)| id.0);
    list
}

// ---- A hand-written side of the pairing protocol ----

fn raw_socket(addr: SocketAddr) -> TcpStream {
    let socket = TcpStream::connect(addr).unwrap();
    socket.set_read_timeout(Some(PROMPTLY)).unwrap();
    socket
}

/// The other side has closed the line, and it never sent one byte.
fn assert_closed_without_a_byte(socket: &mut TcpStream) {
    let mut byte = [0u8; 1];
    match socket.read(&mut byte) {
        Ok(0) => {}
        Ok(_) => panic!("the engine answered"),
        Err(error) => assert!(
            matches!(
                error.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ),
            "the engine kept the line open: {error}"
        ),
    }
}

/// The other side has closed the line, whatever it sent first.
fn assert_closes(socket: &mut TcpStream) {
    let mut sink = Vec::new();
    match socket.read_to_end(&mut sink) {
        Ok(_) => {}
        Err(error) => assert!(
            matches!(
                error.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ),
            "the engine kept the line open: {error}"
        ),
    }
}

fn write_framed(socket: &mut TcpStream, message: &[u8]) {
    socket
        .write_all(&(message.len() as u32).to_be_bytes())
        .unwrap();
    socket.write_all(message).unwrap();
}

fn read_framed(socket: &mut TcpStream) -> Vec<u8> {
    let mut len = [0u8; 4];
    socket.read_exact(&mut len).unwrap();
    let mut message = vec![0u8; u32::from_be_bytes(len) as usize];
    socket.read_exact(&mut message).unwrap();
    message
}

fn spake_ids() -> (SpakeIdentity, SpakeIdentity) {
    (
        SpakeIdentity::new(SPAKE_ID_A),
        SpakeIdentity::new(SPAKE_ID_B),
    )
}

fn pairing_keys(key: &[u8], message_a: &[u8], message_b: &[u8]) -> ([u8; 32], Vec<u8>) {
    let prologue = [&PREFACE, SPAKE_ID_A, SPAKE_ID_B, message_a, message_b].concat();
    let psk = *blake3::Hasher::new_derive_key(PSK_CONTEXT)
        .update(key)
        .update(&prologue)
        .finalize()
        .as_bytes();
    (psk, prologue)
}

fn noise_builder<'a>(private: &'a [u8], psk: &'a [u8; 32], prologue: &'a [u8]) -> Builder<'a> {
    Builder::new(NOISE_PAIRING_PATTERN.parse().unwrap())
        .local_private_key(private)
        .unwrap()
        .psk(3, psk)
        .unwrap()
        .prologue(prologue)
        .unwrap()
}

fn fresh_private_key() -> (Vec<u8>, PeerId) {
    let pair = Builder::new(NOISE_PAIRING_PATTERN.parse().unwrap())
        .generate_keypair()
        .unwrap();
    let id = PeerId(pair.public.as_slice().try_into().unwrap());
    (pair.private, id)
}

/// A joining computer written by hand: runs SPAKE2 and the Noise handshake with `code`.
fn raw_join(addr: SocketAddr, code: &str, private: &[u8]) -> (TcpStream, TransportState) {
    let mut socket = raw_socket(addr);
    socket.write_all(&PREFACE).unwrap();
    let (id_a, id_b) = spake_ids();
    let (spake, message_a) =
        Spake2::<Ed25519Group>::start_a(&Password::new(code.as_bytes()), &id_a, &id_b);
    write_framed(&mut socket, &message_a);
    let message_b = read_framed(&mut socket);
    let key = spake.finish(&message_b).unwrap();
    let (psk, prologue) = pairing_keys(&key, &message_a, &message_b);
    let mut noise = noise_builder(private, &psk, &prologue)
        .build_initiator()
        .unwrap();
    let mut buffer = vec![0u8; 65535];
    let len = noise.write_message(&[], &mut buffer).unwrap();
    write_framed(&mut socket, &buffer[..len]);
    let reply = read_framed(&mut socket);
    noise.read_message(&reply, &mut buffer).unwrap();
    let len = noise.write_message(&[], &mut buffer).unwrap();
    write_framed(&mut socket, &buffer[..len]);
    (socket, noise.into_transport_mode().unwrap())
}

/// A computer showing a code, written by hand: answers one connection up to a finished handshake.
fn raw_respond(mut socket: TcpStream, code: &str, private: &[u8]) -> (TcpStream, TransportState) {
    socket.set_read_timeout(Some(WAIT)).unwrap();
    let mut preface = [0u8; PREFACE.len()];
    socket.read_exact(&mut preface).unwrap();
    assert_eq!(preface, PREFACE);
    let message_a = read_framed(&mut socket);
    let (id_a, id_b) = spake_ids();
    let (spake, message_b) =
        Spake2::<Ed25519Group>::start_b(&Password::new(code.as_bytes()), &id_a, &id_b);
    write_framed(&mut socket, &message_b);
    let key = spake.finish(&message_a).unwrap();
    let (psk, prologue) = pairing_keys(&key, &message_a, &message_b);
    let mut noise = noise_builder(private, &psk, &prologue)
        .build_responder()
        .unwrap();
    let mut buffer = vec![0u8; 65535];
    let first = read_framed(&mut socket);
    noise.read_message(&first, &mut buffer).unwrap();
    let len = noise.write_message(&[], &mut buffer).unwrap();
    write_framed(&mut socket, &buffer[..len]);
    let last = read_framed(&mut socket);
    noise.read_message(&last, &mut buffer).unwrap();
    (socket, noise.into_transport_mode().unwrap())
}

fn send_frame(socket: &mut TcpStream, noise: &mut TransportState, frame: &Frame) {
    let plain = postcard::to_stdvec(frame).unwrap();
    let mut buffer = vec![0u8; 65535];
    let len = noise.write_message(&plain, &mut buffer).unwrap();
    write_framed(socket, &buffer[..len]);
}

fn receive_frame(socket: &mut TcpStream, noise: &mut TransportState) -> Frame {
    let message = read_framed(socket);
    let mut buffer = vec![0u8; 65535];
    let len = noise.read_message(&message, &mut buffer).unwrap();
    postcard::from_bytes(&buffer[..len]).unwrap()
}

// ---- The plan's five ----

#[test]
fn paired_by_code_then_send_is_accepted() {
    let (a, b) = (Node::start("computer-a"), Node::start("computer-b"));

    let code = a.engine.begin_pairing().unwrap();
    let returned = b.engine.complete_pairing(a.target(), &code).unwrap();

    assert_eq!(returned, a.id());
    assert_eq!(names_and_ids(&a), vec![(b.id(), "computer-b".to_string())]);
    assert_eq!(names_and_ids(&b), vec![(a.id(), "computer-a".to_string())]);
    for status in a.peers().into_iter().chain(b.peers()) {
        assert!(!status.reachable);
        assert_eq!(status.last_seen, None);
    }
    assert_eq!(a.wait_for_pairing_finished(), b.id());
    assert_eq!(b.wait_for_pairing_finished(), a.id());

    let source = b.write_source("paired.txt", b"sent after pairing");
    let send_id = b.engine.send_paths(&a.id(), vec![source.clone()]).unwrap();
    assert_eq!(b.outcome(send_id), Ok(a.id()));
    assert_eq!(
        fs::read(a.inbox.join("paired.txt")).unwrap(),
        b"sent after pairing"
    );
    assert!(source.exists(), "the sender keeps the original");
    assert!(b.inbox.read_dir().unwrap().next().is_none());
}

#[test]
fn wrong_code_pairs_nobody_and_kills_the_code() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    let right_code = a.engine.begin_pairing().unwrap();
    let wrong = other_code(&right_code);

    let error = b.engine.complete_pairing(a.target(), &wrong).unwrap_err();
    let text = format!("{error:#} {error:?}");
    assert!(!text.contains(&right_code) && !text.contains(&wrong));

    assert!(a.peers().is_empty() && b.peers().is_empty());
    assert!(
        !a.dir.path().join("data/peers.json").exists(),
        "a wrong code must write nothing"
    );
    assert!(!b.dir.path().join("data/peers.json").exists());

    // The right code is dead now, as soon as the wrong attempt has been refused.
    let error = b
        .engine
        .complete_pairing(a.target(), &right_code)
        .unwrap_err();
    assert!(!format!("{error:#} {error:?}").contains(&right_code));
    assert!(a.peers().is_empty() && b.peers().is_empty());
    a.assert_nothing_finished();
    assert_eq!(b.drain_events(), vec![]);

    // A new code works, which also shows both sides are free again.
    let code = a.new_code_once_free();
    assert_ne!(code, wrong);
    assert_eq!(
        b.engine.complete_pairing(a.target(), &code).unwrap(),
        a.id()
    );
    assert_eq!(a.peers().len(), 1);
}

#[test]
fn expired_code_is_refused() {
    let clock = MovableClock::new();
    let a = Node::start_with(TempDir::new().unwrap(), "a", clock.clone());
    let b = Node::start("b");

    let code = a.engine.begin_pairing().unwrap();
    clock.advance(CODE_LIFETIME);
    assert!(b.engine.complete_pairing(a.target(), &code).is_err());
    assert!(a.peers().is_empty() && b.peers().is_empty());

    // One second earlier it still works, so what refused above was the clock.
    let code = a.new_code_once_free();
    clock.advance(CODE_LIFETIME - Duration::from_secs(1));
    assert_eq!(
        b.engine.complete_pairing(a.target(), &code).unwrap(),
        a.id()
    );
    assert_eq!(a.peers().len(), 1);

    // A clock set backwards can't stretch a code's life.
    let code = a.new_code_once_free();
    clock.set_back(Duration::from_secs(60));
    assert!(b.engine.complete_pairing(a.target(), &code).is_err());
}

#[test]
fn not_in_pairing_mode_refuses_pairing_connections() {
    let (a, b) = (Node::start("a"), Node::start("b"));

    // Never in pairing mode. A real joiner and a raw one are both turned away, and the raw one
    // can see no reply of any kind reached it, not even the engine's half of the exchange.
    assert!(b.engine.complete_pairing(a.target(), "123456").is_err());
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    assert_closed_without_a_byte(&mut raw);

    // One byte is enough to be refused: the engine does not wait to read the rest.
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE[..1]).unwrap();
    assert_closed_without_a_byte(&mut raw);

    // In pairing mode, then cancelled.
    let code = a.engine.begin_pairing().unwrap();
    a.engine.cancel_pairing();
    assert!(b.engine.complete_pairing(a.target(), &code).is_err());
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    assert_closed_without_a_byte(&mut raw);

    assert!(a.peers().is_empty() && b.peers().is_empty());
}

#[test]
fn forgotten_peer_is_refused_again() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    pair(&a, &b);
    let first = b.write_source("first.txt", b"one");
    let send_id = b.engine.send_paths(&a.id(), vec![first]).unwrap();
    assert_eq!(b.outcome(send_id), Ok(a.id()));

    a.engine.forget(&b.id()).unwrap();
    assert!(a.peers().is_empty());
    assert!(a.store().peer(&b.id()).is_none());

    let second = b.write_source("second.txt", b"two");
    let send_id = b.engine.send_paths(&a.id(), vec![second]).unwrap();
    // To the sender a dropped line looks like a blip, so the send waits. Nothing arrives.
    std::thread::sleep(Duration::from_secs(2));
    assert!(b.engine.waiting().iter().any(|item| item.id == send_id));
    assert!(!a.inbox.join("second.txt").exists());

    // Forgetting on the sending side stops the send before it starts. Doing it twice is fine.
    b.engine.forget(&a.id()).unwrap();
    b.engine.forget(&a.id()).unwrap();
    let third = b.write_source("third.txt", b"three");
    assert!(b.engine.send_paths(&a.id(), vec![third]).is_err());

    // Pairing is the way back.
    pair(&a, &b);
    let again = b.write_source("again.txt", b"four");
    let send_id = b.engine.send_paths(&a.id(), vec![again]).unwrap();
    assert_eq!(b.outcome(send_id), Ok(a.id()));
}

// ---- The code ----

#[test]
fn code_has_six_digits_and_changes_each_time() {
    let a = Node::start("a");
    let mut codes = std::collections::HashSet::new();
    for _ in 0..50 {
        let code = a.engine.begin_pairing().unwrap();
        assert_eq!(code.len(), 6, "{code}");
        assert!(code.bytes().all(|byte| byte.is_ascii_digit()), "{code}");
        codes.insert(code);
    }
    assert!(codes.len() > 45, "codes repeat too often: {}", codes.len());
}

#[test]
fn a_new_code_replaces_the_old_one() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    let old = a.engine.begin_pairing().unwrap();
    let mut new = a.engine.begin_pairing().unwrap();
    while new == old {
        new = a.engine.begin_pairing().unwrap();
    }
    assert!(b.engine.complete_pairing(a.target(), &old).is_err());
    assert!(a.peers().is_empty());
}

#[test]
fn a_mistyped_code_stays_on_this_computer() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    let code = a.engine.begin_pairing().unwrap();

    for typo in ["", "12345", "1234567", "12a456", "１２３４５６"] {
        let error = b.engine.complete_pairing(a.target(), typo).unwrap_err();
        assert!(error.to_string().contains("6 digits"), "{error:#}");
    }

    // Spaces and a dash are how people read a code out, and are not typos.
    let spaced = format!(" {} {}-", &code[..3], &code[3..]);
    assert_eq!(
        b.engine.complete_pairing(a.target(), &spaced).unwrap(),
        a.id()
    );
}

// ---- One code, one attempt ----

#[test]
fn a_connection_that_dies_mid_way_uses_up_the_code() {
    let (a, b) = (Node::start("a"), Node::start("b"));

    // Dies after a broken first message. The line closing shows the engine got that far.
    let code = a.engine.begin_pairing().unwrap();
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    write_framed(&mut raw, &[0u8; 1]);
    assert_closes(&mut raw);
    assert!(b.engine.complete_pairing(a.target(), &code).is_err());

    // Dies after its half of SPAKE2, without ever trying to finish.
    let code = a.new_code_once_free();
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    let (id_a, id_b) = spake_ids();
    let (_spake, message) =
        Spake2::<Ed25519Group>::start_a(&Password::new(code.as_bytes()), &id_a, &id_b);
    write_framed(&mut raw, &message);
    read_framed(&mut raw);
    drop(raw);
    assert!(b.engine.complete_pairing(a.target(), &code).is_err());

    assert!(a.peers().is_empty() && b.peers().is_empty());
}

#[test]
fn a_second_connection_gets_no_guess_while_one_is_running() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    let code = a.engine.begin_pairing().unwrap();

    // This one holds the attempt open: the engine has answered it, so it owns the code.
    let mut holder = raw_socket(a.addr());
    holder.write_all(&PREFACE).unwrap();
    let (id_a, id_b) = spake_ids();
    let (_spake, message) =
        Spake2::<Ed25519Group>::start_a(&Password::new(b"000000"), &id_a, &id_b);
    write_framed(&mut holder, &message);
    read_framed(&mut holder);

    // The right code on another connection gets nowhere, and is told nothing.
    assert!(b.engine.complete_pairing(a.target(), &code).is_err());
    let mut second = raw_socket(a.addr());
    second.write_all(&PREFACE).unwrap();
    assert_closed_without_a_byte(&mut second);
    assert!(a.peers().is_empty() && b.peers().is_empty());

    // No new code either, until this attempt is over.
    assert!(a.engine.begin_pairing().is_err());
    drop(holder);
    let code = a.new_code_once_free();
    assert_eq!(
        b.engine.complete_pairing(a.target(), &code).unwrap(),
        a.id()
    );
}

#[test]
fn a_connection_slow_to_greet_gets_no_guess_once_the_code_is_gone() {
    // Each of these starts its greeting while the code is live and finishes it too late.
    let started_greeting = |a: &Node| {
        let mut slow = raw_socket(a.addr());
        slow.write_all(&PREFACE[..1]).unwrap();
        // Long enough for the engine to have looked at the mode and started reading.
        thread::sleep(Duration::from_millis(200));
        slow
    };
    let clock = MovableClock::new();
    let a = Node::start_with(TempDir::new().unwrap(), "a", clock.clone());

    // Another connection took the code.
    a.engine.begin_pairing().unwrap();
    let mut slow = started_greeting(&a);
    let mut holder = raw_socket(a.addr());
    holder.write_all(&PREFACE).unwrap();
    let (id_a, id_b) = spake_ids();
    let (_spake, message) =
        Spake2::<Ed25519Group>::start_a(&Password::new(b"000000"), &id_a, &id_b);
    write_framed(&mut holder, &message);
    read_framed(&mut holder);
    slow.write_all(&PREFACE[1..]).unwrap();
    assert_closed_without_a_byte(&mut slow);
    drop(holder);

    // The code was cancelled.
    a.new_code_once_free();
    let mut slow = started_greeting(&a);
    a.engine.cancel_pairing();
    slow.write_all(&PREFACE[1..]).unwrap();
    assert_closed_without_a_byte(&mut slow);

    // The code expired.
    a.engine.begin_pairing().unwrap();
    let mut slow = started_greeting(&a);
    clock.advance(CODE_LIFETIME);
    slow.write_all(&PREFACE[1..]).unwrap();
    assert_closed_without_a_byte(&mut slow);
}

#[test]
fn only_a_real_pairing_connection_uses_up_the_code() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    let code = a.engine.begin_pairing().unwrap();

    // Not the pairing greeting: a port scanner, say.
    let mut scanner = raw_socket(a.addr());
    scanner.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();
    assert_closes(&mut scanner);

    // A normal encrypted connection from a stranger is refused by the peer gate as always.
    let dir = TempDir::new().unwrap();
    let stranger =
        Identity::load_or_create(&SecretBackend::FileForTests(dir.path().join("secrets"))).unwrap();
    let addr = a.addr();
    let handshake = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move {
            let mut stream = nearby_core::secure::connect(addr, &stranger).await?;
            stream.recv().await
        });
    assert!(handshake.is_err());

    assert_eq!(
        b.engine.complete_pairing(a.target(), &code).unwrap(),
        a.id()
    );
    assert_eq!(a.peers().len(), 1);
    a.assert_no_pairing_ended();
}

#[test]
fn a_computer_showing_a_code_still_takes_files() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    pair(&a, &b);
    let code = a.new_code_once_free();

    let source = b.write_source("while-showing.txt", b"still works");
    let send_id = b.engine.send_paths(&a.id(), vec![source]).unwrap();
    assert_eq!(b.outcome(send_id), Ok(a.id()));
    assert!(a.inbox.join("while-showing.txt").exists());

    // And the send did not use up the code.
    let c = Node::start("c");
    assert_eq!(
        c.engine.complete_pairing(a.target(), &code).unwrap(),
        a.id()
    );
}

#[test]
fn a_joining_computer_runs_one_attempt_and_can_cancel_it() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let silent_addr = silent.local_addr().unwrap();
    let Node {
        engine, dir: _dir, ..
    } = Node::start("b");
    let engine = Arc::new(engine);

    let joiner = {
        let engine = engine.clone();
        thread::spawn(move || engine.complete_pairing(PairTarget::Address(silent_addr), "123456"))
    };
    let (held, _) = silent.accept().unwrap();

    let error = engine
        .complete_pairing(PairTarget::Address(silent_addr), "123456")
        .unwrap_err();
    assert!(error.to_string().contains("already"), "{error:#}");
    assert!(engine.begin_pairing().is_err());

    let started = Instant::now();
    engine.cancel_pairing();
    assert!(joiner.join().unwrap().is_err());
    assert!(started.elapsed() < PROMPTLY);
    drop(held);
    assert!(engine.peers().is_empty());
    engine.begin_pairing().unwrap();
}

#[test]
fn a_computer_showing_a_code_can_cancel_a_running_attempt() {
    let a = Node::start("a");
    a.engine.begin_pairing().unwrap();
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    let (id_a, id_b) = spake_ids();
    let (_spake, message) =
        Spake2::<Ed25519Group>::start_a(&Password::new(b"000000"), &id_a, &id_b);
    write_framed(&mut raw, &message);
    read_framed(&mut raw);

    a.engine.cancel_pairing();
    assert_closes(&mut raw);
    a.new_code_once_free();
}

#[test]
fn showing_a_code_and_joining_do_not_mix() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    b.engine.begin_pairing().unwrap();
    let code = a.engine.begin_pairing().unwrap();
    let error = b.engine.complete_pairing(a.target(), &code).unwrap_err();
    assert!(error.to_string().contains("showing"), "{error:#}");

    // That refusal never left this computer, so the other computer's code is still good.
    b.engine.cancel_pairing();
    assert_eq!(
        b.engine.complete_pairing(a.target(), &code).unwrap(),
        a.id()
    );
}

// ---- Telling the computer showing the code ----

#[test]
fn wrong_code_tells_the_showing_computer() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    let right_code = a.engine.begin_pairing().unwrap();
    let wrong = other_code(&right_code);

    assert!(b.engine.complete_pairing(a.target(), &wrong).is_err());

    let started = Instant::now();
    let reason = a.wait_for_pairing_ended();
    assert!(started.elapsed() < PROMPTLY);
    assert!(reason.contains("did not finish"), "{reason}");
    assert!(!reason.contains(&right_code) && !reason.contains(&wrong));
    // Free by the time it hears, so it can make a new code straight away.
    a.engine.begin_pairing().unwrap();
    a.engine.cancel_pairing();

    // Once per code: the refused right code on top adds nothing, and the joiner hears through
    // its own error instead.
    assert!(b.engine.complete_pairing(a.target(), &right_code).is_err());
    assert_eq!(a.drain_events(), vec![]);
    assert_eq!(b.drain_events(), vec![]);
}

#[test]
fn expired_code_tells_the_showing_computer() {
    let clock = MovableClock::new();
    let a = Node::start_with(TempDir::new().unwrap(), "a", clock.clone());

    // A replaced code does not count, and the two watchers now running raise one event between
    // them. The clock has not moved, so both codes share the same moment of issue.
    let replaced = a.engine.begin_pairing().unwrap();
    let code = a.engine.begin_pairing().unwrap();

    clock.advance(CODE_LIFETIME - Duration::from_secs(1));
    a.assert_no_pairing_ended();

    clock.advance(Duration::from_secs(1));
    let started = Instant::now();
    let reason = a.wait_for_pairing_ended();
    assert!(started.elapsed() <= EXPIRY_CHECK_EVERY * 2);
    assert!(reason.contains("ran out"), "{reason}");
    assert!(!reason.contains(&code) && !reason.contains(&replaced));
    a.assert_no_pairing_ended();

    // The code is really gone, and a new one is not touched by the old one's end.
    let b = Node::start("b");
    assert!(b.engine.complete_pairing(a.target(), &code).is_err());
    let code = a.engine.begin_pairing().unwrap();
    a.assert_no_pairing_ended();
    assert_eq!(
        b.engine.complete_pairing(a.target(), &code).unwrap(),
        a.id()
    );
}

#[test]
fn a_dropped_pairing_connection_tells_the_showing_computer() {
    let a = Node::start("a");
    let code = a.engine.begin_pairing().unwrap();
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    let (id_a, id_b) = spake_ids();
    let (_spake, message) =
        Spake2::<Ed25519Group>::start_a(&Password::new(code.as_bytes()), &id_a, &id_b);
    write_framed(&mut raw, &message);
    read_framed(&mut raw);
    drop(raw);

    let reason = a.wait_for_pairing_ended();
    assert!(!reason.contains(&code), "{reason}");
}

/// Makes a new code from inside the event, as an app's "try again" might.
struct NewCodeOnEnd {
    engine: OnceLock<Arc<Engine>>,
    results: Mutex<mpsc::Sender<bool>>,
}

impl EventSink for NewCodeOnEnd {
    fn on_event(&self, event: Event) {
        if let Event::PairingEnded { .. } = event {
            let made = self.engine.get().unwrap().begin_pairing().is_ok();
            self.results.lock().unwrap().send(made).unwrap();
        }
    }
}

#[test]
fn the_app_can_make_a_new_code_from_inside_the_event() {
    let dir = TempDir::new().unwrap();
    let clock = MovableClock::new();
    let (tx, results) = mpsc::channel();
    let sink = Arc::new(NewCodeOnEnd {
        engine: OnceLock::new(),
        results: Mutex::new(tx),
    });
    let engine = Arc::new(
        Engine::start(
            EngineConfig {
                data_dir: dir.path().join("data"),
                device_name: "a".to_string(),
                secrets: SecretBackend::FileForTests(dir.path().join("secrets")),
                listen_port: 0,
                discovery: false,
                receive_folder: Some(dir.path().join("inbox")),
                clock: clock.clone(),
                same_machine_for_tests: false,
            },
            sink.clone(),
        )
        .unwrap(),
    );
    assert!(sink.engine.set(engine.clone()).is_ok());

    // After a failed attempt.
    engine.begin_pairing().unwrap();
    let mut raw = raw_socket(engine.listen_addr());
    raw.write_all(&PREFACE).unwrap();
    write_framed(&mut raw, &[0u8; 1]);
    assert_closes(&mut raw);
    assert_eq!(results.recv_timeout(PROMPTLY), Ok(true));

    // After running out. That last event left a new code showing.
    clock.advance(CODE_LIFETIME);
    assert_eq!(results.recv_timeout(PROMPTLY), Ok(true));
}

#[test]
fn what_the_app_asked_for_raises_no_event() {
    let clock = MovableClock::new();
    let a = Node::start_with(TempDir::new().unwrap(), "a", clock.clone());

    // Cancelled while showing, and the clock passing the old code's end changes nothing.
    a.engine.begin_pairing().unwrap();
    a.engine.cancel_pairing();
    clock.advance(CODE_LIFETIME);
    a.assert_no_pairing_ended();

    // Cancelled while an attempt runs.
    a.engine.begin_pairing().unwrap();
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    let (id_a, id_b) = spake_ids();
    let (_spake, message) =
        Spake2::<Ed25519Group>::start_a(&Password::new(b"000000"), &id_a, &id_b);
    write_framed(&mut raw, &message);
    read_framed(&mut raw);
    a.engine.cancel_pairing();
    assert_closes(&mut raw);
    a.assert_no_pairing_ended();

    // Replaced by a new code, whose own life is what counts.
    a.new_code_once_free();
    clock.advance(CODE_LIFETIME / 2);
    a.engine.begin_pairing().unwrap();
    clock.advance(CODE_LIFETIME / 2);
    a.assert_no_pairing_ended();
}

// ---- Limits and time ----

#[test]
fn oversized_messages_before_authentication_are_refused_at_once() {
    let a = Node::start("a");
    let right = "123456";

    // Too long for SPAKE2. Only the length is sent: the line closing shows it was never waited for.
    a.engine.begin_pairing().unwrap();
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    raw.write_all(&(1_000_000u32).to_be_bytes()).unwrap();
    let started = Instant::now();
    assert_closes(&mut raw);
    assert!(started.elapsed() < PROMPTLY);

    // Too short for SPAKE2.
    a.new_code_once_free();
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    raw.write_all(&(32u32).to_be_bytes()).unwrap();
    assert_closes(&mut raw);

    // Too long for a handshake message, though well under the limit for an encrypted one.
    a.new_code_once_free();
    let mut raw = raw_socket(a.addr());
    raw.write_all(&PREFACE).unwrap();
    let (id_a, id_b) = spake_ids();
    let (_spake, message) =
        Spake2::<Ed25519Group>::start_a(&Password::new(right.as_bytes()), &id_a, &id_b);
    write_framed(&mut raw, &message);
    read_framed(&mut raw);
    raw.write_all(&(60_000u32).to_be_bytes()).unwrap();
    let started = Instant::now();
    assert_closes(&mut raw);
    assert!(started.elapsed() < PROMPTLY);
}

#[test]
fn a_silent_pairing_connection_is_given_up_on_and_uses_up_the_code() {
    let a = Node::start("a");
    a.engine.begin_pairing().unwrap();
    let mut raw = TcpStream::connect(a.addr()).unwrap();
    raw.set_read_timeout(Some(EXCHANGE_TIMEOUT + PROMPTLY))
        .unwrap();
    raw.write_all(&PREFACE).unwrap();
    let started = Instant::now();
    assert_closes(&mut raw);
    assert!(started.elapsed() >= EXCHANGE_TIMEOUT - Duration::from_secs(1));
    assert!(a.wait_for_pairing_ended().contains("too long"));
    a.new_code_once_free();
}

#[test]
fn a_silent_computer_ends_the_join_in_time() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = silent.local_addr().unwrap();
    let b = Node::start("b");
    let started = Instant::now();
    assert!(
        b.engine
            .complete_pairing(PairTarget::Address(addr), "123456")
            .is_err()
    );
    assert!(started.elapsed() < EXCHANGE_TIMEOUT + PROMPTLY);
    assert!(b.peers().is_empty());
    b.engine.begin_pairing().unwrap();
}

// ---- Stored only after both sides have succeeded ----

#[test]
fn the_showing_side_stores_the_joiner_only_after_its_name_arrives() {
    let (private, stranger) = fresh_private_key();
    let a = Node::start("a");

    // Finishes the handshake with the right code, then vanishes.
    let code = a.engine.begin_pairing().unwrap();
    let (socket, _noise) = raw_join(a.addr(), &code, &private);
    drop(socket);
    a.new_code_once_free();
    assert!(a.peers().is_empty());
    a.assert_nothing_finished();

    // The same client carried through to the end is stored, so the raw client is a fair test.
    a.engine.cancel_pairing();
    let code = a.engine.begin_pairing().unwrap();
    let (mut socket, mut noise) = raw_join(a.addr(), &code, &private);
    let Frame::PairDevice { name } = receive_frame(&mut socket, &mut noise) else {
        panic!("expected the device name")
    };
    assert_eq!(name, "a");
    send_frame(
        &mut socket,
        &mut noise,
        &Frame::PairDevice {
            name: "hand-written".to_string(),
        },
    );
    assert_eq!(
        receive_frame(&mut socket, &mut noise),
        Frame::PairSaved,
        "the showing side confirms once saved"
    );
    assert_eq!(
        names_and_ids(&a),
        vec![(stranger, "hand-written".to_string())]
    );
    assert_eq!(a.wait_for_pairing_finished(), stranger);
}

#[test]
fn the_joiner_stores_nothing_until_the_other_side_has_saved() {
    let (private, responder) = fresh_private_key();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let b = Node::start("b");

    // Answers right up to the last step, then hangs up instead of confirming.
    let answer = {
        let private = private.clone();
        thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            let (mut socket, mut noise) = raw_respond(socket, "123456", &private);
            send_frame(
                &mut socket,
                &mut noise,
                &Frame::PairDevice {
                    name: "fake".to_string(),
                },
            );
            let name = receive_frame(&mut socket, &mut noise);
            (name, listener)
        })
    };
    let error = b
        .engine
        .complete_pairing(PairTarget::Address(addr), "123456")
        .unwrap_err();
    assert!(!format!("{error:#} {error:?}").contains("123456"));
    let (name, listener) = answer.join().unwrap();
    assert_eq!(
        name,
        Frame::PairDevice {
            name: "b".to_string()
        }
    );
    assert!(b.peers().is_empty());
    assert!(!b.dir.path().join("data/peers.json").exists());

    // With the confirmation it is stored, so the hang-up is what stopped it above.
    let answer = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let (mut socket, mut noise) = raw_respond(socket, "123456", &private);
        send_frame(
            &mut socket,
            &mut noise,
            &Frame::PairDevice {
                name: "fake".to_string(),
            },
        );
        receive_frame(&mut socket, &mut noise);
        send_frame(&mut socket, &mut noise, &Frame::PairSaved);
    });
    let id = b
        .engine
        .complete_pairing(PairTarget::Address(addr), "123456")
        .unwrap();
    answer.join().unwrap();
    assert_eq!(id, responder);
    assert_eq!(names_and_ids(&b), vec![(responder, "fake".to_string())]);
    assert_eq!(b.store().peer(&responder).unwrap().addr, Some(addr));
}

#[test]
fn a_computer_that_does_not_know_the_code_is_never_stored() {
    let (private, _) = fresh_private_key();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let b = Node::start("b");

    // The fake answers everything, with a code other than the one typed.
    let answer = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let mut socket = socket;
        socket.set_read_timeout(Some(WAIT)).unwrap();
        let mut preface = [0u8; PREFACE.len()];
        socket.read_exact(&mut preface).unwrap();
        let message_a = read_framed(&mut socket);
        let (id_a, id_b) = spake_ids();
        let (spake, message_b) =
            Spake2::<Ed25519Group>::start_b(&Password::new(b"999999"), &id_a, &id_b);
        write_framed(&mut socket, &message_b);
        let key = spake.finish(&message_a).unwrap();
        let (psk, prologue) = pairing_keys(&key, &message_a, &message_b);
        let mut noise = noise_builder(&private, &psk, &prologue)
            .build_responder()
            .unwrap();
        let mut buffer = vec![0u8; 65535];
        let first = read_framed(&mut socket);
        noise.read_message(&first, &mut buffer).unwrap();
        let len = noise.write_message(&[], &mut buffer).unwrap();
        write_framed(&mut socket, &buffer[..len]);
        let last = read_framed(&mut socket);
        // The joiner's last handshake message depends on its code, so this fails here.
        assert!(noise.read_message(&last, &mut buffer).is_err());
    });
    assert!(
        b.engine
            .complete_pairing(PairTarget::Address(addr), "123456")
            .is_err()
    );
    answer.join().unwrap();
    assert!(b.peers().is_empty());
}

#[test]
fn a_changed_message_on_the_wire_pairs_nobody() {
    let (a, b) = (Node::start("a"), Node::start("b"));
    let code = a.engine.begin_pairing().unwrap();

    // A relay that passes everything on, except that it flips one bit of the joiner's SPAKE2
    // message.
    let relay = TcpListener::bind("127.0.0.1:0").unwrap();
    let relay_addr = relay.local_addr().unwrap();
    let a_addr = a.addr();
    thread::spawn(move || {
        let (mut from_b, _) = relay.accept().unwrap();
        let mut to_a = TcpStream::connect(a_addr).unwrap();
        let mut head = [0u8; PREFACE.len() + 4 + 33];
        from_b.read_exact(&mut head).unwrap();
        *head.last_mut().unwrap() ^= 1;
        to_a.write_all(&head).unwrap();
        let (mut from_a, mut to_b) = (to_a.try_clone().unwrap(), from_b.try_clone().unwrap());
        thread::spawn(move || {
            let _ = std::io::copy(&mut from_a, &mut to_b);
            let _ = to_b.shutdown(std::net::Shutdown::Both);
        });
        let _ = std::io::copy(&mut from_b, &mut to_a);
        let _ = to_a.shutdown(std::net::Shutdown::Both);
    });

    assert!(
        b.engine
            .complete_pairing(PairTarget::Address(relay_addr), &code)
            .is_err()
    );
    assert!(a.peers().is_empty() && b.peers().is_empty());
    a.assert_nothing_finished();
    // The relay used up the code.
    assert!(b.engine.complete_pairing(a.target(), &code).is_err());
}

// ---- What gets stored ----

#[test]
fn the_same_key_again_updates_the_name_and_keeps_the_address() {
    let (a, b) = (Node::start("a"), Node::start("old name"));
    pair(&a, &b);
    assert_eq!(names_and_ids(&a), vec![(b.id(), "old name".to_string())]);
    let known: SocketAddr = "192.0.2.7:47820".parse().unwrap();
    a.store()
        .add_peer(Peer {
            id: b.id(),
            name: "old name".to_string(),
            addr: Some(known),
        })
        .unwrap();

    let b = b.restart_as("new name");
    pair(&a, &b);

    assert_eq!(names_and_ids(&a), vec![(b.id(), "new name".to_string())]);
    assert_eq!(a.store().peer(&b.id()).unwrap().addr, Some(known));
    // On the joining side the address that just worked is the one to keep.
    assert_eq!(b.store().peer(&a.id()).unwrap().addr, Some(a.addr()));
}

#[test]
fn the_same_name_with_a_new_key_is_a_new_entry() {
    let (a, b, impostor) = (
        Node::start("a"),
        Node::start("laptop"),
        Node::start("laptop"),
    );
    pair(&a, &b);
    pair(&a, &impostor);

    let mut expected = vec![
        (b.id(), "laptop".to_string()),
        (impostor.id(), "laptop".to_string()),
    ];
    expected.sort_by_key(|(id, _)| id.0);
    assert_eq!(names_and_ids(&a), expected);

    // The first computer's key still gets in, under its own entry.
    let source = b.write_source("from-the-real-one.txt", b"hello");
    let send_id = b.engine.send_paths(&a.id(), vec![source]).unwrap();
    assert_eq!(b.outcome(send_id), Ok(a.id()));
}

#[test]
fn device_names_are_cleaned_and_capped() {
    let (private, stranger) = fresh_private_key();
    let a = Node::start("a");
    let code = a.engine.begin_pairing().unwrap();
    let (mut socket, mut noise) = raw_join(a.addr(), &code, &private);
    receive_frame(&mut socket, &mut noise);
    let hostile = format!("  evil\n\u{202e}\u{7}{}  ", "x".repeat(5000));
    send_frame(
        &mut socket,
        &mut noise,
        &Frame::PairDevice { name: hostile },
    );
    assert_eq!(receive_frame(&mut socket, &mut noise), Frame::PairSaved);
    let stored = a.store().peer(&stranger).unwrap().name;
    assert!(stored.starts_with("evilxxx"), "{stored}");
    assert_eq!(stored.chars().count(), 64);

    // An empty name still gives something to show.
    let blank = Node::start(" \n ");
    let id = pair(&a, &blank);
    assert_eq!(id, a.id());
    let name = a.store().peer(&blank.id()).unwrap().name;
    assert_eq!(name, "Unnamed computer");
}

#[test]
fn expired_code_replaced_by_joining_still_tells_the_showing_computer() {
    let clock = MovableClock::new();
    let a = Node::start_with(TempDir::new().unwrap(), "a", clock.clone());
    let b = Node::start("b");
    a.engine.begin_pairing().unwrap();

    // The code runs out and this computer starts joining before the next expiry check, which
    // replaces the old code. The app must still hear that the code ended.
    clock.advance(CODE_LIFETIME);
    assert!(a.engine.complete_pairing(b.target(), "000000").is_err());
    let event = a
        .events
        .recv_timeout(EXPIRY_CHECK_EVERY / 4)
        .expect("the ended code was not reported");
    assert!(
        matches!(&event, Event::PairingEnded { reason } if reason.contains("ran out")),
        "{event:?}"
    );
    a.assert_no_pairing_ended();
}

#[test]
fn invisible_and_separator_characters_are_removed_from_names() {
    let a = Node::start("a");
    // One from every range of Unicode format characters, plus the separators.
    let hostile = "S\u{2028}a\u{2029}m\u{61c}'s\u{200b} \u{feff}Mac\u{a0}Book\u{200d}\u{2060}\u{e0041}\
        \u{600}\u{605}\u{890}\u{891}\u{13430}\u{1343f}\u{1bca0}\u{1bca3}\u{1d173}\u{1d17a}\
        \u{ad}\u{6dd}\u{70f}\u{8e2}\u{180e}\u{110bd}\u{110cd}";
    let other = Node::start(hostile);
    pair(&a, &other);
    let stored = a.store().peer(&other.id()).unwrap().name;
    assert_eq!(stored, "Sam's MacBook");
}

#[test]
fn expired_code_replaced_by_a_new_code_still_tells_the_showing_computer() {
    let clock = MovableClock::new();
    let a = Node::start_with(TempDir::new().unwrap(), "a", clock.clone());
    a.engine.begin_pairing().unwrap();

    // The code runs out and a new one is made before the next expiry check.
    clock.advance(CODE_LIFETIME);
    let fresh = a.engine.begin_pairing().unwrap();
    let event = a
        .events
        .recv_timeout(EXPIRY_CHECK_EVERY / 4)
        .expect("the ended code was not reported");
    assert!(
        matches!(&event, Event::PairingEnded { reason } if reason.contains("ran out")),
        "{event:?}"
    );
    assert!(!format!("{event:?}").contains(&fresh));
    // The new code is live and not touched by the old one's end.
    a.assert_no_pairing_ended();
    let b = Node::start("b");
    assert_eq!(
        b.engine.complete_pairing(a.target(), &fresh).unwrap(),
        a.id()
    );

    // Replacing a code that is still good is the app's own doing and says nothing.
    let c = Node::start_with(TempDir::new().unwrap(), "c", MovableClock::new());
    c.engine.begin_pairing().unwrap();
    c.engine.begin_pairing().unwrap();
    c.assert_no_pairing_ended();
}
