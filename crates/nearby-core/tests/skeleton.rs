//! Task 1: files over an encrypted link, with real engines on real TCP sockets.

use std::fs;
use std::future::Future;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use anyhow::{Result, bail};
use nearby_core::secure::{self, SecureStream};
use nearby_core::wire::{
    self, Frame, ItemKind, OfferItem, OfferReply, PROTOCOL_VERSION, TransferId,
};
use nearby_core::{
    Engine, EngineConfig, Event, EventSink, Identity, Peer, PeerId, SecretBackend, SendId, Store,
    SystemClock,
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

    fn id(&self) -> PeerId {
        self.engine.device_id()
    }

    fn addr(&self) -> SocketAddr {
        self.engine.listen_addr()
    }

    /// Pins `other` in this node's store, reachable at `addr`.
    fn pin(&self, other: PeerId, addr: Option<SocketAddr>) {
        Store::open(&self.dir.path().join("data"))
            .unwrap()
            .add_peer(Peer {
                id: other,
                name: "other".to_string(),
                addr,
            })
            .unwrap();
    }

    /// Waits for the final event of `send_id`.
    fn outcome(&self, send_id: SendId) -> std::result::Result<PeerId, String> {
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
}

/// Two engines pinned to each other; `a` reaches `b` directly.
fn paired() -> (Node, Node) {
    let (a, b) = (Node::start("a"), Node::start("b"));
    a.pin(b.id(), Some(b.addr()));
    b.pin(a.id(), None);
    (a, b)
}

fn write_source(node_dir: &TempDir, name: &str, contents: &[u8]) -> PathBuf {
    let src_dir = node_dir.path().join("outgoing");
    fs::create_dir_all(&src_dir).unwrap();
    let src = src_dir.join(name);
    fs::write(&src, contents).unwrap();
    src
}

fn identity_in(dir: &TempDir) -> Identity {
    Identity::load_or_create(&SecretBackend::FileForTests(dir.path().join("secrets"))).unwrap()
}

fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn count_files_recursive(dir: &Path) -> usize {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() {
                count_files_recursive(&path)
            } else {
                1
            }
        })
        .sum()
}

fn one_file(name: &str, size: u64) -> Frame {
    let mut transfer_id = [0u8; 16];
    getrandom::fill(&mut transfer_id).unwrap();
    Frame::Offer {
        transfer_id: TransferId(transfer_id),
        items: vec![OfferItem {
            path: name.to_string(),
            kind: ItemKind::File { size },
        }],
        more: false,
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// A raw client that says everything at once without waiting for permission, the way a
/// hostile computer would, then asks whether it worked.
async fn push_file_without_waiting(
    stream: &mut SecureStream,
    name: &str,
    data: &[u8],
) -> Result<()> {
    wire::write_frame(
        stream,
        &Frame::Hello {
            version: PROTOCOL_VERSION,
        },
    )
    .await?;
    wire::write_frame(stream, &one_file(name, data.len() as u64)).await?;
    wire::write_frame(
        stream,
        &Frame::FileChunk {
            data: data.to_vec(),
        },
    )
    .await?;
    let hash = *blake3::hash(data).as_bytes();
    wire::write_frame(stream, &Frame::FileEnd { hash }).await?;
    loop {
        match wire::read_frame(stream).await? {
            Frame::Complete { failure: None } => return Ok(()),
            Frame::Complete {
                failure: Some(reason),
            } => bail!("receiver failed: {reason}"),
            Frame::OfferReply(OfferReply::Refuse { reason }) => bail!("receiver refused: {reason}"),
            _ => {}
        }
    }
}

/// Says hello, offers a file and returns the receiver's answer.
async fn offer(stream: &mut SecureStream, name: &str, size: u64) -> Result<OfferReply> {
    wire::write_frame(
        stream,
        &Frame::Hello {
            version: PROTOCOL_VERSION,
        },
    )
    .await?;
    match wire::read_frame(stream).await? {
        Frame::Hello { .. } => {}
        other => bail!("expected Hello, got {other:?}"),
    }
    wire::write_frame(stream, &one_file(name, size)).await?;
    match wire::read_frame(stream).await? {
        Frame::OfferReply(reply) => Ok(reply),
        other => bail!("expected OfferReply, got {other:?}"),
    }
}

#[test]
fn paired_engines_send_one_file() -> Result<()> {
    let (a, b) = paired();
    let src = write_source(&a.dir, "hello.txt", b"hello");

    let send_id = a.engine.send_paths(&b.id(), vec![src.clone()])?;

    assert_eq!(a.outcome(send_id), Ok(b.id()));
    assert_eq!(fs::read(b.inbox.join("hello.txt"))?, b"hello");
    assert_eq!(
        count_files_recursive(&b.inbox),
        1,
        "no temp file is left behind"
    );
    assert!(src.exists()); // copy, not move
    assert_eq!(fs::read(&src)?, b"hello");
    Ok(())
}

#[test]
fn unpaired_is_refused_before_any_file_data() -> Result<()> {
    let b = Node::start("b");
    let stranger_dir = TempDir::new()?;
    let stranger = identity_in(&stranger_dir);

    // The stranger connects with its own key and sends an Offer and data.
    let stranger_result: Result<()> = block_on(async {
        let mut stream = secure::connect(b.addr(), &stranger).await?;
        push_file_without_waiting(&mut stream, "evil.txt", b"evil").await
    });
    assert!(stranger_result.is_err());
    assert_eq!(count_files_recursive(&b.inbox), 0);

    // The gate does not wait for a first frame: the line drops while the stranger sends nothing.
    let silent_result = block_on(async {
        let mut stream = secure::connect(b.addr(), &stranger).await?;
        let read = tokio::time::timeout(Duration::from_secs(5), wire::read_frame(&mut stream));
        Ok::<_, anyhow::Error>(read.await)
    })?;
    assert!(
        matches!(silent_result, Ok(Err(_))),
        "the gate must close the connection right after the handshake"
    );
    assert_eq!(count_files_recursive(&b.inbox), 0);

    // Control: the very same client and key get through once pinned, so the gate is what refused.
    b.pin(stranger.id(), None);
    block_on(async {
        let mut stream = secure::connect(b.addr(), &stranger).await?;
        push_file_without_waiting(&mut stream, "evil.txt", b"evil").await
    })?;
    assert_eq!(fs::read(b.inbox.join("evil.txt"))?, b"evil");
    Ok(())
}

/// Forwards one connection to `target` and records every byte in both directions.
fn start_recording_proxy(target: SocketAddr) -> (SocketAddr, Arc<Mutex<Vec<u8>>>) {
    fn pump(mut from: TcpStream, mut to: TcpStream, captured: Arc<Mutex<Vec<u8>>>) {
        let mut buf = [0u8; 16 * 1024];
        while let Ok(n) = from.read(&mut buf) {
            if n == 0 {
                break;
            }
            captured.lock().unwrap().extend_from_slice(&buf[..n]);
            if to.write_all(&buf[..n]).is_err() {
                break;
            }
        }
        let _ = to.shutdown(Shutdown::Write);
    }

    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let recording = captured.clone();
    thread::spawn(move || {
        let (client, _) = listener.accept().unwrap();
        let server = TcpStream::connect(target).unwrap();
        let (client2, server2) = (client.try_clone().unwrap(), server.try_clone().unwrap());
        let recording2 = recording.clone();
        thread::spawn(move || pump(client2, server2, recording2));
        pump(server, client, recording);
    });
    (addr, captured)
}

#[test]
fn captured_bytes_are_not_plaintext() -> Result<()> {
    const MARKER: &[u8] = b"UNIQUE-MARKER-123";
    let (a, b) = (Node::start("a"), Node::start("b"));
    let (proxy, captured) = start_recording_proxy(b.addr());
    a.pin(b.id(), Some(proxy));
    b.pin(a.id(), None);

    // Bigger than one Noise message, with the marker in the name and all through the contents.
    let contents = MARKER.repeat(16 * 1024);
    let src = write_source(&a.dir, "UNIQUE-MARKER-123.txt", &contents);
    let send_id = a.engine.send_paths(&b.id(), vec![src])?;

    assert_eq!(a.outcome(send_id), Ok(b.id()));
    assert_eq!(fs::read(b.inbox.join("UNIQUE-MARKER-123.txt"))?, contents);
    let captured = captured.lock().unwrap();
    assert!(
        captured.len() > contents.len(),
        "the proxy really carried the file"
    );
    assert!(!contains(&captured, MARKER));
    Ok(())
}

#[test]
fn sender_refuses_a_computer_with_the_wrong_key() -> Result<()> {
    let (a, b, impostor) = (Node::start("a"), Node::start("b"), Node::start("impostor"));
    // The address pinned for b is really the impostor, which would gladly accept a's file.
    a.pin(b.id(), Some(impostor.addr()));
    impostor.pin(a.id(), None);
    let src = write_source(&a.dir, "secret.txt", b"secret");

    let send_id = a.engine.send_paths(&b.id(), vec![src])?;

    // The send waits for the real computer; the impostor gets nothing.
    thread::sleep(Duration::from_secs(2));
    assert!(a.engine.waiting().iter().any(|item| item.id == send_id));
    assert_eq!(count_files_recursive(&impostor.inbox), 0);
    Ok(())
}

#[test]
fn file_names_that_could_leave_the_folder_are_refused() -> Result<()> {
    let b = Node::start("b");
    let client_dir = TempDir::new()?;
    let client = identity_in(&client_dir);
    b.pin(client.id(), None);
    let everything_before = count_files_recursive(b.dir.path());

    for name in ["../x", "..\\x", "/tmp/x", "C:\\x", "..", ""] {
        let reply = block_on(async {
            let mut stream = secure::connect(b.addr(), &client).await?;
            offer(&mut stream, name, 1).await
        })?;
        assert!(
            matches!(reply, OfferReply::Refuse { .. }),
            "{name:?} was not refused"
        );
    }
    assert_eq!(count_files_recursive(b.dir.path()), everything_before);
    Ok(())
}

#[test]
fn an_existing_file_is_never_overwritten() -> Result<()> {
    let (a, b) = paired();
    let kept = b.inbox.join("hello.txt");
    fs::write(&kept, b"old")?;
    let src = write_source(&a.dir, "hello.txt", b"new");

    // The clash is there when the offer arrives.
    let send_id = a.engine.send_paths(&b.id(), vec![src])?;
    assert_eq!(a.outcome(send_id), Ok(b.id()));
    assert_eq!(fs::read(&kept)?, b"old");
    assert_eq!(fs::read(b.inbox.join("hello (2).txt"))?, b"new");

    // The clash appears while the data is on its way.
    let client_dir = TempDir::new()?;
    let client = identity_in(&client_dir);
    b.pin(client.id(), None);
    let late = b.inbox.join("late.txt");
    let result = block_on(async {
        let mut stream = secure::connect(b.addr(), &client).await?;
        let reply = offer(&mut stream, "late.txt", 3).await?;
        assert!(matches!(reply, OfferReply::Accept { .. }));
        fs::write(&late, b"old")?;
        wire::write_frame(
            &mut stream,
            &Frame::FileChunk {
                data: b"new".to_vec(),
            },
        )
        .await?;
        let hash = *blake3::hash(b"new").as_bytes();
        wire::write_frame(&mut stream, &Frame::FileEnd { hash }).await?;
        wire::read_frame(&mut stream).await
    })?;
    assert!(matches!(result, Frame::Complete { failure: None }));
    assert_eq!(fs::read(&late)?, b"old");
    assert_eq!(fs::read(b.inbox.join("late (2).txt"))?, b"new");
    Ok(())
}

#[test]
fn a_bad_hash_never_gets_the_final_name() -> Result<()> {
    let b = Node::start("b");
    let client_dir = TempDir::new()?;
    let client = identity_in(&client_dir);
    b.pin(client.id(), None);

    let result = block_on(async {
        let mut stream = secure::connect(b.addr(), &client).await?;
        let reply = offer(&mut stream, "broken.txt", 4).await?;
        assert!(matches!(reply, OfferReply::Accept { .. }));
        wire::write_frame(
            &mut stream,
            &Frame::FileChunk {
                data: b"data".to_vec(),
            },
        )
        .await?;
        let hash = *blake3::hash(b"other").as_bytes();
        wire::write_frame(&mut stream, &Frame::FileEnd { hash }).await?;
        wire::read_frame(&mut stream).await
    })?;

    assert!(matches!(result, Frame::Complete { failure: Some(_) }));
    assert_eq!(count_files_recursive(&b.inbox), 0);
    Ok(())
}

#[test]
fn a_regular_file_at_the_receive_folder_path_is_named_to_the_sender() -> Result<()> {
    let (a, b) = paired();
    let src = write_source(&a.dir, "hello.txt", b"hello");
    fs::remove_dir(&b.inbox)?;
    fs::write(&b.inbox, b"in the way")?;

    let send_id = a.engine.send_paths(&b.id(), vec![src])?;

    let reason = a.outcome(send_id).unwrap_err();
    assert!(reason.contains(&b.inbox.display().to_string()), "{reason}");
    assert!(!reason.contains("paired"), "{reason}");
    assert_eq!(fs::read(&b.inbox)?, b"in the way");
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_receive_folder_that_cant_be_written_is_named_to_the_sender() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let (a, b) = paired();
    let src = write_source(&a.dir, "hello.txt", b"hello");
    fs::set_permissions(&b.inbox, fs::Permissions::from_mode(0o500))?;

    let send_id = a.engine.send_paths(&b.id(), vec![src])?;
    let outcome = a.outcome(send_id);
    fs::set_permissions(&b.inbox, fs::Permissions::from_mode(0o700))?;

    let reason = outcome.unwrap_err();
    assert!(reason.contains(&b.inbox.display().to_string()), "{reason}");
    assert!(!reason.contains("paired"), "{reason}");
    assert_eq!(count_files_recursive(&b.inbox), 0);
    Ok(())
}

#[test]
fn only_a_line_dropped_right_after_connecting_mentions_pairing() -> Result<()> {
    let a = Node::start("a");

    // The other computer has not paired with this one, so its gate drops the line.
    let unpaired = Node::start("unpaired");
    a.pin(unpaired.id(), Some(unpaired.addr()));
    let src = write_source(&a.dir, "hello.txt", b"hello");
    let send_id = a.engine.send_paths(&unpaired.id(), vec![src.clone()])?;
    // A dropped line is a blip as far as the sender can tell: the send waits.
    thread::sleep(Duration::from_secs(2));
    assert!(a.engine.waiting().iter().any(|item| item.id == send_id));
    assert_eq!(count_files_recursive(&unpaired.inbox), 0);

    // This one passes the handshake and greets, then the line drops.
    let dropper_dir = TempDir::new()?;
    let dropper = identity_in(&dropper_dir);
    let dropper_id = dropper.id();
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    a.pin(dropper_id, Some(listener.local_addr()?));
    listener.set_nonblocking(true)?;
    let dropper_thread = thread::spawn(move || {
        block_on(async {
            let listener = tokio::net::TcpListener::from_std(listener)?;
            // The engine's background check connects too: it shakes hands and hangs up without a
            // word. Wait for the connection that actually says something.
            let mut stream = loop {
                let (tcp, _) = listener.accept().await?;
                let Ok((mut stream, _)) = secure::accept(tcp, &dropper).await else {
                    continue;
                };
                if wire::read_frame(&mut stream).await.is_ok() {
                    break stream;
                }
            };
            let hello = Frame::Hello {
                version: PROTOCOL_VERSION,
            };
            wire::write_frame(&mut stream, &hello).await
        })
    });
    // A lost line is not a failure any more: the send stays on the waiting list (Task 8).
    let send_id = a.engine.send_paths(&dropper_id, vec![src])?;
    dropper_thread.join().unwrap()?;
    let waiting = a.engine.waiting();
    assert!(waiting.iter().any(|item| item.id == send_id), "{waiting:?}");
    Ok(())
}

#[cfg(unix)]
#[test]
fn peers_and_keys_are_saved_for_the_owner_only() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new()?;
    let data = dir.path().join("data");
    let secrets = dir.path().join("secrets");
    let peer = Identity::load_or_create(&SecretBackend::FileForTests(secrets.clone()))?.id();

    Store::open(&data)?.add_peer(Peer {
        id: peer,
        name: "other".to_string(),
        addr: None,
    })?;

    assert_eq!(
        Store::open(&data)?.peer(&peer).map(|found| found.id),
        Some(peer)
    );
    for folder in [&data, &secrets] {
        let entries: Vec<_> = fs::read_dir(folder)?.collect::<std::io::Result<_>>()?;
        assert_eq!(entries.len(), 1, "no temp file is left in {folder:?}");
        for entry in entries {
            assert_eq!(entry.metadata()?.permissions().mode() & 0o777, 0o600);
        }
        assert_eq!(fs::metadata(folder)?.permissions().mode() & 0o777, 0o700);
    }
    Ok(())
}

#[test]
fn send_reports_progress_up_to_total() -> Result<()> {
    let (a, b) = paired();
    let size = 6 * 1024 * 1024;
    let src = write_source(&a.dir, "big.bin", &vec![7u8; size]);

    let send_id = a.engine.send_paths(&b.id(), vec![src])?;

    let mut seen = Vec::new();
    loop {
        match a.events.recv_timeout(WAIT).expect("no event from the engine") {
            Event::Progress { send_id: id, done, total } if id == send_id => {
                seen.push((done, total));
            }
            Event::Sent { send_id: id, .. } if id == send_id => break,
            Event::Failed { send_id: id, reason } if id == send_id => bail!(reason),
            _ => {}
        }
    }
    assert!(!seen.is_empty(), "no progress was reported");
    assert!(seen.iter().all(|(done, total)| *total == size as u64 && done <= total));
    assert!(seen.windows(2).all(|pair| pair[0].0 <= pair[1].0), "progress went backward: {seen:?}");
    assert_eq!(seen.last(), Some(&(size as u64, size as u64)));
    assert_eq!(fs::read(b.inbox.join("big.bin"))?.len(), size);
    Ok(())
}
