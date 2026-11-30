//! Task 6: a transfer cut at a real socket picks up where it stopped. Real engines receive, the real
//! sender sends, and a proxy in between does the cutting. A raw wire client or listener stands in
//! only for what no honest computer would say.

use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use nearby_core::secure::{self, SecureStream};
use nearby_core::transfer::send::{self, Outcome, SendPlan};
use nearby_core::wire::{
    self, CHUNK_SIZE, Frame, ItemKind, OfferItem, OfferReply, PROTOCOL_VERSION, ResumePoint,
    TransferId,
};
use nearby_core::{
    BlockReason, Engine, EngineConfig, Event, EventSink, Identity, Peer, PeerId, SecretBackend,
    Store, SystemClock,
};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(60);
const PARTIAL: &str = ".nearby-partial";
const MIB: u64 = 1024 * 1024;

struct ChannelSink(mpsc::Sender<Event>);

impl EventSink for ChannelSink {
    fn on_event(&self, event: Event) {
        let _ = self.0.send(event);
    }
}

/// A real engine that receives.
struct Receiver {
    engine: Engine,
    inbox: PathBuf,
    events: mpsc::Receiver<Event>,
    dir: TempDir,
}

impl Receiver {
    fn start() -> Receiver {
        let dir = TempDir::new().unwrap();
        let inbox = dir.path().join("inbox");
        fs::create_dir_all(&inbox).unwrap();
        Receiver::start_in(dir, inbox)
    }

    fn start_in(dir: TempDir, inbox: PathBuf) -> Receiver {
        let (tx, events) = mpsc::channel();
        let engine = Engine::start(
            EngineConfig {
                data_dir: dir.path().join("data"),
                device_name: "receiver".to_string(),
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
        Receiver {
            engine,
            inbox,
            events,
            dir,
        }
    }

    fn addr(&self) -> SocketAddr {
        self.engine.listen_addr()
    }

    fn transfer_folder(&self, id: TransferId) -> PathBuf {
        self.inbox.join(PARTIAL).join(id.to_string())
    }

    fn manifest_path(&self, id: TransferId) -> PathBuf {
        self.transfer_folder(id).join("manifest")
    }

    /// Everything reported as received so far.
    fn announced(&self) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        while let Ok(event) = self.events.try_recv() {
            if let Event::ItemsReceived { paths: more, .. } = event {
                paths.extend(more);
            }
        }
        paths
    }
}

/// The sending side: a key `b` trusts, and a place for sources. The real sender runs over it.
struct Sender {
    identity: Identity,
    dir: TempDir,
}

impl Sender {
    fn of(b: &Receiver) -> Sender {
        let sender = Sender::new();
        Store::open(&b.dir.path().join("data"))
            .unwrap()
            .add_peer(Peer {
                id: sender.identity.id(),
                name: "sender".to_string(),
                addr: None,
            })
            .unwrap();
        sender
    }

    fn new() -> Sender {
        let dir = TempDir::new().unwrap();
        let identity =
            Identity::load_or_create(&SecretBackend::FileForTests(dir.path().join("secrets")))
                .unwrap();
        Sender { identity, dir }
    }

    fn id(&self) -> PeerId {
        self.identity.id()
    }

    fn path(&self, name: &str) -> PathBuf {
        let path = self.dir.path().join("out").join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        path
    }

    fn source(&self, name: &str, contents: &[u8]) -> PathBuf {
        let path = self.path(name);
        fs::write(&path, contents).unwrap();
        path
    }

    /// One connection's worth of the real sender. A line that won't even connect is an `Err`.
    fn send(&self, addr: SocketAddr, plan: &SendPlan) -> Result<Outcome> {
        block_on(async {
            let mut stream = secure::connect(addr, &self.identity).await?;
            send::run(&mut stream, plan, true).await
        })
    }

    /// Goes on until the receiver has seen the old line go and answers properly.
    fn send_until_settled(&self, addr: SocketAddr, plan: &SendPlan) -> Result<Outcome> {
        let end = Instant::now() + WAIT;
        loop {
            let outcome = self.send(addr, plan)?;
            if outcome != Outcome::Interrupted || Instant::now() > end {
                return Ok(outcome);
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn plan_with_id(paths: &[PathBuf], id: TransferId) -> SendPlan {
    let mut plan = send::plan(paths).unwrap();
    plan.transfer_id = id;
    plan
}

/// Something between the two computers, going over real sockets. It counts what the sender puts
/// on the line, and can cut the line, hold it, or flip a byte.
struct Proxy {
    addr: SocketAddr,
    forwarded: Arc<AtomicU64>,
    cut_after: Arc<AtomicU64>,
    hold_after: Arc<AtomicU64>,
    flip_at: Arc<AtomicU64>,
    released: Arc<AtomicBool>,
    was_cut: Arc<AtomicBool>,
}

const NEVER: u64 = u64::MAX;

impl Proxy {
    fn to(target: SocketAddr) -> Proxy {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let proxy = Proxy {
            addr: listener.local_addr().unwrap(),
            forwarded: Arc::new(AtomicU64::new(0)),
            cut_after: Arc::new(AtomicU64::new(NEVER)),
            hold_after: Arc::new(AtomicU64::new(NEVER)),
            flip_at: Arc::new(AtomicU64::new(NEVER)),
            released: Arc::new(AtomicBool::new(false)),
            was_cut: Arc::new(AtomicBool::new(false)),
        };
        let handles = proxy.handles();
        thread::spawn(move || {
            for sender in listener.incoming() {
                let Ok(sender) = sender else { return };
                let Ok(receiver) = TcpStream::connect(target) else {
                    return;
                };
                pump_connection(sender, receiver, handles.clone());
            }
        });
        proxy
    }

    fn handles(&self) -> ProxyHandles {
        ProxyHandles {
            forwarded: self.forwarded.clone(),
            cut_after: self.cut_after.clone(),
            hold_after: self.hold_after.clone(),
            flip_at: self.flip_at.clone(),
            released: self.released.clone(),
            was_cut: self.was_cut.clone(),
        }
    }

    fn cut_after(&self, bytes: u64) {
        self.cut_after.store(bytes, Ordering::SeqCst);
    }

    fn no_more_cuts(&self) {
        self.cut_after.store(NEVER, Ordering::SeqCst);
    }

    fn hold_after(&self, bytes: u64) {
        self.hold_after.store(bytes, Ordering::SeqCst);
    }

    fn flip_at(&self, offset: u64) {
        self.flip_at.store(offset, Ordering::SeqCst);
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
    }

    /// Waits until the sender has filled the line up to the point it is held at.
    fn wait_until_holding(&self) {
        let end = Instant::now() + WAIT;
        while self.forwarded.load(Ordering::SeqCst) < self.hold_after.load(Ordering::SeqCst) {
            assert!(Instant::now() < end, "the data never reached the hold");
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// How much the sender has put on the line since the last time this was asked.
    fn take_forwarded(&self) -> u64 {
        self.forwarded.swap(0, Ordering::SeqCst)
    }
}

#[derive(Clone)]
struct ProxyHandles {
    forwarded: Arc<AtomicU64>,
    cut_after: Arc<AtomicU64>,
    hold_after: Arc<AtomicU64>,
    flip_at: Arc<AtomicU64>,
    released: Arc<AtomicBool>,
    was_cut: Arc<AtomicBool>,
}

fn pump_connection(sender: TcpStream, receiver: TcpStream, handles: ProxyHandles) {
    let _ = sender.set_nodelay(true);
    let _ = receiver.set_nodelay(true);
    let closers = [sender.try_clone().unwrap(), receiver.try_clone().unwrap()];
    let closers = Arc::new(closers);
    let (mut from_sender, mut to_receiver) =
        (sender.try_clone().unwrap(), receiver.try_clone().unwrap());
    let (mut from_receiver, mut to_sender) = (receiver, sender);

    let close = closers.clone();
    thread::spawn(move || {
        let mut buffer = vec![0u8; 64 * 1024];
        let mut offset = 0u64;
        loop {
            let read = match from_sender.read(&mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(read) => read,
            };
            let flip = handles.flip_at.load(Ordering::SeqCst);
            if flip >= offset && flip < offset + read as u64 {
                buffer[(flip - offset) as usize] ^= 0x40;
            }
            offset += read as u64;

            let hold = handles.hold_after.load(Ordering::SeqCst);
            let cut = handles.cut_after.load(Ordering::SeqCst);
            let done = handles.forwarded.fetch_add(read as u64, Ordering::SeqCst) + read as u64;
            if to_receiver.write_all(&buffer[..read]).is_err() {
                break;
            }
            if done >= cut {
                // Everything forwarded so far still arrives, and then the line is gone both ways.
                handles.was_cut.store(true, Ordering::SeqCst);
                break;
            }
            if done >= hold {
                while !handles.released.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(2));
                }
            }
        }
        let _ = close[0].shutdown(Shutdown::Both);
        let _ = close[1].shutdown(Shutdown::Both);
    });
    thread::spawn(move || {
        let mut buffer = vec![0u8; 64 * 1024];
        while let Ok(read) = from_receiver.read(&mut buffer) {
            if read == 0 || to_sender.write_all(&buffer[..read]).is_err() {
                break;
            }
        }
        let _ = closers[0].shutdown(Shutdown::Both);
        let _ = closers[1].shutdown(Shutdown::Both);
    });
}

/// Mostly holes, with a random stretch every so often, so a wrong offset can't go unnoticed.
fn write_sparse_random(path: &Path, size: u64) {
    let mut file = fs::File::create(path).unwrap();
    file.set_len(size).unwrap();
    let mut random = vec![0u8; 256 * 1024];
    let mut at = 0;
    while at < size {
        getrandom::fill(&mut random).unwrap();
        file.seek(SeekFrom::Start(at)).unwrap();
        let room = usize::try_from(size - at).unwrap().min(random.len());
        file.write_all(&random[..room]).unwrap();
        at += 32 * MIB;
    }
}

fn random_bytes(size: u64) -> Vec<u8> {
    let mut bytes = vec![0u8; usize::try_from(size).unwrap()];
    getrandom::fill(&mut bytes).unwrap();
    bytes
}

fn blake3_of(path: &Path) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update_reader(fs::File::open(path).unwrap()).unwrap();
    *hasher.finalize().as_bytes()
}

/// Every file under `dir`, the partial folder included.
fn count_files(dir: &Path) -> usize {
    let mut count = 0;
    let mut waiting = vec![dir.to_path_buf()];
    while let Some(folder) = waiting.pop() {
        // The receiver may be clearing these away right now.
        let Ok(entries) = fs::read_dir(&folder) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                waiting.push(path);
            } else {
                count += 1;
            }
        }
    }
    count
}

/// The received tree, leaving out the partial folder: path to contents, and `None` for a folder.
fn tree_of(root: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    fn walk(folder: &Path, prefix: &str, tree: &mut BTreeMap<String, Option<Vec<u8>>>) {
        for entry in fs::read_dir(folder).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            if prefix.is_empty() && name == PARTIAL {
                continue;
            }
            let relative = format!("{prefix}{name}");
            if entry.path().is_dir() {
                tree.insert(relative.clone(), None);
                walk(&entry.path(), &format!("{relative}/"), tree);
            } else {
                tree.insert(relative, Some(fs::read(entry.path()).unwrap()));
            }
        }
    }
    let mut tree = BTreeMap::new();
    walk(root, "", &mut tree);
    tree
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + WAIT;
    while !done() {
        assert!(Instant::now() < end, "never happened: {what}");
        thread::sleep(Duration::from_millis(10));
    }
}

/// A file offered in a hand-written offer.
fn file(path: &str, size: u64) -> OfferItem {
    OfferItem {
        path: path.to_string(),
        kind: ItemKind::File { size },
    }
}

fn folder(path: &str) -> OfferItem {
    OfferItem {
        path: path.to_string(),
        kind: ItemKind::Folder,
    }
}

fn new_id() -> TransferId {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).unwrap();
    TransferId(id)
}

/// Connects and offers by hand, coming back for as long as the receiver is still giving up on the
/// last connection. Returns what it said is already there.
async fn connect_and_offer(
    b: &Receiver,
    sender: &Sender,
    transfer_id: TransferId,
    items: Vec<OfferItem>,
) -> Result<(SecureStream, Vec<ResumePoint>, Vec<u64>)> {
    let end = Instant::now() + WAIT;
    loop {
        let mut stream = secure::connect(b.addr(), &sender.identity).await?;
        match offer_by_hand(&mut stream, transfer_id, items.clone()).await? {
            Some((points, landed)) => return Ok((stream, points, landed)),
            None if Instant::now() < end => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            None => bail!("the receiver never let go of the last connection"),
        }
    }
}

/// Greets and offers by hand, and reads every part of the answer as one. `None` if told to come
/// back.
async fn offer_by_hand(
    stream: &mut SecureStream,
    transfer_id: TransferId,
    items: Vec<OfferItem>,
) -> Result<Option<(Vec<ResumePoint>, Vec<u64>)>> {
    let greeting = Frame::Hello {
        version: PROTOCOL_VERSION,
    };
    wire::write_frame(stream, &greeting).await?;
    wire::read_frame(stream).await?;
    let frame = Frame::Offer {
        transfer_id,
        items,
        more: false,
    };
    wire::write_frame(stream, &frame).await?;
    let (mut points, mut landed) = (Vec::new(), Vec::new());
    loop {
        match wire::read_frame(stream).await? {
            Frame::StillWorking => {}
            Frame::OfferReply(OfferReply::Accept {
                resume,
                landed: more_landed,
                more,
            }) => {
                points.extend(resume);
                landed.extend(more_landed);
                if !more {
                    return Ok(Some((points, landed)));
                }
            }
            Frame::OfferReply(OfferReply::Busy) => return Ok(None),
            other => bail!("expected an accept, got {other:?}"),
        }
    }
}

async fn stream_file(stream: &mut SecureStream, data: &[u8]) -> Result<()> {
    for chunk in data.chunks(CHUNK_SIZE) {
        let frame = Frame::FileChunk {
            data: chunk.to_vec(),
        };
        wire::write_frame(stream, &frame).await?;
    }
    let hash = *blake3::hash(data).as_bytes();
    wire::write_frame(stream, &Frame::FileEnd { hash }).await
}

async fn verdict(stream: &mut SecureStream) -> Result<Option<String>> {
    loop {
        match wire::read_frame(stream).await? {
            Frame::StillWorking => {}
            Frame::Complete { failure } => return Ok(failure),
            other => bail!("expected a verdict, got {other:?}"),
        }
    }
}

/// The files in `whole` delivered by hand, then a part of the next, then the line goes. Waits until
/// the receiver has written all of it down and let go of the id.
fn cut_by_hand(
    b: &Receiver,
    sender: &Sender,
    id: TransferId,
    items: Vec<OfferItem>,
    whole: &[&[u8]],
    partly: &[u8],
) {
    block_on(async {
        let (mut stream, ..) = connect_and_offer(b, sender, id, items).await?;
        for data in whole {
            stream_file(&mut stream, data).await?;
        }
        if !partly.is_empty() {
            let chunk = Frame::FileChunk {
                data: partly.to_vec(),
            };
            wire::write_frame(&mut stream, &chunk).await?;
        }
        anyhow::Ok(())
    })
    .unwrap();
    let transfer = b.transfer_folder(id);
    wait_for("the receiver to settle", || {
        (0..whole.len()).all(|index| !transfer.join(format!("{index}.part")).exists())
            && (partly.is_empty()
                || fs::metadata(transfer.join(format!("{}.part", whole.len())))
                    .is_ok_and(|m| m.len() == partly.len() as u64))
    });
    // Time for the receiver to finish with the lost line. Tests that strip the manifest read it after.
    thread::sleep(Duration::from_millis(200));
}

/// Removes every landed line, as a crash before the flush would have left it.
fn strip_landed_lines(b: &Receiver, id: TransferId) {
    let path = b.manifest_path(id);
    let text = fs::read_to_string(&path).unwrap();
    let header = text.split_inclusive('\n').next().unwrap();
    fs::write(&path, header).unwrap();
}

fn all_files_landed_once(tree: &BTreeMap<String, Option<Vec<u8>>>, expected: &[(&str, &[u8])]) {
    let files: BTreeMap<&str, &[u8]> = tree
        .iter()
        .filter_map(|(name, data)| data.as_ref().map(|data| (name.as_str(), data.as_slice())))
        .collect();
    let expected: BTreeMap<&str, &[u8]> = expected.iter().copied().collect();
    assert_eq!(files, expected);
}

// The five named by the plan.

#[test]
fn cut_transfer_resumes_and_hash_matches() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let total = 2 * 1024 * MIB;
    let src = sender.path("big.bin");
    write_sparse_random(&src, total);
    let plan = send::plan(std::slice::from_ref(&src))?;
    let proxy = Proxy::to(b.addr());

    proxy.cut_after(total * 60 / 100);
    assert_eq!(sender.send(proxy.addr, &plan)?, Outcome::Interrupted);
    assert!(proxy.was_cut.load(Ordering::SeqCst));
    assert!(!b.inbox.join("big.bin").exists());

    proxy.no_more_cuts();
    proxy.take_forwarded();
    assert_eq!(sender.send_until_settled(proxy.addr, &plan)?, Outcome::Done);
    let bytes_resent = proxy.take_forwarded();

    assert!(
        bytes_resent < total * 45 / 100,
        "resent {bytes_resent} of {total}"
    );
    let received = b.inbox.join("big.bin");
    assert_eq!(blake3_of(&received), blake3_of(&src));
    assert_eq!(count_files(&b.inbox), 1, "nothing is left behind");
    assert_eq!(b.announced(), vec![received]);
    Ok(())
}

#[test]
fn changed_source_restarts_instead_of_mixing_versions() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let total = 16 * MIB;
    let mut contents = random_bytes(total);
    let src = sender.source("doc.bin", &contents);
    let id = new_id();
    let proxy = Proxy::to(b.addr());

    proxy.cut_after(total / 2);
    let plan = plan_with_id(std::slice::from_ref(&src), id);
    assert_eq!(sender.send(proxy.addr, &plan)?, Outcome::Interrupted);

    // Same name, same size, so the same offer. Only the start of the file is different now.
    contents[1000] ^= 0xFF;
    fs::write(&src, &contents)?;

    proxy.no_more_cuts();
    proxy.take_forwarded();
    let plan = plan_with_id(std::slice::from_ref(&src), id);
    assert_eq!(sender.send_until_settled(proxy.addr, &plan)?, Outcome::Done);

    assert!(
        proxy.take_forwarded() >= total,
        "the whole file goes again, from the beginning"
    );
    assert_eq!(fs::read(b.inbox.join("doc.bin"))?, contents);
    assert_eq!(count_files(&b.inbox), 1);
    Ok(())
}

#[test]
fn finished_items_are_not_resent_in_a_folder() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let one = random_bytes(4 * MIB);
    let two = random_bytes(4 * MIB);
    let three = random_bytes(4 * MIB);
    let four = random_bytes(4 * MIB);
    sender.source("Project/a-one.bin", &one);
    sender.source("Project/b-two.bin", &two);
    sender.source("Project/c-empty.txt", b"");
    sender.source("Project/d-three.bin", &three);
    sender.source("Project/inner/four.bin", &four);
    let loose = random_bytes(MIB);
    let plan = send::plan(&[sender.source("loose.bin", &loose), sender.path("Project")])?;
    let total = 17 * MIB;
    let proxy = Proxy::to(b.addr());

    // Into the third of the big ones. The loose file and the first two are whole by then.
    proxy.cut_after(11 * MIB);
    assert_eq!(sender.send(proxy.addr, &plan)?, Outcome::Interrupted);
    assert!(b.inbox.join("loose.bin").exists());
    assert!(
        !b.inbox.join("Project").exists(),
        "a folder only shows when whole"
    );
    // Once the receiver has seen the line go.
    let mut told = Vec::new();
    wait_for("the loose file to be told about", || {
        told.extend(b.announced());
        !told.is_empty()
    });
    assert_eq!(told, vec![b.inbox.join("loose.bin")]);

    proxy.no_more_cuts();
    proxy.take_forwarded();
    assert_eq!(sender.send_until_settled(proxy.addr, &plan)?, Outcome::Done);
    let resent = proxy.take_forwarded();

    assert!(resent < total / 2, "resent {resent} of {total}");
    all_files_landed_once(
        &tree_of(&b.inbox),
        &[
            ("loose.bin", &loose),
            ("Project/a-one.bin", &one),
            ("Project/b-two.bin", &two),
            ("Project/c-empty.txt", b""),
            ("Project/d-three.bin", &three),
            ("Project/inner/four.bin", &four),
        ],
    );
    assert_eq!(
        b.announced(),
        vec![b.inbox.join("Project")],
        "the loose file was told about the first time, and only then"
    );
    Ok(())
}

/// Starts a send, holds the line partway through a file, does `edit` to the source and lets go.
fn send_with_edit_partway(
    b: &Receiver,
    sender: &Sender,
    src: &Path,
    edit: impl FnOnce(),
) -> Result<Outcome> {
    let plan = send::plan(&[src.to_path_buf()])?;
    let proxy = Proxy::to(b.addr());
    proxy.hold_after(MIB);
    let outcome = thread::scope(|scope| {
        let sending = scope.spawn(|| sender.send(proxy.addr, &plan));
        proxy.wait_until_holding();
        edit();
        proxy.release();
        sending.join().unwrap()
    })?;
    // The receiver has been told to clear away what it holds. That takes it a moment.
    wait_for("the receiver to clear the partial files", || {
        count_files(&b.inbox) == 0
    });
    Ok(outcome)
}

#[test]
fn source_shrinks_mid_send_fails_cleanly() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let src = sender.source("shrinks.bin", &random_bytes(64 * MIB));

    let outcome = send_with_edit_partway(&b, &sender, &src, || {
        fs::OpenOptions::new()
            .write(true)
            .open(&src)
            .unwrap()
            .set_len(32 * MIB)
            .unwrap();
    })?;

    assert!(matches!(outcome, Outcome::Blocked(BlockReason::Changed)));
    assert_eq!(count_files(&b.inbox), 0);
    Ok(())
}

#[cfg(unix)]
#[test]
fn locked_or_unreadable_source_reports_failure() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let b = Receiver::start();
    let sender = Sender::of(&b);
    let src = sender.source("secret.bin", b"can't touch this");
    let plan = send::plan(std::slice::from_ref(&src))?;
    fs::set_permissions(&src, fs::Permissions::from_mode(0o000))?;

    let error = sender.send(b.addr(), &plan).unwrap_err();

    fs::set_permissions(&src, fs::Permissions::from_mode(0o600))?;
    assert!(format!("{error:#}").contains("secret.bin"), "{error:#}");
    wait_for("the receiver to clear the partial files", || {
        count_files(&b.inbox) == 0
    });
    Ok(())
}

#[cfg(windows)]
#[test]
fn locked_or_unreadable_source_reports_failure() -> Result<()> {
    use std::os::windows::fs::OpenOptionsExt;

    let b = Receiver::start();
    let sender = Sender::of(&b);
    let src = sender.source("secret.bin", b"can't touch this");
    let plan = send::plan(std::slice::from_ref(&src))?;
    // Nothing else may open it while this is held.
    let lock = fs::OpenOptions::new().read(true).share_mode(0).open(&src)?;

    let error = sender.send(b.addr(), &plan).unwrap_err();

    drop(lock);
    assert!(format!("{error:#}").contains("secret.bin"), "{error:#}");
    wait_for("the receiver to clear the partial files", || {
        count_files(&b.inbox) == 0
    });
    Ok(())
}

// Carried from earlier reviews.

#[test]
fn same_size_edit_during_send_is_not_reported_as_sent() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let total = 64 * MIB;
    let src = sender.source("edited.bin", &random_bytes(total));

    let outcome = send_with_edit_partway(&b, &sender, &src, || {
        // Far past anything read so far. The hash of what is read would be perfectly valid.
        let mut file = fs::OpenOptions::new().write(true).open(&src).unwrap();
        file.seek(SeekFrom::Start(total - 1024)).unwrap();
        file.write_all(&[0xAA; 1024]).unwrap();
    })?;

    assert_eq!(outcome, Outcome::Blocked(BlockReason::Changed));
    assert_eq!(fs::metadata(&src)?.len(), total, "the size never changed");
    assert_eq!(count_files(&b.inbox), 0);
    Ok(())
}

#[test]
fn a_file_saved_over_during_send_is_not_reported_as_sent() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let total = 64 * MIB;
    let src = sender.source("saved.bin", &random_bytes(total));
    let new_version = sender.source("saved.new", &random_bytes(total));

    // Most programs save this way, and the send's open handle still reads the old file.
    let outcome = send_with_edit_partway(&b, &sender, &src, || {
        fs::rename(&new_version, &src).unwrap();
    })?;

    assert_eq!(outcome, Outcome::Blocked(BlockReason::Changed));
    Ok(())
}

#[test]
fn a_source_gone_before_it_is_sent_is_blocked_as_missing() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let src = sender.source("gone.txt", b"here for now");
    let plan = send::plan(std::slice::from_ref(&src))?;
    fs::remove_file(&src)?;

    let outcome = sender.send(b.addr(), &plan)?;

    assert_eq!(outcome, Outcome::Blocked(BlockReason::Missing));
    wait_for("the receiver to clear the partial files", || {
        count_files(&b.inbox) == 0
    });
    Ok(())
}

#[test]
fn a_landed_file_whose_source_changed_since_the_plan_is_not_reported_as_sent() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let first = sender.source("Project/a.bin", &random_bytes(2 * MIB));
    sender.source("Project/b.bin", &random_bytes(8 * MIB));
    let plan = send::plan(&[sender.path("Project")])?;
    let proxy = Proxy::to(b.addr());
    proxy.cut_after(4 * MIB);
    assert_eq!(sender.send(proxy.addr, &plan)?, Outcome::Interrupted);

    thread::sleep(Duration::from_millis(20));
    fs::write(&first, random_bytes(2 * MIB))?;

    proxy.no_more_cuts();
    let outcome = sender.send_until_settled(proxy.addr, &plan)?;
    assert_eq!(outcome, Outcome::Blocked(BlockReason::Changed));
    assert!(!b.inbox.join("Project").exists());
    Ok(())
}

#[test]
fn a_cut_mid_stream_leaves_no_final_name_and_reports_interrupted() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let src = sender.source("cut.bin", &random_bytes(8 * MIB));
    let plan = send::plan(std::slice::from_ref(&src))?;
    let proxy = Proxy::to(b.addr());

    proxy.cut_after(3 * MIB);
    let outcome = sender.send(proxy.addr, &plan)?;

    assert_eq!(outcome, Outcome::Interrupted);
    assert!(!b.inbox.join("cut.bin").exists());
    let part = b.transfer_folder(plan.transfer_id).join("0.part");
    wait_for("what arrived to be kept", || {
        fs::metadata(&part).is_ok_and(|m| m.len() >= 2 * MIB)
    });
    assert!(b.announced().is_empty());
    Ok(())
}

#[test]
fn a_flipped_byte_fails_the_connection_with_no_final_name() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let contents = random_bytes(8 * MIB);
    let src = sender.source("tampered.bin", &contents);
    let plan = send::plan(std::slice::from_ref(&src))?;
    let proxy = Proxy::to(b.addr());

    proxy.flip_at(2 * MIB);
    let outcome = sender.send(proxy.addr, &plan);

    assert!(!matches!(outcome, Ok(Outcome::Done)), "{outcome:?}");
    assert!(!b.inbox.join("tampered.bin").exists());
    assert!(b.announced().is_empty());

    // Nothing that failed its check reached the disk, so what is kept can be built on.
    proxy.flip_at(NEVER);
    assert_eq!(sender.send_until_settled(proxy.addr, &plan)?, Outcome::Done);
    assert_eq!(fs::read(b.inbox.join("tampered.bin"))?, contents);
    Ok(())
}

#[test]
fn a_message_that_makes_no_sense_fails_the_transfer_rather_than_keeping_it() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let id = new_id();

    let failure = block_on(async {
        let (mut stream, ..) = connect_and_offer(&b, &sender, id, vec![file("x.bin", 8)]).await?;
        let chunk = Frame::FileChunk { data: vec![7; 4] };
        wire::write_frame(&mut stream, &chunk).await?;
        // Encrypted and authentic, and no frame at all.
        stream.send(&[0xFF, 0xFF, 0xFF, 0xFF]).await?;
        verdict(&mut stream).await
    })?;

    assert!(failure.is_some(), "the other computer hears why");
    wait_for("the partial files to go", || count_files(&b.inbox) == 0);
    Ok(())
}

#[test]
fn a_cut_off_last_manifest_line_does_not_spoil_the_next_one() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let id = new_id();
    let items = || vec![file("one.txt", 3), file("two.txt", 3), file("three.txt", 3)];
    cut_by_hand(&b, &sender, id, items(), &[b"one"], b"t");

    // A crash in the middle of adding a line.
    let manifest = b.manifest_path(id);
    let mut appending = fs::OpenOptions::new().append(true).open(&manifest)?;
    appending.write_all(br#"{"file":{"index":1,"pa"#)?;
    drop(appending);

    block_on(async {
        let (mut stream, points, landed) = connect_and_offer(&b, &sender, id, items()).await?;
        assert_eq!(landed, vec![0]);
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].index, 1);
        assert_eq!(points[0].have_bytes, 1);
        assert_eq!(points[0].prefix_hash, *blake3::hash(b"t").as_bytes());

        // Gone before anything is added, so the next line stands on its own.
        let text = fs::read_to_string(&manifest)?;
        assert!(text.ends_with('\n'), "{text}");
        assert!(!text.contains("\"pa\""), "{text}");

        wire::write_frame(&mut stream, &Frame::ResumeFrom { from: 1 }).await?;
        let chunk = Frame::FileChunk {
            data: b"wo".to_vec(),
        };
        wire::write_frame(&mut stream, &chunk).await?;
        let hash = *blake3::hash(b"two").as_bytes();
        wire::write_frame(&mut stream, &Frame::FileEnd { hash }).await?;
        anyhow::Ok(())
    })?;

    wait_for("the next line to reach the disk", || {
        fs::read_to_string(&manifest)
            .is_ok_and(|text| text.lines().any(|line| line.contains(r#""index":1"#)))
    });
    for line in fs::read_to_string(&manifest)?.lines() {
        let parsed: serde_json::Value = serde_json::from_str(line)?;
        assert!(parsed.is_object());
    }
    assert_eq!(fs::read(b.inbox.join("two.txt"))?, b"two");
    Ok(())
}

#[test]
fn a_rename_with_no_line_is_not_landed_twice_on_a_disk_without_links() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let one = sender.source("Project/a.txt", b"first file");
    sender.source("Project/b.txt", b"second file");
    let id = new_id();
    let plan = plan_with_id(&[sender.path("Project")], id);
    let items = plan.items.iter().map(|item| item.offer.clone()).collect();
    cut_by_hand(&b, &sender, id, items, &[b"first file"], b"sec");
    assert_eq!(fs::read(&one)?, b"first file");

    // Just what a crash leaves on such a disk: the file moved to its final name, with no second
    // name left behind and no line written.
    strip_landed_lines(&b, id);
    assert!(!b.transfer_folder(id).join("0.part").exists());

    assert_eq!(sender.send_until_settled(b.addr(), &plan)?, Outcome::Done);

    all_files_landed_once(
        &tree_of(&b.inbox),
        &[
            ("Project/a.txt", b"first file"),
            ("Project/b.txt", b"second file"),
        ],
    );
    Ok(())
}

#[test]
fn two_files_with_the_same_contents_each_keep_their_own_landing() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let id = new_id();
    // The same contents under the same name in a folder. A disk that ignores case makes these
    // two names one, so one becomes `A (2).txt`.
    let items = vec![
        folder("Pair"),
        file("Pair/a.txt", 4),
        file("Pair/A.txt", 4),
        file("Pair/z.txt", 1),
    ];
    cut_by_hand(&b, &sender, id, items.clone(), &[b"same", b"same"], b"");
    strip_landed_lines(&b, id);

    let failure = block_on(async {
        let (mut stream, points, landed) = connect_and_offer(&b, &sender, id, items).await?;
        assert!(points.is_empty() && landed.is_empty());
        stream_file(&mut stream, b"same").await?;
        stream_file(&mut stream, b"same").await?;
        stream_file(&mut stream, b"z").await?;
        verdict(&mut stream).await
    })?;

    assert_eq!(failure, None);
    assert_eq!(count_files(&b.inbox), 3, "two of the same and the last");
    Ok(())
}

#[test]
fn a_same_named_file_with_other_contents_is_kept_beside_it_all_the_same() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let src = sender.source("a.txt", b"mine");
    let id = new_id();
    let plan = plan_with_id(std::slice::from_ref(&src), id);
    cut_by_hand(&b, &sender, id, vec![file("a.txt", 4)], &[], b"m");
    // No trace of the partial file, so the check for a lost landing runs, and finds no match.
    fs::remove_file(b.transfer_folder(id).join("0.part"))?;
    fs::write(b.inbox.join("a.txt"), b"HERS")?;

    assert_eq!(sender.send_until_settled(b.addr(), &plan)?, Outcome::Done);

    assert_eq!(fs::read(b.inbox.join("a.txt"))?, b"HERS");
    assert_eq!(fs::read(b.inbox.join("a (2).txt"))?, b"mine");
    Ok(())
}

#[test]
fn a_second_name_with_no_line_counts_as_landed_and_is_never_written_to() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let id = new_id();
    let items = vec![file("done.txt", 4), file("next.txt", 4)];
    cut_by_hand(&b, &sender, id, items.clone(), &[b"done"], b"ne");

    // The line never made it, and the file still has both its names.
    strip_landed_lines(&b, id);
    let part = b.transfer_folder(id).join("0.part");
    fs::hard_link(b.inbox.join("done.txt"), &part)?;

    block_on(async {
        let (mut stream, points, landed) = connect_and_offer(&b, &sender, id, items).await?;
        assert_eq!(landed, vec![0]);
        assert_eq!(points.iter().map(|p| p.index).collect::<Vec<_>>(), vec![1]);
        wire::write_frame(&mut stream, &Frame::ResumeFrom { from: 2 }).await?;
        let chunk = Frame::FileChunk {
            data: b"xt".to_vec(),
        };
        wire::write_frame(&mut stream, &chunk).await?;
        let hash = *blake3::hash(b"next").as_bytes();
        wire::write_frame(&mut stream, &Frame::FileEnd { hash }).await?;
        assert_eq!(verdict(&mut stream).await?, None);
        anyhow::Ok(())
    })?;

    all_files_landed_once(
        &tree_of(&b.inbox),
        &[("done.txt", b"done"), ("next.txt", b"next")],
    );
    Ok(())
}

#[test]
fn a_landed_line_whose_final_name_was_lost_brings_the_file_back() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    sender.source("Project/a.txt", b"first file");
    sender.source("Project/b.txt", b"second file");
    let id = new_id();
    let plan = plan_with_id(&[sender.path("Project")], id);
    let items = plan.items.iter().map(|item| item.offer.clone()).collect();
    cut_by_hand(&b, &sender, id, items, &[b"first file"], b"sec");

    // What a power cut can leave: the line survived and the name it speaks of did not. The data is
    // still there under the partial file's own name.
    let transfer = b.transfer_folder(id);
    let final_name = transfer.join("tree").join("0").join("a.txt");
    fs::hard_link(&final_name, transfer.join("0.part"))?;
    fs::remove_file(&final_name)?;
    assert!(fs::read_to_string(b.manifest_path(id))?.contains(r#""index":0"#));

    assert_eq!(sender.send_until_settled(b.addr(), &plan)?, Outcome::Done);

    all_files_landed_once(
        &tree_of(&b.inbox),
        &[
            ("Project/a.txt", b"first file"),
            ("Project/b.txt", b"second file"),
        ],
    );
    Ok(())
}

#[test]
fn a_folder_missing_from_tree_that_never_arrived_is_not_reported_as_landed() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let id = new_id();
    let items = vec![
        folder("Reports"),
        file("Reports/one.txt", 3),
        file("Reports/two.txt", 3),
    ];
    cut_by_hand(&b, &sender, id, items.clone(), &[b"one"], b"t");

    // A half-finished delete: the manifest is there, and the folder and every line about it are not.
    strip_landed_lines(&b, id);
    let transfer = b.transfer_folder(id);
    fs::remove_dir_all(transfer.join("tree").join("0"))?;
    fs::remove_file(transfer.join("1.part"))?;
    assert!(!b.inbox.join("Reports").exists());

    let failure = block_on(async {
        let (mut stream, points, landed) = connect_and_offer(&b, &sender, id, items).await?;
        assert!(points.is_empty(), "{points:?}");
        assert!(landed.is_empty(), "{landed:?}");
        stream_file(&mut stream, b"one").await?;
        stream_file(&mut stream, b"two").await?;
        verdict(&mut stream).await
    })?;

    assert_eq!(failure, None);
    all_files_landed_once(
        &tree_of(&b.inbox),
        &[("Reports/one.txt", b"one"), ("Reports/two.txt", b"two")],
    );
    Ok(())
}

#[test]
fn a_folder_that_left_tree_with_no_line_counts_as_landed() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let id = new_id();
    let items = vec![
        folder("Reports"),
        file("Reports/one.txt", 3),
        file("last.txt", 4),
    ];
    cut_by_hand(&b, &sender, id, items.clone(), &[b"one"], b"la");
    assert!(b.inbox.join("Reports").join("one.txt").exists());

    // The folder moved, the lines never made it.
    strip_landed_lines(&b, id);

    block_on(async {
        let (mut stream, points, landed) = connect_and_offer(&b, &sender, id, items).await?;
        assert_eq!(landed, vec![0]);
        assert_eq!(points.iter().map(|p| p.index).collect::<Vec<_>>(), vec![1]);
        wire::write_frame(&mut stream, &Frame::ResumeFrom { from: 2 }).await?;
        let chunk = Frame::FileChunk {
            data: b"st".to_vec(),
        };
        wire::write_frame(&mut stream, &chunk).await?;
        let hash = *blake3::hash(b"last").as_bytes();
        wire::write_frame(&mut stream, &Frame::FileEnd { hash }).await?;
        assert_eq!(verdict(&mut stream).await?, None);
        anyhow::Ok(())
    })?;

    all_files_landed_once(
        &tree_of(&b.inbox),
        &[("Reports/one.txt", b"one"), ("last.txt", b"last")],
    );
    Ok(())
}

// Rulings.

#[test]
fn a_different_offer_under_the_same_id_is_a_new_transfer_and_is_reported() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let id = new_id();
    cut_by_hand(
        &b,
        &sender,
        id,
        vec![file("old.txt", 8), file("other.txt", 8)],
        &[],
        b"old!",
    );

    // Only the size differs. Nothing of what arrived for the first offer may be used.
    let src = sender.source("old.txt", b"a new version");
    let plan = plan_with_id(std::slice::from_ref(&src), id);
    assert_eq!(sender.send_until_settled(b.addr(), &plan)?, Outcome::Done);

    assert_eq!(fs::read(b.inbox.join("old.txt"))?, b"a new version");
    assert_eq!(count_files(&b.inbox), 1);
    let mut told = false;
    while let Ok(event) = b.events.try_recv() {
        told |= event == Event::OfferChanged { from: sender.id() };
    }
    assert!(told, "the change is reported");
    Ok(())
}

#[test]
fn the_same_id_from_another_computer_gets_nothing_and_harms_nothing() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let other = Sender::of(&b);
    let id = new_id();
    let items = vec![file("mine.txt", 8)];
    cut_by_hand(&b, &sender, id, items.clone(), &[], b"mine");

    let src = other.source("mine.txt", b"12345678");
    let plan = plan_with_id(std::slice::from_ref(&src), id);
    let error = other.send(b.addr(), &plan).unwrap_err();

    assert!(format!("{error:#}").contains("Refused"), "{error:#}");
    let part = b.transfer_folder(id).join("0.part");
    assert_eq!(fs::read(&part)?, b"mine", "what arrived is still there");
    assert_eq!(
        count_files(&b.inbox),
        2,
        "its partial file and its manifest"
    );
    Ok(())
}

/// A computer that says what it likes in reply to an offer, and then reads what comes back.
fn answer_offer_with(
    sender: &Sender,
    plan: &SendPlan,
    reply: OfferReply,
) -> (Result<Outcome>, Vec<Frame>) {
    let listening = Sender::new();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let frames = Arc::new(Mutex::new(Vec::new()));
    let heard = frames.clone();
    let serving = thread::spawn(move || {
        block_on(async {
            let listener = tokio::net::TcpListener::from_std(listener)?;
            let (tcp, _) = listener.accept().await?;
            let (mut stream, _) = secure::accept(tcp, &listening.identity).await?;
            wire::read_frame(&mut stream).await?;
            let hello = Frame::Hello {
                version: PROTOCOL_VERSION,
            };
            wire::write_frame(&mut stream, &hello).await?;
            wire::read_frame(&mut stream).await?;
            wire::write_frame(&mut stream, &Frame::OfferReply(reply)).await?;
            while let Ok(frame) = wire::read_frame(&mut stream).await {
                let last = matches!(frame, Frame::FileEnd { .. });
                heard.lock().unwrap().push(frame);
                if last {
                    let done = Frame::Complete { failure: None };
                    wire::write_frame(&mut stream, &done).await?;
                }
            }
            anyhow::Ok(())
        })
    });
    let outcome = sender.send(addr, plan);
    serving.join().unwrap().unwrap();
    let frames = frames.lock().unwrap().clone();
    (outcome, frames)
}

#[test]
fn resume_points_that_cannot_be_are_refused_before_any_data() -> Result<()> {
    let sender = Sender::new();
    let src = sender.source("a.bin", &[9u8; 1000]);
    let plan = send::plan(std::slice::from_ref(&src))?;
    let point = |index, have_bytes| ResumePoint {
        index,
        have_bytes,
        prefix_hash: [0; 32],
    };
    let accept = |resume, landed| OfferReply::Accept {
        resume,
        landed,
        more: false,
    };
    let impossible = [
        accept(vec![point(1, 10)], vec![]),
        accept(vec![point(u64::MAX, 10)], vec![]),
        accept(vec![point(0, 1001)], vec![]),
        accept(vec![point(0, u64::MAX)], vec![]),
        accept(vec![], vec![1]),
        accept(vec![point(0, 10)], vec![0]),
        accept(vec![point(0, 10), point(0, 20)], vec![]),
        accept(vec![], vec![0, 0]),
    ];
    for reply in impossible {
        let shown = format!("{reply:?}");
        let (outcome, frames) = answer_offer_with(&sender, &plan, reply);
        assert!(outcome.is_err(), "{shown}: {outcome:?}");
        let data = frames
            .iter()
            .filter(|frame| matches!(frame, Frame::FileChunk { .. } | Frame::FileEnd { .. }));
        assert_eq!(data.count(), 0, "{shown}");
    }
    Ok(())
}

#[test]
fn a_wrong_hash_from_the_receiver_only_restarts_the_file() -> Result<()> {
    let sender = Sender::new();
    let contents = random_bytes(200_000);
    let src = sender.source("a.bin", &contents);
    let plan = send::plan(std::slice::from_ref(&src))?;
    let reply = OfferReply::Accept {
        resume: vec![ResumePoint {
            index: 0,
            have_bytes: 100_000,
            prefix_hash: [0; 32],
        }],
        landed: vec![],
        more: false,
    };

    let (outcome, frames) = answer_offer_with(&sender, &plan, reply);

    assert_eq!(outcome?, Outcome::Done);
    assert_eq!(frames[0], Frame::ResumeFrom { from: 0 });
    let mut data = Vec::new();
    let mut hash = None;
    for frame in &frames[1..] {
        match frame {
            Frame::FileChunk { data: chunk } => data.extend_from_slice(chunk),
            Frame::FileEnd { hash: end } => hash = Some(*end),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(data, contents);
    assert_eq!(hash, Some(*blake3::hash(&contents).as_bytes()));
    Ok(())
}

#[test]
fn a_right_hash_sends_only_the_rest_and_the_final_hash_covers_all_of_it() -> Result<()> {
    let sender = Sender::new();
    let contents = random_bytes(200_000);
    let src = sender.source("a.bin", &contents);
    let plan = send::plan(std::slice::from_ref(&src))?;
    let reply = OfferReply::Accept {
        resume: vec![ResumePoint {
            index: 0,
            have_bytes: 150_000,
            prefix_hash: *blake3::hash(&contents[..150_000]).as_bytes(),
        }],
        landed: vec![],
        more: false,
    };

    let (outcome, frames) = answer_offer_with(&sender, &plan, reply);

    assert_eq!(outcome?, Outcome::Done);
    assert_eq!(frames[0], Frame::ResumeFrom { from: 150_000 });
    let mut data = Vec::new();
    let mut hash = None;
    for frame in &frames[1..] {
        match frame {
            Frame::FileChunk { data: chunk } => data.extend_from_slice(chunk),
            Frame::FileEnd { hash: end } => hash = Some(*end),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(data, &contents[150_000..]);
    assert_eq!(hash, Some(*blake3::hash(&contents).as_bytes()));
    Ok(())
}

/// Sparse on a Mac and quick to make. Takes long enough to hash to see a keep-alive go by.
#[cfg(target_os = "macos")]
#[test]
fn the_sender_keeps_talking_while_it_hashes_a_long_prefix() -> Result<()> {
    let sender = Sender::new();
    let src = sender.path("huge.bin");
    let size = 64 * 1024 * MIB;
    fs::File::create(&src)?.set_len(size)?;
    let plan = send::plan(std::slice::from_ref(&src))?;

    // Reads only the first frames: seeing a keep-alive before the answer is the whole point.
    let listening = Sender::new();
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let addr = listener.local_addr()?;
    listener.set_nonblocking(true)?;
    let server = thread::spawn(move || {
        block_on(async {
            let listener = tokio::net::TcpListener::from_std(listener)?;
            let (tcp, _) = listener.accept().await?;
            let (mut stream, _) = secure::accept(tcp, &listening.identity).await?;
            wire::read_frame(&mut stream).await?;
            let hello = Frame::Hello {
                version: PROTOCOL_VERSION,
            };
            wire::write_frame(&mut stream, &hello).await?;
            wire::read_frame(&mut stream).await?;
            let reply = OfferReply::Accept {
                resume: vec![ResumePoint {
                    index: 0,
                    have_bytes: size,
                    prefix_hash: [0; 32],
                }],
                landed: vec![],
                more: false,
            };
            wire::write_frame(&mut stream, &Frame::OfferReply(reply)).await?;
            let first = wire::read_frame(&mut stream).await?;
            anyhow::Ok(first)
        })
    });
    // The line drops once the keep-alive has been seen, and the send then notices. The hashing is
    // left to run out by itself: this file would take a while.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let _ = runtime.block_on(async {
        let mut stream = secure::connect(addr, &sender.identity).await?;
        send::run(&mut stream, &plan, true).await
    });
    runtime.shutdown_background();
    assert_eq!(server.join().unwrap()?, Frame::StillWorking);
    Ok(())
}

#[test]
fn the_receiver_listens_through_a_senders_keep_alive_and_checks_where_it_resumes() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let id = new_id();
    let items = vec![file("a.txt", 4)];
    cut_by_hand(&b, &sender, id, items.clone(), &[], b"ab");

    let failure = block_on(async {
        let (mut stream, ..) = connect_and_offer(&b, &sender, id, items.clone()).await?;
        wire::write_frame(&mut stream, &Frame::StillWorking).await?;
        // Neither where it stopped nor the beginning.
        wire::write_frame(&mut stream, &Frame::ResumeFrom { from: 1 }).await?;
        verdict(&mut stream).await
    })?;
    assert!(failure.is_some());

    // A clean start works as well, and it doesn't build on what was there.
    let id = new_id();
    cut_by_hand(&b, &sender, id, items.clone(), &[], b"ab");
    let failure = block_on(async {
        let (mut stream, ..) = connect_and_offer(&b, &sender, id, items.clone()).await?;
        wire::write_frame(&mut stream, &Frame::ResumeFrom { from: 0 }).await?;
        stream_file(&mut stream, b"abcd").await?;
        verdict(&mut stream).await
    })?;
    assert_eq!(failure, None);
    assert_eq!(fs::read(b.inbox.join("a.txt"))?, b"abcd");
    Ok(())
}

#[test]
fn a_lost_final_answer_does_not_land_everything_twice() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let src = sender.source("once.txt", b"only once");
    let plan = send::plan(std::slice::from_ref(&src))?;

    // Every byte goes, and the sender is gone before the verdict can reach it.
    block_on(async {
        let items = plan.items.iter().map(|item| item.offer.clone()).collect();
        let (mut stream, ..) = connect_and_offer(&b, &sender, plan.transfer_id, items).await?;
        stream_file(&mut stream, b"only once").await?;
        anyhow::Ok(())
    })?;
    wait_for("the receiver to finish", || {
        b.inbox.join("once.txt").exists() && count_files(&b.inbox) == 1
    });
    thread::sleep(Duration::from_millis(100));
    assert_eq!(b.announced(), vec![b.inbox.join("once.txt")]);

    assert_eq!(sender.send_until_settled(b.addr(), &plan)?, Outcome::Done);

    assert_eq!(count_files(&b.inbox), 1, "no second copy");
    assert!(b.announced().is_empty(), "no second announcement");
    Ok(())
}

#[test]
fn a_second_connection_while_the_first_still_runs_is_told_to_come_back() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let src = sender.source("slow.txt", b"12345678");
    let plan = send::plan(std::slice::from_ref(&src))?;
    let items: Vec<OfferItem> = plan.items.iter().map(|item| item.offer.clone()).collect();

    block_on(async {
        let (_first, ..) = connect_and_offer(&b, &sender, plan.transfer_id, items).await?;
        // The first hasn't gone away, so this one must not cut in on it, and isn't a failure.
        let mut second = secure::connect(b.addr(), &sender.identity).await?;
        let outcome = send::run(&mut second, &plan, true).await?;
        assert_eq!(outcome, Outcome::Interrupted);
        anyhow::Ok(())
    })?;

    assert_eq!(sender.send_until_settled(b.addr(), &plan)?, Outcome::Done);
    assert_eq!(fs::read(b.inbox.join("slow.txt"))?, b"12345678");
    Ok(())
}

#[test]
fn without_resume_a_partly_there_file_goes_from_the_beginning() -> Result<()> {
    let b = Receiver::start();
    let sender = Sender::of(&b);
    let total = 8 * MIB;
    let contents = random_bytes(total);
    let src = sender.source("again.bin", &contents);
    let plan = send::plan(std::slice::from_ref(&src))?;
    let proxy = Proxy::to(b.addr());
    proxy.cut_after(total / 2);
    assert_eq!(sender.send(proxy.addr, &plan)?, Outcome::Interrupted);
    proxy.no_more_cuts();
    thread::sleep(Duration::from_millis(200));
    proxy.take_forwarded();

    let outcome = block_on(async {
        let mut stream = secure::connect(proxy.addr, &sender.identity).await?;
        send::run(&mut stream, &plan, false).await
    })?;

    assert_eq!(outcome, Outcome::Done);
    assert!(proxy.take_forwarded() >= total);
    assert_eq!(fs::read(b.inbox.join("again.bin"))?, contents);
    Ok(())
}

/// A real exFAT disk: no hard links, and small enough that only what is still missing can fit.
#[cfg(target_os = "macos")]
#[test]
fn resume_on_a_disk_without_links_only_needs_room_for_what_is_missing() -> Result<()> {
    use std::process::Command;

    struct Disk {
        mount: PathBuf,
        _dir: TempDir,
    }
    impl Drop for Disk {
        fn drop(&mut self) {
            let _ = Command::new("hdiutil")
                .args(["detach", "-quiet", "-force"])
                .arg(&self.mount)
                .status();
        }
    }
    let dir = TempDir::new()?;
    let image = dir.path().join("disk.dmg");
    let mount = dir.path().join("mounted");
    let made = Command::new("hdiutil")
        .args(["create", "-quiet", "-size", "32m", "-fs", "ExFAT"])
        .args(["-volname", "NEARBYTEST"])
        .arg(&image)
        .status()?;
    assert!(made.success(), "could not make an exFAT image");
    let attached = Command::new("hdiutil")
        .args(["attach", "-quiet", "-nobrowse", "-mountpoint"])
        .arg(&mount)
        .arg(&image)
        .status()?;
    assert!(attached.success(), "could not mount the exFAT image");
    let disk = Disk { mount, _dir: dir };

    let inbox = disk.mount.join("inbox");
    fs::create_dir(&inbox)?;
    let b = Receiver::start_in(TempDir::new()?, inbox.clone());
    let sender = Sender::of(&b);
    let done = random_bytes(4 * MIB);
    let total = 20 * MIB;
    let contents = random_bytes(total);
    sender.source("Folder/a.bin", &done);
    sender.source("Folder/b.bin", &contents);
    let plan = send::plan(&[sender.path("Folder")])?;
    let proxy = Proxy::to(b.addr());

    proxy.cut_after(4 * MIB + total * 3 / 4);
    assert_eq!(sender.send(proxy.addr, &plan)?, Outcome::Interrupted);

    // About 8 MiB free now, and the whole offer is 24.
    proxy.no_more_cuts();
    proxy.take_forwarded();
    assert_eq!(sender.send_until_settled(proxy.addr, &plan)?, Outcome::Done);

    assert!(proxy.take_forwarded() < total / 2);
    assert_eq!(fs::read(inbox.join("Folder").join("a.bin"))?, done);
    assert_eq!(fs::read(inbox.join("Folder").join("b.bin"))?, contents);
    Ok(())
}
