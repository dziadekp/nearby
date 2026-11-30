//! Task 5: what arrives from another computer is hostile until proven otherwise. Real engines on
//! real sockets for real folder trees, and a raw wire client for what no honest sender would say.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use nearby_core::names::safe_relative_path;
use nearby_core::secure::{self, SecureStream};
#[cfg(unix)]
use nearby_core::transfer::receive::{not_offered, rename_by_reservation};
use nearby_core::transfer::receive::{place_by_reservation, rename_no_overwrite};
use nearby_core::wire::{
    self, CHUNK_SIZE, Frame, ItemKind, MAX_OFFER_BYTES, MAX_OFFER_ITEMS, OfferItem, OfferReply,
    PROTOCOL_VERSION, TransferId,
};
use nearby_core::{
    Engine, EngineConfig, Event, EventSink, Identity, Peer, PeerId, SecretBackend, SendId, Store,
    SystemClock,
};
use tempfile::TempDir;

/// Only ever reached when something is broken. The 5000-file test really takes a while.
const WAIT: Duration = Duration::from_secs(240);
const PARTIAL: &str = ".nearby-partial";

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
    /// The inbox sits two folders down, so `../x` and `../../x` both land somewhere watched.
    fn start(name: &str) -> Node {
        let dir = TempDir::new().unwrap();
        let inbox = dir.path().join("sandbox").join("inbox");
        fs::create_dir_all(&inbox).unwrap();
        Node::start_in(name, dir, inbox)
    }

    fn start_in(name: &str, dir: TempDir, inbox: PathBuf) -> Node {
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

    fn outcome(&self, send_id: SendId) -> std::result::Result<PeerId, String> {
        let mut last_progress = None;
        loop {
            let event = self.events.recv_timeout(WAIT).unwrap_or_else(|_| {
                // Names the state, so one failure on another computer says what went wrong.
                panic!(
                    "no event from the engine; last progress {last_progress:?}; waiting list {:?}",
                    self.engine.waiting()
                )
            });
            match event {
                Event::Progress { send_id: id, done, total } if id == send_id => {
                    last_progress = Some((done, total));
                }
                Event::Sent { send_id: id, peer } if id == send_id => return Ok(peer),
                Event::Failed {
                    send_id: id,
                    reason,
                } if id == send_id => return Err(reason),
                // Without this, a blocked send only shows up as a timeout minutes later.
                Event::Blocked { send_id: id, reason } if id == send_id => {
                    panic!("the send was blocked: {reason:?}")
                }
                _ => {}
            }
        }
    }

    /// Waits for the next report of items that arrived.
    fn received(&self, from: PeerId) -> Vec<PathBuf> {
        loop {
            match self
                .events
                .recv_timeout(WAIT)
                .expect("no event from the engine")
            {
                Event::ItemsReceived {
                    from: sender,
                    paths,
                } if sender == from => return paths,
                _ => {}
            }
        }
    }

    /// A folder for what this node is going to send.
    fn outgoing(&self) -> PathBuf {
        let folder = self.dir.path().join("outgoing");
        fs::create_dir_all(&folder).unwrap();
        folder
    }

    fn source(&self, name: &str, contents: &[u8]) -> PathBuf {
        let path = self.outgoing().join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }
}

fn paired() -> (Node, Node) {
    let (a, b) = (Node::start("a"), Node::start("b"));
    a.pin(b.id(), Some(b.addr()));
    b.pin(a.id(), None);
    (a, b)
}

/// A key that `b` trusts, for a client that speaks the wire by hand.
struct Client {
    identity: Identity,
    _dir: TempDir,
}

fn client_of(b: &Node) -> Client {
    let dir = TempDir::new().unwrap();
    let identity =
        Identity::load_or_create(&SecretBackend::FileForTests(dir.path().join("secrets"))).unwrap();
    b.pin(identity.id(), None);
    Client {
        identity,
        _dir: dir,
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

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

/// The answer to an offer of something this computer has never seen.
fn accepted() -> OfferReply {
    OfferReply::Accept {
        resume: Vec::new(),
        landed: Vec::new(),
        more: false,
    }
}

fn new_id() -> TransferId {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).unwrap();
    TransferId(id)
}

async fn hello(stream: &mut SecureStream) -> Result<()> {
    let greeting = Frame::Hello {
        version: PROTOCOL_VERSION,
    };
    wire::write_frame(stream, &greeting).await?;
    match wire::read_frame(stream).await? {
        Frame::Hello { .. } => Ok(()),
        _ => bail!("expected a greeting"),
    }
}

async fn offer(stream: &mut SecureStream, items: Vec<OfferItem>) -> Result<OfferReply> {
    offer_as(stream, new_id(), items).await
}

async fn offer_as(
    stream: &mut SecureStream,
    transfer_id: TransferId,
    items: Vec<OfferItem>,
) -> Result<OfferReply> {
    hello(stream).await?;
    let frame = Frame::Offer {
        transfer_id,
        items,
        more: false,
    };
    wire::write_frame(stream, &frame).await?;
    match wire::read_frame(stream).await? {
        Frame::OfferReply(reply) => Ok(reply),
        _ => bail!("expected an answer to the offer"),
    }
}

/// One file's data with no waiting for anything, the way every file travels.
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
            _ => bail!("expected a verdict"),
        }
    }
}

/// Offers `files` and sends them, all on one connection. Returns the receiver's verdict.
fn raw_send(b: &Node, client: &Client, files: &[(&str, &[u8])]) -> Result<Option<String>> {
    block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        let items = files
            .iter()
            .map(|(name, data)| file(name, data.len() as u64))
            .collect();
        match offer(&mut stream, items).await? {
            OfferReply::Accept { .. } => {}
            OfferReply::Refuse { reason } => bail!("refused: {reason}"),
            OfferReply::Busy => bail!("told to come back"),
        }
        for (_, data) in files {
            stream_file(&mut stream, data).await?;
        }
        verdict(&mut stream).await
    })
}

/// Every path under `root`, relative, leaving out the data folder the engine itself writes to.
fn everything_under(root: &Path, skip: &Path) -> BTreeSet<PathBuf> {
    let mut found = BTreeSet::new();
    let mut waiting = vec![root.to_path_buf()];
    while let Some(folder) = waiting.pop() {
        for entry in fs::read_dir(&folder).unwrap() {
            let path = entry.unwrap().path();
            if path == skip {
                continue;
            }
            if fs::symlink_metadata(&path).unwrap().is_dir() {
                waiting.push(path.clone());
            }
            found.insert(path);
        }
    }
    found
}

/// The received tree: relative path to the file's hash, or `None` for a folder. The partial
/// folder is left out.
fn tree_of(root: &Path) -> BTreeMap<String, Option<[u8; 32]>> {
    fn walk(folder: &Path, prefix: &str, tree: &mut BTreeMap<String, Option<[u8; 32]>>) {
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
                let hash = *blake3::hash(&fs::read(entry.path()).unwrap()).as_bytes();
                tree.insert(relative, Some(hash));
            }
        }
    }
    let mut tree = BTreeMap::new();
    walk(root, "", &mut tree);
    tree
}

fn saved_file_count(inbox: &Path) -> usize {
    tree_of(inbox)
        .values()
        .filter(|hash| hash.is_some())
        .count()
}

/// What is waiting in the partial folder.
fn partial_entries(inbox: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(inbox.join(PARTIAL)) else {
        return Vec::new();
    };
    entries
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

#[test]
fn crafted_names_cannot_escape_the_folder() {
    let b = Node::start("b");
    let client = client_of(&b);
    let data_folder = b.dir.path().join("data");
    let before = everything_under(b.dir.path(), &data_folder);

    for name in [
        "../x",
        "..\\x",
        "/etc/x",
        "C:\\x",
        "C:/x",
        "\\\\srv\\x",
        "a/../../x",
        "a\\..\\..\\x",
        "a\0b",
        ".",
        "..",
        "a/.",
        "a/..",
        "./a",
        "a//b",
        "a/",
        "",
    ] {
        // Says everything at once and doesn't wait for permission, the way a hostile sender would.
        let reply = block_on(async {
            let mut stream = secure::connect(b.addr(), &client.identity).await?;
            hello(&mut stream).await?;
            let offered = Frame::Offer {
                transfer_id: new_id(),
                items: vec![file(name, 4)],
                more: false,
            };
            wire::write_frame(&mut stream, &offered).await?;
            let _ = stream_file(&mut stream, b"evil").await;
            wire::read_frame(&mut stream).await
        });
        assert!(
            matches!(reply, Ok(Frame::OfferReply(OfferReply::Refuse { .. }))),
            "{name:?} was not refused: {reply:?}"
        );
        assert_eq!(
            everything_under(b.dir.path(), &data_folder),
            before,
            "{name:?} left something behind"
        );
    }
    assert!(!Path::new("/etc/x").exists());
}

#[test]
fn safe_relative_path_keeps_every_result_inside() {
    for (offered, expected) in [
        ("a/b.txt", "a/b.txt"),
        // Illegal on Windows, or a way to reach an alternate stream of a file.
        ("report: final?.pdf", "report_ final_.pdf"),
        ("file.txt:evil", "file.txt_evil"),
        ("a<b>c|d\"e*f", "a_b_c_d_e_f"),
        ("C:x", "C_x"),
        ("a\\b", "a_b"),
        // Dots and spaces at the end vanish on Windows.
        ("trailing.", "trailing"),
        ("trailing .. ", "trailing"),
        ("...", "_"),
        (".. ", "_"),
        ("   ", "_"),
        // A dot in the middle is only a dot.
        ("a..b", "a..b"),
        ("..hidden", "..hidden"),
        // Names Windows keeps for itself, in any case, with any extension.
        ("CON.txt", "_CON.txt"),
        ("con", "_con"),
        ("nul.tar.gz", "_nul.tar.gz"),
        ("COM1", "_COM1"),
        ("lpt9.log", "_lpt9.log"),
        ("Aux .txt", "_Aux .txt"),
        ("CON.", "_CON"),
        ("console.txt", "console.txt"),
        ("x/CON/y", "x/_CON/y"),
        // Never the name of this app's own working folder.
        (".nearby-partial", "_.nearby-partial"),
        (".NEARBY-PARTIAL/manifest", "_.NEARBY-PARTIAL/manifest"),
        // Characters that make a name look like something else on screen.
        ("invoice\u{202e}fdp.exe", "invoice_fdp.exe"),
        ("tab\tname\n", "tab_name_"),
        // Mac-style accents become one form.
        ("cafe\u{301}.txt", "caf\u{e9}.txt"),
    ] {
        let expected: PathBuf = expected.split('/').collect();
        assert_eq!(
            safe_relative_path(offered).unwrap(),
            expected,
            "{offered:?}"
        );
    }

    // Too long for any file system: shortened with its extension kept.
    let long = safe_relative_path(&format!("{}.pdf", "x".repeat(1000))).unwrap();
    let name = long.to_str().unwrap();
    assert!(name.len() <= 255 && name.ends_with("xx.pdf"), "{name}");
    let accents = safe_relative_path(&"\u{e9}".repeat(1000)).unwrap();
    assert!(accents.to_str().unwrap().len() <= 255);

    // Past any real tree, and past anything one frame could carry.
    assert!(safe_relative_path(&"a/".repeat(5000)).is_err());
    assert!(safe_relative_path(&vec!["a"; 1000].join("/")).is_err());
    assert!(safe_relative_path(&"a".repeat(70_000)).is_err());
}

#[test]
fn corrupted_bytes_never_get_a_final_name() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);

    let failure = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        let reply = offer(
            &mut stream,
            vec![
                file("good.txt", 4),
                file("broken.txt", 4),
                file("never.txt", 4),
            ],
        )
        .await?;
        assert_eq!(reply, accepted());
        stream_file(&mut stream, b"good").await?;
        let data = Frame::FileChunk {
            data: b"data".to_vec(),
        };
        wire::write_frame(&mut stream, &data).await?;
        let hash = *blake3::hash(b"other").as_bytes();
        wire::write_frame(&mut stream, &Frame::FileEnd { hash }).await?;
        verdict(&mut stream).await
    })?;

    assert!(failure.is_some(), "a bad hash must be reported");
    assert_eq!(fs::read(b.inbox.join("good.txt"))?, b"good");
    assert!(!b.inbox.join("broken.txt").exists());
    assert_eq!(saved_file_count(&b.inbox), 1);
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    Ok(())
}

#[test]
fn stream_cut_mid_file_leaves_no_final_name() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);
    let id = new_id();

    block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        let reply = offer_as(&mut stream, id, vec![file("cut.bin", 100_000)]).await?;
        assert_eq!(reply, accepted());
        let data = Frame::FileChunk {
            data: vec![7u8; 60_000],
        };
        wire::write_frame(&mut stream, &data).await?;
        anyhow::Ok(())
        // The socket really closes here, with the file unfinished.
    })?;

    // What has arrived stays out of sight, ready for a resume.
    let part = b.inbox.join(PARTIAL).join(id.to_string()).join("0.part");
    let end = Instant::now() + Duration::from_secs(10);
    while fs::metadata(&part).map_or(0, |m| m.len()) < 60_000 {
        assert!(
            Instant::now() < end,
            "the data never reached the partial file"
        );
        thread::sleep(Duration::from_millis(20));
    }
    thread::sleep(Duration::from_millis(200));
    assert!(!b.inbox.join("cut.bin").exists());
    assert_eq!(saved_file_count(&b.inbox), 0);
    assert!(
        b.inbox
            .join(PARTIAL)
            .join(id.to_string())
            .join("manifest")
            .exists()
    );

    // The name was never taken: the next send of it gets it.
    assert_eq!(raw_send(&b, &client, &[("cut.bin", b"whole")])?, None);
    assert_eq!(fs::read(b.inbox.join("cut.bin"))?, b"whole");
    Ok(())
}

#[test]
fn more_bytes_than_offered_fails_with_no_final_name() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);

    let failure = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        assert_eq!(
            offer(&mut stream, vec![file("big.txt", 3)]).await?,
            accepted()
        );
        stream_file(&mut stream, b"hello").await?;
        verdict(&mut stream).await
    })?;

    assert!(failure.is_some());
    assert_eq!(saved_file_count(&b.inbox), 0);
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    Ok(())
}

#[test]
fn fewer_bytes_than_offered_fails_with_no_final_name() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);

    let failure = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        assert_eq!(
            offer(&mut stream, vec![file("small.txt", 10)]).await?,
            accepted()
        );
        // The hash is right for what was sent, so only the count can catch it.
        stream_file(&mut stream, b"hello").await?;
        verdict(&mut stream).await
    })?;

    assert!(failure.is_some());
    assert_eq!(saved_file_count(&b.inbox), 0);
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    Ok(())
}

#[test]
fn name_clash_saves_as_2_and_keeps_the_old_file() -> Result<()> {
    let (a, b) = paired();
    fs::write(b.inbox.join("hello.txt"), b"old")?;
    fs::write(b.inbox.join("noextension"), b"old")?;
    let src = a.source("hello.txt", b"new");
    let bare = a.source("noextension", b"new");

    let send_id = a.engine.send_paths(&b.id(), vec![src.clone(), bare])?;
    assert_eq!(a.outcome(send_id), Ok(b.id()));
    let send_id = a.engine.send_paths(&b.id(), vec![src.clone()])?;
    assert_eq!(a.outcome(send_id), Ok(b.id()));

    assert_eq!(fs::read(b.inbox.join("hello.txt"))?, b"old");
    assert_eq!(fs::read(b.inbox.join("hello (2).txt"))?, b"new");
    assert_eq!(fs::read(b.inbox.join("hello (3).txt"))?, b"new");
    assert_eq!(fs::read(b.inbox.join("noextension"))?, b"old");
    assert_eq!(fs::read(b.inbox.join("noextension (2)"))?, b"new");
    assert_eq!(saved_file_count(&b.inbox), 5);
    assert_eq!(fs::read(&src)?, b"new", "the sender keeps its original");
    Ok(())
}

#[test]
fn a_name_taken_while_the_data_is_on_its_way_is_still_not_overwritten() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);

    let failure = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        assert_eq!(
            offer(&mut stream, vec![file("late.txt", 3)]).await?,
            accepted()
        );
        fs::write(b.inbox.join("late.txt"), b"old")?;
        stream_file(&mut stream, b"new").await?;
        verdict(&mut stream).await
    })?;

    assert_eq!(failure, None);
    assert_eq!(fs::read(b.inbox.join("late.txt"))?, b"old");
    assert_eq!(fs::read(b.inbox.join("late (2).txt"))?, b"new");
    Ok(())
}

#[test]
fn folder_clash_makes_a_new_folder_and_never_merges() -> Result<()> {
    let (a, b) = paired();
    fs::create_dir(b.inbox.join("Reports"))?;
    fs::write(b.inbox.join("Reports").join("old.txt"), b"old")?;
    fs::write(b.inbox.join("Reports").join("same.txt"), b"old")?;
    a.source("Reports/new.txt", b"new");
    a.source("Reports/same.txt", b"new");

    let send_id = a
        .engine
        .send_paths(&b.id(), vec![a.outgoing().join("Reports")])?;
    assert_eq!(a.outcome(send_id), Ok(b.id()));

    let mut old = fs::read_dir(b.inbox.join("Reports"))?
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    old.sort();
    assert_eq!(old, ["old.txt", "same.txt"]);
    assert_eq!(fs::read(b.inbox.join("Reports").join("same.txt"))?, b"old");
    assert_eq!(
        fs::read(b.inbox.join("Reports (2)").join("new.txt"))?,
        b"new"
    );
    assert_eq!(
        fs::read(b.inbox.join("Reports (2)").join("same.txt"))?,
        b"new"
    );
    assert_eq!(b.received(a.id()), vec![b.inbox.join("Reports (2)")]);
    Ok(())
}

/// The manifest's lines: the header, then what has landed.
fn manifest_lines(b: &Node, id: TransferId) -> Vec<serde_json::Value> {
    let path = b.inbox.join(PARTIAL).join(id.to_string()).join("manifest");
    // A line being added right now isn't one yet.
    fs::read_to_string(path)
        .unwrap()
        .split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// Waits until the manifest has a header and this many landed lines.
fn wait_for_landed(b: &Node, id: TransferId, count: usize) -> Vec<serde_json::Value> {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let lines = manifest_lines(b, id);
        if lines.len() > count {
            return lines;
        }
        assert!(
            Instant::now() < end,
            "only {} lines: {lines:?}",
            lines.len()
        );
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_new_top_level_name_is_chosen_at_landing_and_stored_in_the_manifest() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);
    fs::write(b.inbox.join("loose.txt"), b"old")?;
    let id = new_id();

    block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        let items = vec![
            folder("Reports"),
            file("Reports/a.txt", 1),
            file("loose.txt", 1),
            file("last.txt", 1),
        ];
        assert_eq!(offer_as(&mut stream, id, items).await?, accepted());

        let header = &manifest_lines(&b, id)[0];
        assert_eq!(header["transfer_id"], id.to_string());
        assert_eq!(header["from"], client.identity.id().to_string());
        assert_eq!(header["tops"][0]["name"], "Reports");
        assert_eq!(header["items"][1]["path"], "Reports/a.txt");
        assert_eq!(header["items"][1]["within"], "a.txt");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let path = b.inbox.join(PARTIAL).join(id.to_string()).join("manifest");
            assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
        }

        // Free when offered, and taken by the time it lands. The name is decided at landing.
        fs::create_dir(b.inbox.join("Reports"))?;
        stream_file(&mut stream, b"a").await?;
        stream_file(&mut stream, b"b").await?;
        let lines = wait_for_landed(&b, id, 3);
        assert_eq!(
            lines[1],
            serde_json::json!({"file": {"index": 0, "path": "a.txt"}})
        );
        assert_eq!(
            lines[2],
            serde_json::json!({"folder": {"top": 0, "path": "Reports (2)"}})
        );
        assert_eq!(
            lines[3],
            serde_json::json!({"file": {"index": 1, "path": "loose (2).txt"}})
        );

        stream_file(&mut stream, b"c").await?;
        assert_eq!(verdict(&mut stream).await?, None);
        anyhow::Ok(())
    })?;

    assert_eq!(fs::read(b.inbox.join("Reports (2)").join("a.txt"))?, b"a");
    assert_eq!(fs::read(b.inbox.join("loose (2).txt"))?, b"b");
    assert_eq!(fs::read_dir(b.inbox.join("Reports"))?.count(), 0);
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    Ok(())
}

#[test]
fn what_has_landed_can_be_told_from_what_never_started() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);
    let id = new_id();

    block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        let items = vec![
            file("done.txt", 4),
            file("cut.txt", 4),
            file("never.txt", 4),
        ];
        assert_eq!(offer_as(&mut stream, id, items).await?, accepted());
        stream_file(&mut stream, b"done").await?;
        let chunk = Frame::FileChunk {
            data: b"cu".to_vec(),
        };
        wire::write_frame(&mut stream, &chunk).await?;
        anyhow::Ok(())
        // The socket closes here.
    })?;

    let lines = wait_for_landed(&b, id, 1);
    assert_eq!(
        lines[1],
        serde_json::json!({"file": {"index": 0, "path": "done.txt"}})
    );
    let about_files = lines.iter().filter(|line| line.get("file").is_some());
    assert_eq!(about_files.count(), 1);
    // The line is on the disk before the partial file's own name goes, and its name does go.
    let transfer = b.inbox.join(PARTIAL).join(id.to_string());
    let end = Instant::now() + Duration::from_secs(10);
    while transfer.join("0.part").exists() || !transfer.join("1.part").exists() {
        assert!(Instant::now() < end, "partial files never settled");
        thread::sleep(Duration::from_millis(10));
    }
    assert!(!transfer.join("2.part").exists());
    assert_eq!(fs::read(b.inbox.join("done.txt"))?, b"done");
    Ok(())
}

#[test]
fn cut_folder_leaves_nothing_in_the_inbox() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);
    let id = new_id();
    let items = || {
        vec![
            folder("Reports"),
            file("Reports/one.txt", 3),
            folder("Reports/inner"),
            file("Reports/inner/two.txt", 3),
            file("Reports/three.txt", 3),
        ]
    };

    block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        assert_eq!(offer_as(&mut stream, id, items()).await?, accepted());
        assert_eq!(tree_of(&b.inbox).len(), 0, "nothing shows at the offer");

        stream_file(&mut stream, b"one").await?;
        stream_file(&mut stream, b"two").await?;
        wait_for_landed(&b, id, 2);
        assert_eq!(
            tree_of(&b.inbox).len(),
            0,
            "two of three files have landed, and the folder doesn't show"
        );

        let chunk = Frame::FileChunk {
            data: b"th".to_vec(),
        };
        wire::write_frame(&mut stream, &chunk).await?;
        anyhow::Ok(())
        // The socket closes here, with a client's folder one document short.
    })?;

    thread::sleep(Duration::from_millis(300));
    assert_eq!(tree_of(&b.inbox).len(), 0, "a cut folder must not show");
    assert_eq!(partial_entries(&b.inbox), vec![id.to_string()]);

    // The same folder, whole: it shows only once its last file is in, all at once.
    let whole = new_id();
    block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        assert_eq!(offer_as(&mut stream, whole, items()).await?, accepted());
        stream_file(&mut stream, b"one").await?;
        stream_file(&mut stream, b"two").await?;
        wait_for_landed(&b, whole, 2);
        assert_eq!(tree_of(&b.inbox).len(), 0);
        stream_file(&mut stream, b"333").await?;
        assert_eq!(verdict(&mut stream).await?, None);
        anyhow::Ok(())
    })?;
    assert_eq!(fs::read(b.inbox.join("Reports").join("one.txt"))?, b"one");
    assert_eq!(
        fs::read(b.inbox.join("Reports").join("inner").join("two.txt"))?,
        b"two"
    );
    assert_eq!(fs::read(b.inbox.join("Reports").join("three.txt"))?, b"333");
    assert_eq!(saved_file_count(&b.inbox), 3);
    Ok(())
}

#[test]
fn a_failed_folder_leaves_nothing_in_the_inbox() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);

    let failure = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        let items = vec![file("Reports/one.txt", 3), file("Reports/two.txt", 3)];
        assert_eq!(offer(&mut stream, items).await?, accepted());
        stream_file(&mut stream, b"one").await?;
        stream_file(&mut stream, b"too long").await?;
        verdict(&mut stream).await
    })?;

    assert!(failure.is_some());
    assert_eq!(tree_of(&b.inbox).len(), 0);
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    Ok(())
}

#[test]
fn a_repeated_transfer_id_is_refused_and_leaves_the_first_alone() -> Result<()> {
    let b = Node::start("b");
    let (client, other) = (client_of(&b), client_of(&b));
    let id = new_id();

    block_on(async {
        // The first holds the id while it is running.
        let mut first = secure::connect(b.addr(), &client.identity).await?;
        assert_eq!(
            offer_as(&mut first, id, vec![file("first.txt", 5)]).await?,
            accepted()
        );

        let mut second = secure::connect(b.addr(), &other.identity).await?;
        let reply = offer_as(&mut second, id, vec![file("second.txt", 5)]).await?;
        assert!(matches!(reply, OfferReply::Refuse { .. }), "{reply:?}");

        stream_file(&mut first, b"first").await?;
        assert_eq!(verdict(&mut first).await?, None);

        // A cut one still holds it on disk, once the receiver has seen the line go. Only the
        // computer that started it can go on with it.
        let mut cut = secure::connect(b.addr(), &client.identity).await?;
        let cut_id = new_id();
        assert_eq!(
            offer_as(&mut cut, cut_id, vec![file("cut.txt", 5)]).await?,
            accepted()
        );
        drop(cut);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut retry = secure::connect(b.addr(), &other.identity).await?;
        let reply = offer_as(&mut retry, cut_id, vec![file("taken.txt", 5)]).await?;
        let OfferReply::Refuse { reason } = reply else {
            panic!("{reply:?}");
        };
        assert!(reason.contains("already started"), "{reason}");
        anyhow::Ok(())
    })?;

    assert_eq!(fs::read(b.inbox.join("first.txt"))?, b"first");
    assert!(!b.inbox.join("second.txt").exists());
    assert!(!b.inbox.join("taken.txt").exists());
    Ok(())
}

#[test]
fn a_badly_shaped_transfer_id_never_touches_the_disk() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);

    let answer = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        hello(&mut stream).await?;
        // A real offer, cut off in the middle of its transfer id.
        let whole = postcard::to_stdvec(&Frame::Offer {
            transfer_id: new_id(),
            items: vec![file("x.txt", 1)],
            more: false,
        })?;
        stream.send(&whole[..6]).await?;
        anyhow::Ok(wire::read_frame(&mut stream).await.is_err())
    })?;

    assert!(answer, "the line must drop");
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    assert_eq!(saved_file_count(&b.inbox), 0);
    Ok(())
}

#[test]
fn a_transfer_id_only_ever_becomes_32_hex_characters() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);
    // Every byte that would mean something in a path.
    let mut id = [b'.'; 16];
    id[2] = b'/';
    id[5] = b'\\';
    id[8] = 0;

    block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        let reply = offer_as(&mut stream, TransferId(id), vec![file("x.txt", 1)]).await?;
        assert_eq!(reply, accepted());
        assert_eq!(
            partial_entries(&b.inbox),
            vec!["2e2e2f2e2e5c2e2e002e2e2e2e2e2e2e".to_string()]
        );
        anyhow::Ok(())
    })?;
    Ok(())
}

#[test]
fn offers_are_bounded_before_they_are_kept() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);

    // Too many items, with each part well-formed. Refused as soon as the limit passes.
    let count = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        hello(&mut stream).await?;
        let (id, per_part) = (new_id(), 4000);
        let mut parts = 0;
        loop {
            let items = (0..per_part).map(|i| file(&format!("{i}"), 0)).collect();
            let frame = Frame::Offer {
                transfer_id: id,
                items,
                more: true,
            };
            if wire::write_frame(&mut stream, &frame).await.is_err() {
                break;
            }
            parts += 1;
            if stream.has_incoming().await || parts * per_part > MAX_OFFER_ITEMS + per_part {
                break;
            }
        }
        wire::read_frame(&mut stream).await
    })?;
    assert!(
        matches!(count, Frame::OfferReply(OfferReply::Refuse { .. })),
        "{count:?}"
    );

    // Few items, far too many bytes of names.
    let bytes = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        hello(&mut stream).await?;
        let id = new_id();
        let name = "x".repeat(4000);
        let mut sent = 0;
        while sent <= MAX_OFFER_BYTES + 60_000 {
            let frame = Frame::Offer {
                transfer_id: id,
                items: vec![file(&name, 0); 15],
                more: true,
            };
            if wire::write_frame(&mut stream, &frame).await.is_err() || stream.has_incoming().await
            {
                break;
            }
            sent += 15 * 4000;
        }
        wire::read_frame(&mut stream).await
    })?;
    assert!(
        matches!(bytes, Frame::OfferReply(OfferReply::Refuse { .. })),
        "{bytes:?}"
    );

    // A later part can't switch to another transfer.
    let switched = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        hello(&mut stream).await?;
        for _ in 0..2 {
            let frame = Frame::Offer {
                transfer_id: new_id(),
                items: vec![file("x", 0)],
                more: true,
            };
            wire::write_frame(&mut stream, &frame).await?;
        }
        wire::read_frame(&mut stream).await
    })?;
    assert!(
        matches!(switched, Frame::OfferReply(OfferReply::Refuse { .. })),
        "{switched:?}"
    );

    // Nor can it go on for ever, saying nothing.
    let silent = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        hello(&mut stream).await?;
        let frame = Frame::Offer {
            transfer_id: new_id(),
            items: Vec::new(),
            more: true,
        };
        wire::write_frame(&mut stream, &frame).await?;
        wire::read_frame(&mut stream).await
    })?;
    assert!(
        matches!(silent, Frame::OfferReply(OfferReply::Refuse { .. })),
        "{silent:?}"
    );

    // An offer of nothing is no offer.
    let empty = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        offer(&mut stream, Vec::new()).await
    })?;
    assert!(matches!(empty, OfferReply::Refuse { .. }));

    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    assert_eq!(saved_file_count(&b.inbox), 0);
    Ok(())
}

#[test]
fn folder_with_5000_small_files_arrives_intact() -> Result<()> {
    let (a, b) = paired();
    let tree = a.outgoing().join("tree");
    for folder in 0..50 {
        let sub = tree.join(format!("folder {folder}")).join("inner");
        fs::create_dir_all(&sub)?;
        for index in 0..100 {
            let contents = format!("folder {folder} file {index} ").repeat(index % 40 + 1);
            fs::write(sub.join(format!("file {index}.txt")), contents)?;
        }
    }

    let send_id = a.engine.send_paths(&b.id(), vec![tree.clone()])?;
    assert_eq!(a.outcome(send_id), Ok(b.id()));

    let received = tree_of(&b.inbox.join("tree"));
    assert_eq!(
        received.values().filter(|hash| hash.is_some()).count(),
        5000
    );
    assert_eq!(received, tree_of(&tree), "tree, sizes and hashes all match");
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    assert_eq!(b.received(a.id()), vec![b.inbox.join("tree")]);
    Ok(())
}

#[test]
fn empty_file_and_empty_folder_arrive() -> Result<()> {
    let (a, b) = paired();
    let loose = a.source("empty.txt", b"");
    let bare_folder = a.outgoing().join("nothing here");
    fs::create_dir_all(&bare_folder)?;
    a.source("kit/empty inside.txt", b"");
    a.source("kit/full.txt", b"full");
    fs::create_dir_all(a.outgoing().join("kit").join("empty inside"))?;

    let send_id = a
        .engine
        .send_paths(&b.id(), vec![loose, bare_folder, a.outgoing().join("kit")])?;
    assert_eq!(a.outcome(send_id), Ok(b.id()));

    assert_eq!(fs::read(b.inbox.join("empty.txt"))?, b"");
    assert!(b.inbox.join("nothing here").is_dir());
    assert_eq!(fs::read(b.inbox.join("kit").join("empty inside.txt"))?, b"");
    assert_eq!(fs::read(b.inbox.join("kit").join("full.txt"))?, b"full");
    assert!(b.inbox.join("kit").join("empty inside").is_dir());
    assert_eq!(
        b.received(a.id()),
        vec![
            b.inbox.join("empty.txt"),
            b.inbox.join("nothing here"),
            b.inbox.join("kit"),
        ]
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn symlinks_are_skipped_and_reported_by_the_sender() -> Result<()> {
    use std::os::unix::fs::symlink;
    use std::process::Command;

    let (a, b) = paired();
    let secret = a.source("private/secret.txt", b"SECRET");
    let kit = a.outgoing().join("kit");
    fs::create_dir_all(&kit)?;
    fs::write(kit.join("real.txt"), b"real")?;
    symlink(&secret, kit.join("to a file"))?;
    symlink(a.outgoing().join("private"), kit.join("to a folder"))?;
    let pipe = kit.join("a pipe");
    assert!(Command::new("mkfifo").arg(&pipe).status()?.success());
    let loose = a.outgoing().join("loose link");
    symlink(&secret, &loose)?;

    let send_id = a
        .engine
        .send_paths(&b.id(), vec![kit.clone(), loose.clone()])?;

    let mut skipped = Vec::new();
    let result = loop {
        match a.events.recv_timeout(WAIT).expect("no event") {
            Event::Skipped { send_id: id, paths } if id == send_id => skipped.extend(paths),
            Event::Sent { send_id: id, .. } if id == send_id => break Ok(()),
            Event::Failed {
                send_id: id,
                reason,
            } if id == send_id => break Err(reason),
            _ => {}
        }
    };
    assert_eq!(result, Ok(()));
    skipped.sort();
    let mut expected = vec![
        kit.join("to a file"),
        kit.join("to a folder"),
        pipe,
        loose.clone(),
    ];
    expected.sort();
    assert_eq!(skipped, expected);
    let tree = tree_of(&b.inbox);
    let names: Vec<_> = tree.keys().map(String::as_str).collect();
    assert_eq!(names, ["kit", "kit/real.txt"]);

    // With nothing else to send, the send says so instead of claiming success.
    let send_id = a.engine.send_paths(&b.id(), vec![loose])?;
    assert!(a.outcome(send_id).is_err());
    Ok(())
}

#[test]
fn case_clash_and_illegal_names_all_survive() -> Result<()> {
    const NFD: &str = "re\u{301}sume\u{301}.pdf";
    let names = [
        "A.txt",
        "a.txt",
        "report: final?.pdf",
        "CON.txt",
        NFD,
        "trailing.",
    ];
    let files: Vec<(&str, &[u8])> = names.iter().map(|name| (*name, name.as_bytes())).collect();

    // From a sender that may run anywhere, so the names really arrive like this.
    let b = Node::start("b");
    let client = client_of(&b);
    assert_eq!(raw_send(&b, &client, &files)?, None);
    assert_eq!(saved_file_count(&b.inbox), 6);
    assert_every_name_survived(&b.inbox, &names);

    // And the same names from real files, through a real engine. Each sits in its own folder,
    // because this Mac's disk may not hold both `A.txt` and `a.txt` in one.
    #[cfg(unix)]
    {
        let (a, b) = paired();
        let sources = names
            .iter()
            .enumerate()
            .map(|(index, name)| a.source(&format!("from {index}/{name}"), name.as_bytes()))
            .collect();
        let send_id = a.engine.send_paths(&b.id(), sources)?;
        assert_eq!(a.outcome(send_id), Ok(b.id()));
        assert_eq!(saved_file_count(&b.inbox), 6);
        assert_every_name_survived(&b.inbox, &names);
    }
    Ok(())
}

/// Every file's contents are there, and every name is legal on both systems.
fn assert_every_name_survived(inbox: &Path, names: &[&str]) {
    let mut contents: Vec<Vec<u8>> = Vec::new();
    for entry in fs::read_dir(inbox).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == PARTIAL {
            continue;
        }
        assert!(
            !name.contains(['<', '>', ':', '"', '/', '\\', '|', '?', '*']),
            "{name}"
        );
        assert!(!name.ends_with(['.', ' ']), "{name}");
        assert!(!name.starts_with("CON."), "{name}");
        // Decomposed accents are gone. On a Mac the disk itself keeps whichever form it was given.
        assert!(!name.contains('\u{301}'), "{name}");
        contents.push(fs::read(entry.path()).unwrap());
    }
    contents.sort();
    let mut expected: Vec<Vec<u8>> = names.iter().map(|name| name.as_bytes().to_vec()).collect();
    expected.sort();
    assert_eq!(contents, expected);
}

#[test]
fn not_enough_space_is_refused_before_data_moves() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);
    let available = fs4::available_space(&b.inbox)?;
    let too_much = available.saturating_mul(2).max(1 << 50);

    let reply = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        offer(
            &mut stream,
            vec![folder("big"), file("big/too big.bin", too_much)],
        )
        .await
    })?;
    let OfferReply::Refuse { reason } = reply else {
        panic!("an offer bigger than the disk was accepted");
    };
    assert!(reason.contains("space"), "{reason}");

    // Sizes that add up past what a number can hold.
    let reply = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        offer(&mut stream, vec![file("a", u64::MAX), file("b", u64::MAX)]).await
    })?;
    assert!(matches!(reply, OfferReply::Refuse { .. }), "{reply:?}");

    assert_eq!(tree_of(&b.inbox).len(), 0, "not even the folder was made");
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());

    // The same refusal, reaching a real sender with a real sparse file, in plain words.
    #[cfg(unix)]
    {
        let (a, b) = paired();
        let huge = a.source("huge.bin", b"");
        fs::File::options()
            .write(true)
            .open(&huge)?
            .set_len(too_much)?;
        let send_id = a.engine.send_paths(&b.id(), vec![huge.clone()])?;
        let reason = a.outcome(send_id).unwrap_err();
        assert!(reason.contains("space"), "{reason}");
        assert_eq!(saved_file_count(&b.inbox), 0);
        assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
        assert!(huge.exists());
    }
    Ok(())
}

#[test]
fn concurrent_same_name_both_kept() -> Result<()> {
    // Files: both offers are taken while the name is free, and the data lands afterwards.
    let b = Node::start("b");
    let (first, second) = (client_of(&b), client_of(&b));
    block_on(async {
        let mut one = secure::connect(b.addr(), &first.identity).await?;
        let mut two = secure::connect(b.addr(), &second.identity).await?;
        assert_eq!(
            offer(&mut one, vec![file("same.txt", 3)]).await?,
            accepted()
        );
        assert_eq!(
            offer(&mut two, vec![file("same.txt", 3)]).await?,
            accepted()
        );
        stream_file(&mut one, b"one").await?;
        stream_file(&mut two, b"two").await?;
        assert_eq!(verdict(&mut one).await?, None);
        assert_eq!(verdict(&mut two).await?, None);
        anyhow::Ok(())
    })?;
    // Which of the two got there first is up to the two connections.
    let mut kept = [
        fs::read(b.inbox.join("same.txt"))?,
        fs::read(b.inbox.join("same (2).txt"))?,
    ];
    kept.sort();
    assert_eq!(kept, [b"one".to_vec(), b"two".to_vec()]);

    // Folders and files, from two real computers at once.
    let (a, b, c) = (Node::start("a"), Node::start("b"), Node::start("c"));
    a.pin(b.id(), Some(b.addr()));
    c.pin(b.id(), Some(b.addr()));
    b.pin(a.id(), None);
    b.pin(c.id(), None);
    a.source("Reports/from.txt", b"from a");
    c.source("Reports/from.txt", b"from c");
    let (a_file, c_file) = (
        a.source("one.txt", b"file a"),
        c.source("one.txt", b"file c"),
    );
    let send_a = a
        .engine
        .send_paths(&b.id(), vec![a.outgoing().join("Reports"), a_file])?;
    let send_c = c
        .engine
        .send_paths(&b.id(), vec![c.outgoing().join("Reports"), c_file])?;
    assert_eq!(a.outcome(send_a), Ok(b.id()));
    assert_eq!(c.outcome(send_c), Ok(b.id()));

    let mut folders = [
        fs::read(b.inbox.join("Reports").join("from.txt"))?,
        fs::read(b.inbox.join("Reports (2)").join("from.txt"))?,
    ];
    folders.sort();
    assert_eq!(folders, [b"from a".to_vec(), b"from c".to_vec()]);
    let mut files = [
        fs::read(b.inbox.join("one.txt"))?,
        fs::read(b.inbox.join("one (2).txt"))?,
    ];
    files.sort();
    assert_eq!(files, [b"file a".to_vec(), b"file c".to_vec()]);
    Ok(())
}

#[test]
fn received_files_carry_the_system_mark() -> Result<()> {
    let (a, b) = paired();
    let loose = a.source("loose.pdf", b"loose");
    a.source("kit/inner/nested.pdf", b"nested");
    a.source("kit/empty.pdf", b"");

    let send_id = a
        .engine
        .send_paths(&b.id(), vec![loose, a.outgoing().join("kit")])?;
    assert_eq!(a.outcome(send_id), Ok(b.id()));

    for path in [
        b.inbox.join("loose.pdf"),
        b.inbox.join("kit").join("inner").join("nested.pdf"),
        b.inbox.join("kit").join("empty.pdf"),
    ] {
        assert_has_system_mark(&path);
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn assert_has_system_mark(path: &Path) {
    // Asked of the system's own tool, so this is what the system sees.
    let output = std::process::Command::new("/usr/bin/xattr")
        .args(["-p", "com.apple.quarantine"])
        .arg(path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{} has no quarantine",
        path.display()
    );
    let value = String::from_utf8(output.stdout).unwrap();
    assert!(value.starts_with("0081;"), "{value}");
}

#[cfg(windows)]
fn assert_has_system_mark(path: &Path) {
    let mut stream = path.as_os_str().to_owned();
    stream.push(":Zone.Identifier");
    let mark = fs::read_to_string(PathBuf::from(stream)).unwrap();
    assert!(mark.contains("[ZoneTransfer]"), "{mark}");
    assert!(mark.contains("ZoneId=3"), "{mark}");
}

#[cfg(not(any(target_os = "macos", windows)))]
fn assert_has_system_mark(_path: &Path) {}

#[cfg(unix)]
#[test]
fn nothing_opens_or_executes_by_itself() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let (a, b) = paired();
    let tool = a.source("kit/deep/tool.sh", b"#!/bin/sh\necho hello\n");
    fs::set_permissions(&tool, fs::Permissions::from_mode(0o755))?;
    let loose = a.source("run me.command", b"#!/bin/sh\n");
    fs::set_permissions(&loose, fs::Permissions::from_mode(0o775))?;

    let send_id = a
        .engine
        .send_paths(&b.id(), vec![a.outgoing().join("kit"), loose])?;
    assert_eq!(a.outcome(send_id), Ok(b.id()));

    let mode = |path: PathBuf| fs::metadata(path).unwrap().permissions().mode() & 0o7777;
    // Not runnable, and not readable by anyone else on this computer.
    assert_eq!(mode(b.inbox.join("run me.command")), 0o600);
    assert_eq!(
        mode(b.inbox.join("kit").join("deep").join("tool.sh")),
        0o600
    );
    assert_eq!(mode(b.inbox.join("kit")), 0o700);
    assert_eq!(mode(b.inbox.join("kit").join("deep")), 0o700);
    assert_eq!(mode(b.inbox.join(PARTIAL)), 0o700);
    assert_eq!(fs::metadata(&tool)?.permissions().mode() & 0o777, 0o755);
    Ok(())
}

#[cfg(unix)]
#[test]
fn partial_files_are_private_while_they_arrive() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let b = Node::start("b");
    let client = client_of(&b);
    let id = new_id();

    block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        assert_eq!(
            offer_as(&mut stream, id, vec![file("x.txt", 2)]).await?,
            accepted()
        );
        let chunk = Frame::FileChunk { data: vec![1] };
        wire::write_frame(&mut stream, &chunk).await?;
        let transfer = b.inbox.join(PARTIAL).join(id.to_string());
        let part = transfer.join("0.part");
        let end = Instant::now() + Duration::from_secs(10);
        while !part.exists() {
            assert!(Instant::now() < end, "the partial file never appeared");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fs::metadata(&part)?.permissions().mode() & 0o777, 0o600);
        assert_eq!(fs::metadata(&transfer)?.permissions().mode() & 0o777, 0o700);
        anyhow::Ok(())
    })
}

#[test]
fn an_item_can_never_reach_the_working_folder() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);
    let id = new_id();

    let failure = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        // Aims a file at where this very transfer keeps its own manifest.
        let aimed = format!("{PARTIAL}/{id}/manifest");
        let items = vec![
            file(&aimed, 4),
            file(PARTIAL, 4),
            file(".NEARBY-partial/x", 4),
        ];
        assert_eq!(offer_as(&mut stream, id, items).await?, accepted());
        for _ in 0..3 {
            stream_file(&mut stream, b"evil").await?;
        }
        verdict(&mut stream).await
    })?;

    assert_eq!(failure, None);
    assert_eq!(saved_file_count(&b.inbox), 3);
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_link_already_in_the_receive_folder_is_not_followed() -> Result<()> {
    use std::os::unix::fs::symlink;

    let b = Node::start("b");
    let client = client_of(&b);
    let outside = b.dir.path().join("outside");
    fs::create_dir(&outside)?;
    symlink(&outside, b.inbox.join("trap"))?;
    symlink(outside.join("target.txt"), b.inbox.join("dangling.txt"))?;

    let failure = raw_send(
        &b,
        &client,
        &[("trap/x.txt", b"evil"), ("dangling.txt", b"evil")],
    )?;

    assert_eq!(failure, None);
    assert_eq!(
        fs::read_dir(&outside)?.count(),
        0,
        "nothing went through a link"
    );
    assert_eq!(fs::read(b.inbox.join("trap (2)").join("x.txt"))?, b"evil");
    assert_eq!(fs::read(b.inbox.join("dangling (2).txt"))?, b"evil");

    // A working folder that is really a link is refused outright.
    let b = Node::start("b2");
    let client = client_of(&b);
    symlink(&outside, b.inbox.join(PARTIAL))?;
    assert!(raw_send(&b, &client, &[("x.txt", b"evil")]).is_err());
    assert_eq!(fs::read_dir(&outside)?.count(), 0);
    Ok(())
}

#[test]
fn the_fallback_for_disks_without_links_never_overwrites() -> Result<()> {
    let dir = TempDir::new()?;
    let (temp, target) = (dir.path().join("0.part"), dir.path().join("final.txt"));

    fs::write(&temp, b"new")?;
    assert!(place_by_reservation(&temp, &target)?, "the name was free");
    assert_eq!(fs::read(&target)?, b"new");
    assert!(!temp.exists());

    fs::write(&temp, b"newer")?;
    assert!(!place_by_reservation(&temp, &target)?, "the name was taken");
    assert_eq!(fs::read(&target)?, b"new");
    assert_eq!(fs::read(&temp)?, b"newer");
    Ok(())
}

#[test]
fn moving_a_folder_never_overwrites() -> Result<()> {
    let dir = TempDir::new()?;
    let (from, free) = (dir.path().join("from"), dir.path().join("free"));
    fs::create_dir(&from)?;
    fs::write(from.join("inside.txt"), b"inside")?;

    // Taken by a full folder, an empty folder and a file: refused each time, nothing touched.
    let full = dir.path().join("full");
    fs::create_dir(&full)?;
    fs::write(full.join("old.txt"), b"old")?;
    let empty = dir.path().join("empty");
    fs::create_dir(&empty)?;
    let plain = dir.path().join("plain");
    fs::write(&plain, b"old")?;
    for taken in [&full, &empty, &plain] {
        assert!(!rename_no_overwrite(&from, taken)?, "{taken:?}");
        assert!(from.join("inside.txt").exists());
    }
    assert_eq!(fs::read(full.join("old.txt"))?, b"old");
    assert_eq!(fs::read_dir(&empty)?.count(), 0);
    assert_eq!(fs::read(&plain)?, b"old");

    assert!(rename_no_overwrite(&from, &free)?);
    assert_eq!(fs::read(free.join("inside.txt"))?, b"inside");
    assert!(!from.exists());
    Ok(())
}

#[cfg(unix)]
#[test]
fn the_fallback_for_disks_without_exclusive_moves_never_overwrites() -> Result<()> {
    let dir = TempDir::new()?;
    let (from, free) = (dir.path().join("from"), dir.path().join("free"));
    fs::create_dir(&from)?;
    fs::write(from.join("inside.txt"), b"inside")?;
    let full = dir.path().join("full");
    fs::create_dir(&full)?;
    fs::write(full.join("old.txt"), b"old")?;
    let empty = dir.path().join("empty");
    fs::create_dir(&empty)?;

    assert!(!rename_by_reservation(&from, &full)?);
    assert!(!rename_by_reservation(&from, &empty)?);
    assert_eq!(fs::read(full.join("old.txt"))?, b"old");
    assert!(rename_by_reservation(&from, &free)?);
    assert_eq!(fs::read(free.join("inside.txt"))?, b"inside");
    assert!(!from.exists());
    Ok(())
}

#[cfg(unix)]
#[test]
fn only_a_disk_that_lacks_the_call_gets_the_fallback() {
    // By raw number: 45 on a Mac, which is what a real exFAT disk answers.
    for errno in [libc::ENOTSUP, libc::EOPNOTSUPP, libc::ENOSYS, libc::EINVAL] {
        assert!(not_offered(errno), "{errno}");
    }
    for errno in [
        libc::EEXIST,
        libc::EACCES,
        libc::EIO,
        libc::ENOSPC,
        libc::EROFS,
    ] {
        assert!(!not_offered(errno), "{errno}");
    }
}

#[test]
fn a_busy_receiver_tells_the_sender_it_is_still_working() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);

    let (beats, failure) = block_on(async {
        let mut stream = secure::connect(b.addr(), &client.identity).await?;
        // Far more than the receiver can land in the keep-alive's ten seconds.
        let items = (0..4000).map(|i| file(&format!("many/{i}"), 1)).collect();
        assert_eq!(offer(&mut stream, items).await?, accepted());
        for _ in 0..4000 {
            stream_file(&mut stream, b"x").await?;
        }
        let mut beats = 0;
        loop {
            match wire::read_frame(&mut stream).await? {
                Frame::StillWorking => beats += 1,
                Frame::Complete { failure } => return anyhow::Ok((beats, failure)),
                _ => bail!("expected a verdict"),
            }
        }
    })?;

    assert_eq!(failure, None);
    assert!(beats >= 1, "the receiver stayed silent");
    assert_eq!(saved_file_count(&b.inbox), 4000);
    Ok(())
}

/// A real exFAT disk, mounted for one test. It has no hard links and no exclusive rename.
#[cfg(target_os = "macos")]
struct ExfatDisk {
    mount: PathBuf,
    _dir: TempDir,
}

#[cfg(target_os = "macos")]
impl ExfatDisk {
    fn new() -> ExfatDisk {
        use std::process::Command;

        let dir = TempDir::new().unwrap();
        let image = dir.path().join("disk.dmg");
        let mount = dir.path().join("mounted");
        let made = Command::new("hdiutil")
            .args([
                "create",
                "-quiet",
                "-size",
                "32m",
                "-fs",
                "ExFAT",
                "-volname",
                "NEARBYTEST",
            ])
            .arg(&image)
            .status()
            .unwrap();
        assert!(made.success(), "could not make an exFAT image");
        let attached = Command::new("hdiutil")
            .args(["attach", "-quiet", "-nobrowse", "-mountpoint"])
            .arg(&mount)
            .arg(&image)
            .status()
            .unwrap();
        assert!(attached.success(), "could not mount the exFAT image");
        ExfatDisk { mount, _dir: dir }
    }
}

#[cfg(target_os = "macos")]
impl Drop for ExfatDisk {
    fn drop(&mut self) {
        let _ = std::process::Command::new("hdiutil")
            .args(["detach", "-quiet", "-force"])
            .arg(&self.mount)
            .status();
    }
}

#[cfg(target_os = "macos")]
#[test]
fn a_folder_arrives_on_a_real_exfat_disk() -> Result<()> {
    let disk = ExfatDisk::new();
    let inbox = disk.mount.join("inbox");
    fs::create_dir(&inbox)?;
    let a = Node::start("a");
    let b = Node::start_in("b", TempDir::new()?, inbox.clone());
    a.pin(b.id(), Some(b.addr()));
    b.pin(a.id(), None);
    a.source("Reports/one.txt", b"one");
    a.source("Reports/inner/two.txt", b"two");
    let loose = a.source("loose.txt", b"loose");

    // The second time, every name is taken, and nothing may be replaced.
    for _ in 0..2 {
        let send_id = a
            .engine
            .send_paths(&b.id(), vec![a.outgoing().join("Reports"), loose.clone()])?;
        assert_eq!(a.outcome(send_id), Ok(b.id()));
    }

    for folder in ["Reports", "Reports (2)"] {
        let folder = inbox.join(folder);
        assert_eq!(fs::read(folder.join("one.txt"))?, b"one");
        assert_eq!(fs::read(folder.join("inner").join("two.txt"))?, b"two");
    }
    assert_eq!(fs::read(inbox.join("loose.txt"))?, b"loose");
    assert_eq!(fs::read(inbox.join("loose (2).txt"))?, b"loose");
    assert_eq!(partial_entries(&inbox), Vec::<String>::new());
    Ok(())
}

#[test]
#[ignore = "takes over a minute: run it with --ignored"]
fn ten_thousand_tiny_files_end_in_sent() -> Result<()> {
    let (a, b) = paired();
    let tree = a.outgoing().join("tiny");
    fs::create_dir_all(&tree)?;
    for index in 0..10_000 {
        fs::write(tree.join(format!("{index}.txt")), [(index % 251) as u8])?;
    }

    let started = Instant::now();
    let send_id = a.engine.send_paths(&b.id(), vec![tree.clone()])?;
    assert_eq!(a.outcome(send_id), Ok(b.id()));
    println!(
        "10,000 one-byte files: Sent after {:.1} s",
        started.elapsed().as_secs_f64()
    );

    assert_eq!(tree_of(&b.inbox.join("tiny")), tree_of(&tree));
    assert_eq!(saved_file_count(&b.inbox), 10_000);
    assert_eq!(partial_entries(&b.inbox), Vec::<String>::new());
    Ok(())
}

/// A receiver that answers however the test says, to check what a real sender does with it.
fn fake_receiver(
    answer: impl FnOnce(
        &mut SecureStream,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>
    + Send
    + 'static,
) -> (PeerId, SocketAddr, TempDir, thread::JoinHandle<()>) {
    let dir = TempDir::new().unwrap();
    let identity =
        Identity::load_or_create(&SecretBackend::FileForTests(dir.path().join("secrets"))).unwrap();
    let id = identity.id();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let handle = thread::spawn(move || {
        let _ = block_on(async {
            let listener = tokio::net::TcpListener::from_std(listener)?;
            // The engine's background check connects too: it shakes hands and hangs up without a
            // word. Wait for the connection that actually says something.
            let mut stream = loop {
                let (tcp, _) = listener.accept().await?;
                let Ok((mut stream, _)) = secure::accept(tcp, &identity).await else {
                    continue;
                };
                if wire::read_frame(&mut stream).await.is_ok() {
                    break stream;
                }
            };
            let hello = Frame::Hello {
                version: PROTOCOL_VERSION,
            };
            wire::write_frame(&mut stream, &hello).await?;
            answer(&mut stream).await
        });
    });
    (id, addr, dir, handle)
}

/// Reads until the sender goes away, the way the real receiver does after a verdict.
async fn drain(stream: &mut SecureStream) {
    while stream.recv().await.is_ok() {}
}

fn hostile_reason() -> String {
    format!("bad\u{7}\r\n\u{202e}\u{1b}[31m thing {}", "x".repeat(5000))
}

fn assert_reason_is_clean(reason: &str) {
    assert!(reason.contains("bad"), "{reason}");
    assert!(
        reason.chars().count() <= 260,
        "{} characters",
        reason.chars().count()
    );
    assert!(!reason.chars().any(char::is_control), "{reason:?}");
    assert!(!reason.contains('\u{202e}'), "{reason:?}");
}

#[test]
fn a_refusal_is_capped_and_cleaned_before_it_reaches_the_app() -> Result<()> {
    let a = Node::start("a");
    let (id, addr, _dir, handle) = fake_receiver(|stream| {
        Box::pin(async move {
            wire::read_frame(stream).await?;
            let refusal = OfferReply::Refuse {
                reason: hostile_reason(),
            };
            wire::write_frame(stream, &Frame::OfferReply(refusal)).await
        })
    });
    a.pin(id, Some(addr));

    let send_id = a.engine.send_paths(&id, vec![a.source("x.txt", b"x")])?;
    assert_reason_is_clean(&a.outcome(send_id).unwrap_err());
    handle.join().unwrap();
    Ok(())
}

#[test]
fn a_failure_mid_send_reaches_the_app_capped_and_cleaned() -> Result<()> {
    let a = Node::start("a");
    let (id, addr, _dir, handle) = fake_receiver(|stream| {
        Box::pin(async move {
            wire::read_frame(stream).await?;
            wire::write_frame(stream, &Frame::OfferReply(accepted())).await?;
            wire::read_frame(stream).await?;
            let failure = Frame::Complete {
                failure: Some(hostile_reason()),
            };
            wire::write_frame(stream, &failure).await?;
            drain(stream).await;
            Ok(())
        })
    });
    a.pin(id, Some(addr));
    let big = a.source("big.bin", b"");
    fs::File::options()
        .write(true)
        .open(&big)?
        .set_len(64 << 20)?;

    let send_id = a.engine.send_paths(&id, vec![big])?;
    assert_reason_is_clean(&a.outcome(send_id).unwrap_err());
    handle.join().unwrap();
    Ok(())
}

#[test]
fn the_sender_takes_still_working_anywhere_it_waits() -> Result<()> {
    let a = Node::start("a");
    let (id, addr, _dir, handle) = fake_receiver(|stream| {
        Box::pin(async move {
            // The offer, while it thinks about the offer.
            wire::read_frame(stream).await?;
            wire::write_frame(stream, &Frame::StillWorking).await?;
            wire::write_frame(stream, &Frame::OfferReply(accepted())).await?;
            // During the data, and then twice while it works through it.
            wire::write_frame(stream, &Frame::StillWorking).await?;
            loop {
                if let Frame::FileEnd { .. } = wire::read_frame(stream).await? {
                    break;
                }
            }
            wire::write_frame(stream, &Frame::StillWorking).await?;
            wire::write_frame(stream, &Frame::StillWorking).await?;
            wire::write_frame(stream, &Frame::Complete { failure: None }).await
        })
    });
    a.pin(id, Some(addr));
    let big = a.source("big.bin", b"");
    fs::File::options()
        .write(true)
        .open(&big)?
        .set_len(1 << 20)?;

    let send_id = a.engine.send_paths(&id, vec![big])?;
    assert_eq!(a.outcome(send_id), Ok(id));
    handle.join().unwrap();
    Ok(())
}

#[test]
fn a_verdict_before_the_end_of_the_data_is_not_success() -> Result<()> {
    let a = Node::start("a");
    let (id, addr, _dir, handle) = fake_receiver(|stream| {
        Box::pin(async move {
            wire::read_frame(stream).await?;
            wire::write_frame(stream, &Frame::OfferReply(accepted())).await?;
            wire::read_frame(stream).await?;
            wire::write_frame(stream, &Frame::Complete { failure: None }).await?;
            drain(stream).await;
            Ok(())
        })
    });
    a.pin(id, Some(addr));
    let big = a.source("big.bin", b"");
    fs::File::options()
        .write(true)
        .open(&big)?
        .set_len(64 << 20)?;

    let send_id = a.engine.send_paths(&id, vec![big])?;
    assert!(
        a.outcome(send_id).is_err(),
        "the sender believed an early verdict"
    );
    handle.join().unwrap();
    Ok(())
}

#[test]
fn a_frame_dump_never_reaches_the_app() -> Result<()> {
    let a = Node::start("a");
    let (id, addr, _dir, handle) = fake_receiver(|stream| {
        Box::pin(async move {
            wire::read_frame(stream).await?;
            let odd = Frame::PairDevice {
                name: format!("LEAK{}", "y".repeat(5000)),
            };
            wire::write_frame(stream, &odd).await
        })
    });
    a.pin(id, Some(addr));

    let send_id = a.engine.send_paths(&id, vec![a.source("x.txt", b"x")])?;
    let reason = a.outcome(send_id).unwrap_err();
    assert!(!reason.contains("LEAK"), "{reason}");
    assert!(reason.chars().count() <= 260);
    handle.join().unwrap();
    Ok(())
}

#[cfg(windows)]
#[test]
fn the_working_folder_is_hidden_on_windows() -> Result<()> {
    use std::os::windows::fs::MetadataExt;
    const FILE_ATTRIBUTE_HIDDEN: u32 = 0x2;

    let b = Node::start("b");
    let client = client_of(&b);
    assert_eq!(raw_send(&b, &client, &[("x.txt", b"x")])?, None);

    let attributes = fs::metadata(b.inbox.join(PARTIAL))?.file_attributes();
    assert_ne!(attributes & FILE_ATTRIBUTE_HIDDEN, 0);
    Ok(())
}

#[cfg(windows)]
#[test]
fn names_windows_keeps_for_itself_arrive_as_plain_files() -> Result<()> {
    let b = Node::start("b");
    let client = client_of(&b);
    let names = [
        "NUL",
        "com1.txt",
        "Aux",
        "lpt3.log",
        "x.txt:stream",
        "dots...",
        "space ",
    ];
    let files: Vec<(&str, &[u8])> = names.iter().map(|name| (*name, name.as_bytes())).collect();

    assert_eq!(raw_send(&b, &client, &files)?, None);

    assert_eq!(saved_file_count(&b.inbox), names.len());
    assert_every_name_survived(&b.inbox, &names);
    assert!(fs::read(b.inbox.join("_NUL"))?.starts_with(b"NUL"));
    assert_eq!(fs::read(b.inbox.join("x.txt_stream"))?, b"x.txt:stream");
    Ok(())
}
