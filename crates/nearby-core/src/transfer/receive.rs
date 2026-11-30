//! The receiving side of a transfer. Runs only after the peer gate has passed, and treats
//! everything the other computer says as hostile all the same.
//!
//! Everything is built inside `<receive>/.nearby-partial/<transfer_id>/`: data in numbered files,
//! folders in `tree/`, so nothing the other computer chose is part of those first paths. A loose
//! file gets its final name only after its hash matches. A folder moves into the receive folder
//! only when every file in it has, so a folder there is always a whole one. Neither can replace
//! anything already there, and a folder is never merged with another.
//!
//! All of that stays on the disk when a line goes, and the same offer from the same computer picks
//! it up again: see [`pick_up`]. Any other offer under that id never touches it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::future::Future;
use std::io::{self, BufWriter, ErrorKind, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::activity::{ActivityLog, ActivityResult, Direction};
use crate::filemark;
use crate::names::{PARTIAL_FOLDER, numbered, safe_relative_path};
use crate::secure::SecureStream;
use crate::transfer::hash_prefix;
use crate::types::{Event, EventSink, PeerId};
use crate::wire::{
    self, Frame, ItemKind, KEEP_ALIVE_EVERY, MAX_OFFER_BYTES, MAX_OFFER_ITEMS, OFFER_ITEM_COST,
    OfferItem, OfferReply, PROTOCOL_VERSION, ResumePoint, TransferId,
};

/// The most transfers received at once. Each can hold a whole offer in memory, so this and the
/// limits on one offer together cap what a paired computer can make this one hold.
const MAX_ACTIVE_RECEIVES: usize = 16;
/// How many other names are tried for one item before giving up on it.
const MAX_NAME_TRIES: u32 = 1000;
/// After a refusal or failure, how long what the sender still has on its way is read and thrown
/// away. Closing at once could destroy the answer before the sender reads it.
const LINGER: Duration = Duration::from_secs(5);
/// How often landed lines go to the disk. A flush per file would cost as much again as the file's
/// own, and a partial file that still has a second name already says it has landed.
const LANDED_FLUSH_EVERY: Duration = Duration::from_secs(1);
/// How much of a file may wait in the system's memory before it is forced to the disk. A sender
/// with a full socket can only wait so long for this computer to read again, so one flush must
/// never have much to do.
const DATA_FLUSH_EVERY: u64 = 16 * 1024 * 1024;
/// How many finished transfers are remembered. Only the last answer going astray makes this
/// matter, and the sender comes back soon or not at all.
const REMEMBER_FINISHED: usize = 256;
/// How many entries one part of an accept holds. Each list stays well inside one frame.
const RESUME_POINTS_PER_PART: usize = 1000;
const LANDED_PER_PART: usize = 5000;

/// The transfers running on this computer. An id can be in use by one connection at a time.
#[derive(Default)]
pub struct Receiving {
    active: Mutex<HashMap<TransferId, PeerId>>,
    finished: Mutex<VecDeque<Finished>>,
}

/// A transfer that is whole here, so that a sender that never heard so can be told again.
struct Finished {
    id: TransferId,
    from: PeerId,
    offer: [u8; 32],
}

/// Why a connection can't have a transfer right now.
enum NoClaim {
    /// The same computer's earlier connection hasn't been given up on yet.
    Busy,
    Refused(String),
}

struct Claim<'a> {
    receiving: &'a Receiving,
    id: TransferId,
}

impl Receiving {
    fn active(&self) -> MutexGuard<'_, HashMap<TransferId, PeerId>> {
        self.active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn finished(&self) -> MutexGuard<'_, VecDeque<Finished>> {
        self.finished
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn claim(&self, id: TransferId, from: PeerId) -> Result<Claim<'_>, NoClaim> {
        let mut active = self.active();
        match active.get(&id) {
            Some(holder) if *holder == from => return Err(NoClaim::Busy),
            Some(_) => {
                return Err(NoClaim::Refused(
                    "That transfer is already being received.".to_string(),
                ));
            }
            None => {}
        }
        if active.len() >= MAX_ACTIVE_RECEIVES {
            return Err(NoClaim::Refused(
                "This computer is receiving too much at once. Try again soon.".to_string(),
            ));
        }
        active.insert(id, from);
        Ok(Claim {
            receiving: self,
            id,
        })
    }

    fn remember_finished(&self, id: TransferId, from: PeerId, offer: [u8; 32]) {
        let mut finished = self.finished();
        if finished.len() >= REMEMBER_FINISHED {
            finished.pop_front();
        }
        finished.push_back(Finished { id, from, offer });
    }

    fn has_finished(&self, id: TransferId, from: PeerId, offer: &[u8; 32]) -> bool {
        self.finished()
            .iter()
            .any(|done| done.id == id && done.from == from && done.offer == *offer)
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.receiving.active().remove(&self.id);
    }
}

/// What a transfer is, kept on disk beside its partial files until it is finished. The manifest
/// file is one line of this, written whole before the sender is told to start, then one line of
/// [`Landed`] for each thing that has landed. Lines are only ever added, and a last line cut off by
/// a crash is removed before anything else is added.
#[derive(Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    pub transfer_id: String,
    pub from: PeerId,
    /// What goes at the top of the receive folder, in the order offered. A folder's number here
    /// is also its name under `tree/`.
    pub tops: Vec<ManifestTop>,
    /// In the order offered. A file's position among the files gives its partial file's number.
    pub items: Vec<ManifestItem>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ManifestTop {
    /// The name it wants. What it really got is in its [`Landed`] line, because that is chosen
    /// when it lands.
    pub name: String,
    pub is_folder: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ManifestItem {
    /// As the other computer offered it, so a later offer can be compared.
    pub path: String,
    pub kind: ItemKind,
    pub top: usize,
    /// Where it goes inside its top folder, with `/` between parts. Empty for a loose file and for
    /// the top folder itself. A folder has this name already. A file may get a number added, and
    /// its [`Landed`] line says.
    pub within: String,
}

/// One line added to the manifest file when something lands. Lines go to the disk about once a
/// second and always before `Complete`, and a partial file's own name is removed only after its
/// line is on the disk. So a partial file that still has a second name when found again has
/// landed, line or no line, and must never be written to. A folder gone from `tree/` and found in
/// the receive folder has landed too. A disk with no links has no second name, so a crash there can make a landed file look
/// unstarted. Such a file comes again, and [`find_already_landed`] then knows it by its contents.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Landed {
    /// A file is whole under its final name. `index` is its partial file's number. `path` is
    /// inside its top folder, or for a loose file in the receive folder itself.
    File { index: usize, path: String },
    /// A whole folder has moved into the receive folder, as `path`.
    Folder { top: usize, path: String },
    /// The app has been told about this top item, and needn't be told again.
    Told { top: usize },
}

const MANIFEST_VERSION: u32 = 1;
const MANIFEST: &str = "manifest";
const TREE: &str = "tree";

/// What goes where, once an offer has been accepted.
struct Transfer {
    folder: PathBuf,
    partial: PathBuf,
    files: Vec<PlannedFile>,
    tops: Vec<Top>,
    journal: Arc<Mutex<Journal>>,
    /// An earlier connection got this far. Partial files may already be there.
    resumed: bool,
}

/// Landed lines not on the disk yet, and the partial names that wait for them.
struct Journal {
    manifest: PathBuf,
    lines: Vec<u8>,
    temps: Vec<PathBuf>,
    /// The folders holding the final names those lines speak of. Their names reach the disk before
    /// the lines do, or a power cut could leave a line vouching for a name that is gone.
    parents: HashSet<PathBuf>,
    /// The final names known to hold a file of this transfer. Only kept when it has been resumed,
    /// so another file with the same contents can't be taken for one that lost its line.
    claimed: HashSet<PathBuf>,
}

impl Journal {
    fn add(&mut self, landed: &Landed, temp: Option<PathBuf>, parent: Option<&Path>) -> Result<()> {
        serde_json::to_writer(&mut self.lines, landed)
            .context("Could not write down what has landed.")?;
        self.lines.push(b'\n');
        self.temps.extend(temp);
        self.parents.extend(parent.map(Path::to_path_buf));
        Ok(())
    }

    /// Puts the lines on the disk, then removes the partial names they speak for. On an error
    /// everything stays here for the next try.
    fn flush(&mut self) -> Result<()> {
        if self.lines.is_empty() {
            return Ok(());
        }
        let cant_write = "Could not write down what has landed.";
        for parent in &self.parents {
            match sync_folder(parent) {
                // Its whole folder has moved, and was flushed before it did.
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                result => result.context(cant_write)?,
            }
        }
        self.parents.clear();
        let mut file = fs::OpenOptions::new()
            .write(true)
            .open(&self.manifest)
            .context(cant_write)?;
        file.seek(SeekFrom::End(0)).context(cant_write)?;
        file.write_all(&self.lines).context(cant_write)?;
        file.sync_data().context(cant_write)?;
        drop(file);
        self.lines.clear();
        for temp in self.temps.drain(..) {
            // A leftover is a second name for a finished file: see [`Landed`].
            let _ = fs::remove_file(temp);
        }
        Ok(())
    }

    fn forget(&mut self) {
        self.lines.clear();
        self.temps.clear();
        self.parents.clear();
    }
}

fn locked(journal: &Mutex<Journal>) -> MutexGuard<'_, Journal> {
    journal
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Flushes the journal on a timer, so a line doesn't wait for the next file. Stops when dropped.
struct Flusher(JoinHandle<()>);

impl Flusher {
    fn start(journal: Arc<Mutex<Journal>>) -> Flusher {
        Flusher(tokio::spawn(async move {
            loop {
                sleep(LANDED_FLUSH_EVERY).await;
                let journal = journal.clone();
                // A failure stays in the journal, and the last flush says so if it still matters.
                let _ = tokio::task::spawn_blocking(move || locked(&journal).flush()).await;
            }
        }))
    }
}

impl Drop for Flusher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Tells the sender this computer is still working, about every [`KEEP_ALIVE_EVERY`]. The sender
/// gives up on a silent line, and its last byte can leave long before this computer gets to it.
struct KeepAlive {
    last: Instant,
}

impl KeepAlive {
    fn new() -> KeepAlive {
        KeepAlive {
            last: Instant::now(),
        }
    }

    /// Between steps. A line that has gone shows itself at the next read, so a failure here is
    /// nothing to act on.
    async fn beat(&mut self, stream: &mut SecureStream) {
        if self.last.elapsed() >= KEEP_ALIVE_EVERY {
            self.last = Instant::now();
            let _ = wire::write_frame(stream, &Frame::StillWorking).await;
        }
    }

    /// Waits for disk work that could take a while, keeping the sender informed meanwhile.
    async fn during<T>(&mut self, stream: &mut SecureStream, work: impl Future<Output = T>) -> T {
        tokio::pin!(work);
        loop {
            let wait = KEEP_ALIVE_EVERY.saturating_sub(self.last.elapsed());
            tokio::select! {
                biased;
                done = &mut work => return done,
                () = sleep(wait) => self.beat(stream).await,
            }
        }
    }
}

/// What an earlier connection left of a file.
enum Earlier {
    /// There was no earlier connection.
    Nothing,
    /// There was one, and it left no sign of this file. It may never have started, or on a disk
    /// with no links it may have landed just before a crash.
    NoTrace,
    /// The start of the file, and the hash of it so far.
    Partial {
        have: u64,
        hasher: Box<blake3::Hasher>,
    },
    Landed,
}

struct PlannedFile {
    size: u64,
    /// The folder it lands in: the receive folder for a loose file, otherwise under `tree/`.
    parent: PathBuf,
    /// The same folder, relative to its top. Empty for a loose file.
    within: PathBuf,
    /// The name without any number.
    name: String,
    top: usize,
    earlier: Earlier,
}

struct Top {
    name: String,
    /// Where a folder is being built, and every folder in it. `None` for a loose file.
    tree: Option<TopTree>,
    files_to_come: usize,
    /// Where it is in the receive folder, once it has landed.
    landed: Option<PathBuf>,
    /// The app has already been told. An earlier connection saw to it.
    told: bool,
}

struct TopTree {
    root: PathBuf,
    folders: Vec<PathBuf>,
}

/// How a transfer stopped short.
enum Stop {
    /// The line went: the other computer may come back, so what has arrived is kept.
    Lost(anyhow::Error),
    /// The transfer can't go on. Its partial files are removed and the sender is told.
    Failed(anyhow::Error),
}

pub async fn run(
    stream: &mut SecureStream,
    receive_folder: &Path,
    receiving: &Receiving,
    sink: &dyn EventSink,
    activity: &ActivityLog,
    peer_name: &str,
) -> Result<()> {
    match wire::read_frame(stream).await? {
        Frame::Hello { version } => {
            wire::write_frame(
                stream,
                &Frame::Hello {
                    version: PROTOCOL_VERSION,
                },
            )
            .await?;
            if version != PROTOCOL_VERSION {
                bail!("The other computer runs protocol version {version}.");
            }
        }
        _ => bail!("Expected a greeting."),
    }

    let (id, first_items, more) = match wire::read_frame(stream).await? {
        Frame::Offer {
            transfer_id,
            items,
            more,
        } => (transfer_id, items, more),
        Frame::Text { data, more } => return receive_text(stream, data, more, sink).await,
        other => bail!("Expected an offer, but the other computer sent {}.", other.kind()),
    };
    let from = stream.remote_id();
    let _claim = match receiving.claim(id, from) {
        Ok(claim) => claim,
        Err(NoClaim::Refused(reason)) => return refuse(stream, reason).await,
        Err(NoClaim::Busy) => {
            wire::write_frame(stream, &Frame::OfferReply(OfferReply::Busy)).await?;
            linger(stream).await;
            bail!("An earlier connection still has that transfer.");
        }
    };
    let offered = match read_offer(stream, id, first_items, more).await? {
        Ok(offered) => offered,
        Err(reason) => return refuse(stream, reason).await,
    };
    let offer = digest_of(&offered);
    if receiving.has_finished(id, from, &offer) {
        // All of it landed, and only the last word went astray.
        let files = offered.iter().filter(|entry| is_file(&entry.item));
        let landed = (0..files.count() as u64).collect();
        send_accept(stream, Vec::new(), landed).await?;
        return wire::write_frame(stream, &Frame::Complete { failure: None }).await;
    }

    let who = Some((from, peer_name.to_string()));
    let names: Vec<String> = offered
        .iter()
        .filter(|entry| !entry.item.path.contains('/'))
        .map(|entry| entry.item.path.clone())
        .collect();
    let bytes: u64 = offered
        .iter()
        .map(|entry| match entry.item.kind {
            ItemKind::File { size } => size,
            _ => 0,
        })
        // Only for the log, and the sizes come from the other computer: they can add up past what
        // a number holds. `prepare` is what refuses such an offer.
        .fold(0, u64::saturating_add);
    let log = |result, detail: &str| {
        activity.record(Direction::Received, who.clone(), names.clone(), bytes, result, detail)
    };
    let folder = receive_folder.to_path_buf();
    let mut keep_alive = KeepAlive::new();
    let prepared = keep_alive
        .during(
            stream,
            in_background(move || prepare(&folder, id, from, offered)),
        )
        .await;
    let Prepared {
        mut transfer,
        resume,
        landed,
        offer_changed,
    } = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            log(ActivityResult::Failed, &format!("{error:#}"));
            return refuse(stream, format!("{error:#}")).await;
        }
    };
    if offer_changed {
        sink.on_event(Event::OfferChanged { from });
    }
    send_accept(stream, resume, landed).await?;

    let flusher = Flusher::start(transfer.journal.clone());
    let stopped = receive_files(stream, &mut keep_alive, &mut transfer)
        .await
        .err();
    drop(flusher);
    let failure = match stopped {
        None => keep_alive.during(stream, finish(&transfer)).await.err(),
        Some(Stop::Failed(error)) => Some(error),
        Some(Stop::Lost(error)) => {
            // What did land stays, and what is still being built waits for the sender's return.
            let _ = sync_receive_folder(&transfer).await;
            announce(&transfer, from, sink);
            note_told(&transfer);
            let _ = flush_journal(&transfer).await;
            return Err(error);
        }
    };
    match failure {
        None => {
            announce(&transfer, from, sink);
            log(ActivityResult::Succeeded, "");
            receiving.remember_finished(id, from, offer);
            wire::write_frame(stream, &Frame::Complete { failure: None }).await
        }
        Some(error) => {
            let reason = format!("{error:#}");
            log(ActivityResult::Failed, &reason);
            discard(&transfer).await;
            let _ = sync_receive_folder(&transfer).await;
            announce(&transfer, from, sink);
            let verdict = Frame::Complete {
                failure: Some(reason.clone()),
            };
            wire::write_frame(stream, &verdict).await?;
            linger(stream).await;
            bail!("A transfer failed: {reason}");
        }
    }
}

/// Sends what is already here, in as many parts as it takes.
async fn send_accept(
    stream: &mut SecureStream,
    resume: Vec<ResumePoint>,
    landed: Vec<u64>,
) -> Result<()> {
    let mut parts: Vec<(Vec<ResumePoint>, Vec<u64>)> = landed
        .chunks(LANDED_PER_PART)
        .map(|part| (Vec::new(), part.to_vec()))
        .collect();
    parts.extend(
        resume
            .chunks(RESUME_POINTS_PER_PART)
            .map(|part| (part.to_vec(), Vec::new())),
    );
    if parts.is_empty() {
        parts.push((Vec::new(), Vec::new()));
    }
    let last = parts.len() - 1;
    for (index, (resume, landed)) in parts.into_iter().enumerate() {
        let accept = OfferReply::Accept {
            resume,
            landed,
            more: index != last,
        };
        wire::write_frame(stream, &Frame::OfferReply(accept)).await?;
    }
    Ok(())
}

/// Chosen text: gathered in memory, handed to the app as an event, never saved or logged.
async fn receive_text(
    stream: &mut SecureStream,
    first: Vec<u8>,
    mut more: bool,
    sink: &dyn EventSink,
) -> Result<()> {
    let mut bytes = first;
    let mut too_long = bytes.len() > wire::MAX_TEXT_BYTES;
    while more && !too_long {
        match wire::read_frame(stream).await? {
            Frame::Text { data, more: next } => {
                bytes.extend_from_slice(&data);
                more = next;
                too_long = bytes.len() > wire::MAX_TEXT_BYTES;
            }
            Frame::StillWorking => {}
            other => bail!("Expected more text, but the other computer sent {}.", other.kind()),
        }
    }
    let failure = if too_long {
        Some("That text is too long to send.".to_string())
    } else {
        match String::from_utf8(bytes) {
            Ok(text) => {
                sink.on_event(Event::TextReceived {
                    from: stream.remote_id(),
                    text,
                });
                None
            }
            Err(_) => Some("The text could not be read.".to_string()),
        }
    };
    wire::write_frame(stream, &Frame::Complete { failure }).await
}

fn is_file(item: &OfferItem) -> bool {
    matches!(item.kind, ItemKind::File { .. })
}

/// Tells an offer from any other, without keeping the whole list.
fn digest_of(offered: &[Offered]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    for entry in offered {
        hasher.update(&(entry.item.path.len() as u64).to_le_bytes());
        hasher.update(entry.item.path.as_bytes());
        hasher.update(&[u8::from(is_file(&entry.item))]);
        if let ItemKind::File { size } = entry.item.kind {
            hasher.update(&size.to_le_bytes());
        }
    }
    *hasher.finalize().as_bytes()
}

/// Tells the sender why the offer can't be taken, then ends the transfer.
async fn refuse(stream: &mut SecureStream, reason: String) -> Result<()> {
    let reply = OfferReply::Refuse {
        reason: reason.clone(),
    };
    wire::write_frame(stream, &Frame::OfferReply(reply)).await?;
    linger(stream).await;
    bail!("Refused an offer: {reason}");
}

async fn linger(stream: &mut SecureStream) {
    let _ = timeout(LINGER, async { while stream.recv().await.is_ok() {} }).await;
}

/// Runs disk work away from the threads that move data.
async fn in_background<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .context("The disk work stopped unexpectedly.")?
}

/// An offered item whose path has passed the checks.
struct Offered {
    item: OfferItem,
    safe: PathBuf,
}

/// Reads the rest of an offer, checking each part as it comes. Nothing past the limits is kept.
/// The inner `Err` is a reason to refuse the offer.
async fn read_offer(
    stream: &mut SecureStream,
    id: TransferId,
    first_items: Vec<OfferItem>,
    first_more: bool,
) -> Result<std::result::Result<Vec<Offered>, String>> {
    let mut offered = Vec::new();
    let mut bytes = 0usize;
    let (mut items, mut more) = (first_items, first_more);
    loop {
        // Otherwise empty parts could go on for ever, without ever reaching a limit.
        if more && items.is_empty() {
            return Ok(Err("The offer was not put together properly.".to_string()));
        }
        for item in items {
            bytes += item.path.len() + OFFER_ITEM_COST;
            if offered.len() >= MAX_OFFER_ITEMS || bytes > MAX_OFFER_BYTES {
                return Ok(Err(
                    "This is too many files for one send. Send them in smaller groups.".to_string(),
                ));
            }
            match safe_relative_path(&item.path) {
                Ok(safe) => offered.push(Offered { item, safe }),
                Err(error) => return Ok(Err(format!("{error:#}"))),
            }
        }
        if !more {
            break;
        }
        (items, more) = match wire::read_frame(stream).await? {
            Frame::Offer {
                transfer_id,
                items,
                more,
            } if transfer_id == id => (items, more),
            _ => return Ok(Err("The offer was not put together properly.".to_string())),
        };
    }
    if offered.is_empty() {
        return Ok(Err("The offer holds nothing.".to_string()));
    }
    Ok(Ok(offered))
}

/// What an offer found, ready for the data.
struct Prepared {
    transfer: Transfer,
    resume: Vec<ResumePoint>,
    landed: Vec<u64>,
    /// This computer held part of a transfer under this id, but the offer has changed.
    offer_changed: bool,
}

/// Makes everything ready for the data. A transfer already here goes on, if the offer is the same
/// and comes from the same computer. Anything else under that id is not mixed with it. Otherwise
/// checks the disk has room, makes the folders and writes the manifest. On an error nothing new is
/// left behind.
fn prepare(folder: &Path, id: TransferId, from: PeerId, offered: Vec<Offered>) -> Result<Prepared> {
    let cant_use = || format!("Could not use the receive folder {}", folder.display());
    make_private_folders(folder).with_context(cant_use)?;

    let root = folder.join(PARTIAL_FOLDER);
    make_working_folder(&root).with_context(cant_use)?;
    let partial = root.join(id.to_string());
    let mut offer_changed = false;
    match read_manifest(&partial, id).with_context(cant_use)? {
        Some(found) if found.manifest.from != from => {
            bail!("That transfer was already started by another computer.");
        }
        Some(found) if found.manifest.is_offer(&offered) => {
            return pick_up(folder, partial, found);
        }
        Some(_) => {
            offer_changed = true;
            clear_out(&partial).with_context(cant_use)?;
        }
        // A start that never reached the point of telling the sender to go ahead.
        None => match fs::remove_dir_all(&partial) {
            Err(error) if error.kind() != ErrorKind::NotFound => {
                return Err(error).with_context(cant_use);
            }
            _ => {}
        },
    }

    let mut total = 0u64;
    for entry in &offered {
        if let ItemKind::File { size } = entry.item.kind {
            total = total
                .checked_add(size)
                .context("There isn't enough space on this computer for that.")?;
        }
    }
    check_room(folder, total)?;
    make_private_folder(&partial).with_context(cant_use)?;

    let partial_manifest = partial.join(MANIFEST);
    let mut transfer = Transfer {
        folder: folder.to_path_buf(),
        partial,
        files: Vec::new(),
        tops: Vec::new(),
        journal: Arc::new(Mutex::new(Journal {
            manifest: partial_manifest,
            lines: Vec::new(),
            temps: Vec::new(),
            parents: HashSet::new(),
            claimed: HashSet::new(),
        })),
        resumed: false,
    };
    let planned = plan_items(&mut transfer, offered).and_then(|items| {
        let tops = transfer
            .tops
            .iter()
            .map(|top| ManifestTop {
                name: top.name.clone(),
                is_folder: top.tree.is_some(),
            })
            .collect();
        write_manifest(
            &transfer.partial,
            &Manifest {
                version: MANIFEST_VERSION,
                transfer_id: id.to_string(),
                from,
                tops,
                items,
            },
        )
    });
    if let Err(error) = planned {
        let _ = fs::remove_dir_all(&transfer.partial);
        return Err(error);
    }
    Ok(Prepared {
        transfer,
        resume: Vec::new(),
        landed: Vec::new(),
        offer_changed,
    })
}

fn check_room(folder: &Path, needed: u64) -> Result<()> {
    let available = fs4::available_space(folder)
        .with_context(|| format!("Could not use the receive folder {}", folder.display()))?;
    if needed > available {
        bail!(
            "There isn't enough space on this computer: it needs {} and {} is free.",
            plain_size(needed),
            plain_size(available)
        );
    }
    Ok(())
}

/// A manifest found on the disk, and the lines after it that can be trusted.
struct Found {
    manifest: Manifest,
    lines: Vec<Landed>,
}

impl Manifest {
    /// Whether this is the same offer, down to the order and every size.
    fn is_offer(&self, offered: &[Offered]) -> bool {
        self.items.len() == offered.len()
            && self
                .items
                .iter()
                .zip(offered)
                .all(|(item, entry)| item.path == entry.item.path && item.kind == entry.item.kind)
    }

    fn file_count(&self) -> usize {
        self.items
            .iter()
            .filter(|item| matches!(item.kind, ItemKind::File { .. }))
            .count()
    }

    /// Nothing later can be thrown off by this.
    fn makes_sense(&self, id: TransferId) -> bool {
        self.version == MANIFEST_VERSION
            && self.transfer_id == id.to_string()
            && self.items.iter().all(|item| item.top < self.tops.len())
    }

    fn allows(&self, line: &Landed) -> bool {
        match line {
            Landed::File { index, .. } => *index < self.file_count(),
            Landed::Folder { top, .. } => self.tops.get(*top).is_some_and(|top| top.is_folder),
            Landed::Told { top } => *top < self.tops.len(),
        }
    }
}

/// Reads what an earlier connection wrote down. `None` means there is nothing to go on with. A
/// last line a crash cut short is taken off the file, so the next line can't join on to it.
fn read_manifest(partial: &Path, id: TransferId) -> io::Result<Option<Found>> {
    let path = partial.join(MANIFEST);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut lines = bytes.split_inclusive(|byte| *byte == b'\n');
    let Some(header) = lines.next() else {
        return Ok(None);
    };
    let manifest = match serde_json::from_slice::<Manifest>(header) {
        Ok(manifest) if manifest.makes_sense(id) => manifest,
        _ => return Ok(None),
    };
    let mut good = header.len();
    let mut landed = Vec::new();
    for line in lines {
        let parsed = serde_json::from_slice::<Landed>(line);
        match parsed {
            Ok(parsed) if line.ends_with(b"\n") && manifest.allows(&parsed) => {
                good += line.len();
                landed.push(parsed);
            }
            _ => break,
        }
    }
    if good < bytes.len() {
        let file = fs::OpenOptions::new().write(true).open(&path)?;
        file.set_len(good as u64)?;
        file.sync_all()?;
    }
    Ok(Some(Found {
        manifest,
        lines: landed,
    }))
}

/// Works out where a transfer stopped, from its manifest and from what is on the disk. A file is
/// landed if a line says so, if its folder has left `tree/`, or if its partial file has a second
/// name. A partial file with one name holds the start of the file, however far it got. The hash of
/// that start is worked out here, on the way, which is why this can take a while.
fn pick_up(folder: &Path, partial: PathBuf, found: Found) -> Result<Prepared> {
    let cant_use = || format!("Could not use the receive folder {}", folder.display());
    let Found { manifest, lines } = found;
    let journal = Arc::new(Mutex::new(Journal {
        manifest: partial.join(MANIFEST),
        lines: Vec::new(),
        temps: Vec::new(),
        parents: HashSet::new(),
        claimed: HashSet::new(),
    }));

    let mut tops: Vec<Top> = manifest
        .tops
        .iter()
        .enumerate()
        .map(|(index, top)| Top {
            name: top.name.clone(),
            tree: top.is_folder.then(|| {
                let root = partial.join(TREE).join(index.to_string());
                TopTree {
                    folders: vec![root.clone()],
                    root,
                }
            }),
            files_to_come: 0,
            landed: None,
            told: false,
        })
        .collect();

    let mut files = Vec::with_capacity(manifest.file_count());
    let mut known_folders = HashSet::new();
    for item in &manifest.items {
        let mut within: PathBuf = item.within.split('/').filter(|p| !p.is_empty()).collect();
        let name = match (item.kind, manifest.tops[item.top].is_folder) {
            (ItemKind::Folder, _) => String::new(),
            (ItemKind::File { .. }, false) => tops[item.top].name.clone(),
            (ItemKind::File { .. }, true) => {
                let name = name_of(&within);
                within.pop();
                name
            }
        };
        let top = &mut tops[item.top];
        if let Some(tree) = top.tree.as_mut() {
            for inside in within.ancestors() {
                let path = tree.root.join(inside);
                if !inside.as_os_str().is_empty() && known_folders.insert(path.clone()) {
                    tree.folders.push(path);
                }
            }
        }
        if let ItemKind::File { size } = item.kind {
            let parent = match &top.tree {
                Some(tree) => tree.root.join(&within),
                None => folder.to_path_buf(),
            };
            files.push(PlannedFile {
                size,
                parent,
                within,
                name,
                top: item.top,
                earlier: Earlier::NoTrace,
            });
        }
    }

    let mut file_lines = HashMap::new();
    for line in lines {
        match line {
            // A later line for the same file is the one that counts.
            Landed::File { index, path } => {
                file_lines.insert(index, path);
            }
            Landed::Folder { top, path } => {
                tops[top].landed = Some(folder.join(path));
                tops[top].tree = None;
            }
            Landed::Told { top } => tops[top].told = true,
        }
    }
    // A top folder gone from `tree/` with no line either moved just before a crash, in which case it
    // is there to be found, or never arrived. It counts as landed only if it can be found.
    for (index, top) in tops.iter_mut().enumerate() {
        let Some(tree) = &top.tree else {
            continue;
        };
        if tree.root.try_exists().with_context(cant_use)? {
            continue;
        }
        let expected: Vec<(PathBuf, u64)> = files
            .iter()
            .enumerate()
            .filter(|(_, file)| file.top == index)
            .map(|(position, file)| {
                let inside = match file_lines.get(&position) {
                    Some(path) => relative_path(path),
                    None => file.within.join(&file.name),
                };
                (inside, file.size)
            })
            .collect();
        if let Some(moved) =
            find_moved_folder(folder, &top.name, &expected).with_context(cant_use)?
        {
            top.landed = Some(moved);
            top.tree = None;
        }
    }
    // A line counts only if the file is really there, since the name can be lost to a power cut.
    // Once the app has been told, it is the person's to move, and a missing name means nothing.
    for (index, path) in file_lines {
        let file = &mut files[index];
        let top = &mut tops[file.top];
        let target = match &top.tree {
            Some(tree) => tree.root.join(relative_path(&path)),
            None if manifest.tops[file.top].is_folder => continue,
            None => folder.join(&path),
        };
        if !top.told && !holds_file(&target, file.size).with_context(cant_use)? {
            continue;
        }
        file.earlier = Earlier::Landed;
        if top.tree.is_none() {
            top.landed = Some(target.clone());
        }
        locked(&journal).claimed.insert(target);
    }

    let mut resume = Vec::new();
    let mut landed = Vec::new();
    let mut needed = 0u64;
    for (index, file) in files.iter_mut().enumerate() {
        let left_tree = manifest.tops[file.top].is_folder && tops[file.top].tree.is_none();
        if left_tree {
            file.earlier = Earlier::Landed;
        }
        if !matches!(file.earlier, Earlier::Landed) {
            let part = partial.join(format!("{index}.part"));
            file.earlier =
                look_at_partial(&part, file, index, &mut tops, &journal).with_context(cant_use)?;
        }
        match &file.earlier {
            Earlier::Landed => landed.push(index as u64),
            Earlier::Partial { have, hasher } => {
                needed += file.size - have;
                resume.push(ResumePoint {
                    index: index as u64,
                    have_bytes: *have,
                    prefix_hash: *hasher.finalize().as_bytes(),
                });
            }
            Earlier::Nothing | Earlier::NoTrace => needed += file.size,
        }
        if !matches!(file.earlier, Earlier::Landed) {
            tops[file.top].files_to_come += 1;
        }
    }

    for top in &tops {
        for inside in top.tree.iter().flat_map(|tree| &tree.folders) {
            make_private_folders(inside).with_context(cant_use)?;
        }
    }
    check_room(folder, needed)?;
    locked(&journal).flush()?;
    Ok(Prepared {
        transfer: Transfer {
            folder: folder.to_path_buf(),
            partial,
            files,
            tops,
            journal,
            resumed: true,
        },
        resume,
        landed,
        offer_changed: false,
    })
}

fn relative_path(path: &str) -> PathBuf {
    path.split('/').filter(|part| !part.is_empty()).collect()
}

/// Whether this is a file of exactly this size. Anything but plain absence is an error, because
/// not being able to look says nothing about whether it is there.
fn holds_file(path: &Path, size: u64) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.is_file() && metadata.len() == size),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// Looks through the names a top folder would have taken for one holding every file expected in it.
/// Names go in order, so the first free one ends the search.
fn find_moved_folder(
    folder: &Path,
    name: &str,
    expected: &[(PathBuf, u64)],
) -> io::Result<Option<PathBuf>> {
    for number in 1..=MAX_NAME_TRIES {
        let candidate = folder.join(numbered(name, number, true));
        let metadata = match fs::symlink_metadata(&candidate) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if !metadata.is_dir() {
            continue;
        }
        let mut whole = true;
        for (inside, size) in expected {
            whole = whole && holds_file(&candidate.join(inside), *size)?;
        }
        if whole {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

/// What an unlanded file's partial file says about it.
fn look_at_partial(
    part: &Path,
    file: &PlannedFile,
    index: usize,
    tops: &mut [Top],
    journal: &Mutex<Journal>,
) -> Result<Earlier> {
    let metadata = match fs::symlink_metadata(part) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Earlier::NoTrace),
        Err(error) => return Err(error.into()),
    };
    if !metadata.is_file() {
        bail!("its working folder holds something unexpected");
    }
    let mut opened = fs::File::open(part)?;
    if link_count(part)? > 1 {
        // Landed, with its line lost. Find out where, for that line and for telling the app.
        let (hasher, _) = hash_prefix(&mut opened, metadata.len())?;
        let found = find_already_landed(
            &file.parent,
            &file.name,
            metadata.len(),
            hasher.finalize().as_bytes(),
            journal,
        )?;
        if let Some(target) = found {
            let path = with_forward_slashes(&file.within.join(name_of(&target)));
            let mut journal = locked(journal);
            journal.claimed.insert(target.clone());
            journal.add(
                &Landed::File { index, path },
                Some(part.to_path_buf()),
                Some(&file.parent),
            )?;
            if tops[file.top].tree.is_none() {
                tops[file.top].landed = Some(target);
            }
        }
        return Ok(Earlier::Landed);
    }
    if metadata.len() == 0 || metadata.len() > file.size {
        fs::remove_file(part)?;
        return Ok(Earlier::NoTrace);
    }
    let (hasher, read) = hash_prefix(&mut opened, metadata.len())?;
    if read != metadata.len() {
        bail!("a partial file could not be read");
    }
    Ok(Earlier::Partial {
        have: read,
        hasher: Box::new(hasher),
    })
}

/// Looks through the names a file would have taken for one that already holds exactly its contents
/// and isn't known to belong to another file. A crash on a disk with no links can leave a file
/// under its final name with nothing to say so, and this is what stops it arriving twice. Names go
/// in order, so the first free one ends the search.
///
/// A file there beforehand with the same name and contents is taken for it too. No copy results,
/// and the only copy there is what the sender was sending, so nothing is lost by that.
fn find_already_landed(
    parent: &Path,
    name: &str,
    size: u64,
    hash: &[u8; 32],
    journal: &Mutex<Journal>,
) -> Result<Option<PathBuf>> {
    for number in 1..=MAX_NAME_TRIES {
        let candidate = parent.join(numbered(name, number, false));
        let metadata = match fs::symlink_metadata(&candidate) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if !metadata.is_file()
            || metadata.len() != size
            || locked(journal).claimed.contains(&candidate)
        {
            continue;
        }
        let Ok(mut opened) = fs::File::open(&candidate) else {
            continue;
        };
        let (hasher, _) = hash_prefix(&mut opened, size)?;
        if hasher.finalize().as_bytes() == hash {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

/// How many names a file has. A disk with no links always says one.
#[cfg(unix)]
fn link_count(path: &Path) -> io::Result<u64> {
    use std::os::unix::fs::MetadataExt;

    Ok(fs::symlink_metadata(path)?.nlink())
}

#[cfg(windows)]
fn link_count(path: &Path) -> io::Result<u64> {
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };

    let file = fs::File::open(path)?;
    // SAFETY: all zeroes is a valid value of this plain struct, the handle is open for the length
    // of the call, and the pointer is to a value that outlives it.
    let (info, read) = unsafe {
        let mut info: BY_HANDLE_FILE_INFORMATION = std::mem::zeroed();
        let read = GetFileInformationByHandle(file.as_raw_handle(), &mut info);
        (info, read)
    };
    if read == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(u64::from(info.nNumberOfLinks))
}

#[cfg(not(any(unix, windows)))]
fn link_count(_path: &Path) -> io::Result<u64> {
    Ok(1)
}

/// Makes the folders in `tree/`, where nothing else can be, and works out where everything goes.
fn plan_items(transfer: &mut Transfer, offered: Vec<Offered>) -> Result<Vec<ManifestItem>> {
    let tree = transfer.partial.join(TREE);
    make_private_folder(&tree).context("Could not make room for the transfer.")?;
    let mut folders: HashMap<PathBuf, PathBuf> = HashMap::new();
    let mut top_folders: HashMap<PathBuf, usize> = HashMap::new();
    let mut manifest = Vec::with_capacity(offered.len());
    for Offered { item, safe } in offered {
        let (top, within) = match item.kind {
            ItemKind::File { size } if safe.components().count() == 1 => {
                let name = name_of(&safe);
                transfer.tops.push(Top {
                    name: name.clone(),
                    tree: None,
                    files_to_come: 1,
                    landed: None,
                    told: false,
                });
                let top = transfer.tops.len() - 1;
                transfer.files.push(PlannedFile {
                    size,
                    parent: transfer.folder.clone(),
                    within: PathBuf::new(),
                    name,
                    top,
                    earlier: Earlier::Nothing,
                });
                (top, PathBuf::new())
            }
            ItemKind::File { size } => {
                let top = top_folder(transfer, &mut top_folders, &safe)?;
                let parent_safe = safe.parent().unwrap_or(Path::new(""));
                let within = make_folders(transfer, top, &mut folders, parent_safe)?;
                let name = name_of(&safe);
                transfer.tops[top].files_to_come += 1;
                transfer.files.push(PlannedFile {
                    size,
                    parent: tree_root(transfer, top).join(&within),
                    within: within.clone(),
                    name: name.clone(),
                    top,
                    earlier: Earlier::Nothing,
                });
                (top, within.join(name))
            }
            ItemKind::Folder => {
                let top = top_folder(transfer, &mut top_folders, &safe)?;
                (top, make_folders(transfer, top, &mut folders, &safe)?)
            }
        };
        manifest.push(ManifestItem {
            path: item.path,
            kind: item.kind,
            top,
            within: with_forward_slashes(&within),
        });
    }
    // A top folder gone from here later says it has landed, so it must not be lost to a power cut.
    sync_folder(&tree).context("Could not make room for the transfer.")?;
    Ok(manifest)
}

/// The entry in `tops` for the folder at the top of `safe`, made the first time it comes up. It is
/// numbered under `tree/`, so its offered name means nothing until it lands.
fn top_folder(
    transfer: &mut Transfer,
    top_folders: &mut HashMap<PathBuf, usize>,
    safe: &Path,
) -> Result<usize> {
    let first: PathBuf = safe.components().take(1).collect();
    if let Some(top) = top_folders.get(&first) {
        return Ok(*top);
    }
    let top = transfer.tops.len();
    let root = transfer.partial.join(TREE).join(top.to_string());
    make_private_folder(&root).context("Could not make room for the transfer.")?;
    transfer.tops.push(Top {
        name: name_of(&first),
        tree: Some(TopTree {
            folders: vec![root.clone()],
            root,
        }),
        files_to_come: 0,
        landed: None,
        told: false,
    });
    top_folders.insert(first, top);
    Ok(top)
}

fn tree_root(transfer: &Transfer, top: usize) -> PathBuf {
    transfer.tops[top]
        .tree
        .as_ref()
        .map(|tree| tree.root.clone())
        .unwrap_or_default()
}

/// Makes each folder of `safe` below its top that this transfer hasn't made yet, and returns where
/// it ended up, relative to the top. Two names the disk can't tell apart stay two folders.
fn make_folders(
    transfer: &mut Transfer,
    top: usize,
    folders: &mut HashMap<PathBuf, PathBuf>,
    safe: &Path,
) -> Result<PathBuf> {
    let root = tree_root(transfer, top);
    let mut offered = PathBuf::new();
    let mut within = PathBuf::new();
    for (depth, name) in safe.components().enumerate() {
        offered.push(name);
        if depth == 0 {
            continue;
        }
        if let Some(known) = folders.get(&offered) {
            within.clone_from(known);
            continue;
        }
        let name = name.as_os_str().to_string_lossy();
        let chosen = make_new_folder(&root.join(&within), &name)?;
        within.push(chosen);
        if let Some(tree) = transfer.tops[top].tree.as_mut() {
            tree.folders.push(root.join(&within));
        }
        folders.insert(offered.clone(), within.clone());
    }
    Ok(within)
}

/// Makes a folder under a name nothing else has, and returns that name.
fn make_new_folder(parent: &Path, name: &str) -> Result<String> {
    for number in 1..=MAX_NAME_TRIES {
        let chosen = numbered(name, number, true);
        match make_private_folder(&parent.join(&chosen)) {
            Ok(()) => return Ok(chosen),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => {
                return Err(error).with_context(|| format!("Could not make the folder {name}."));
            }
        }
    }
    bail!("Too many things are already called {name}.")
}

fn name_of(safe: &Path) -> String {
    safe.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn with_forward_slashes(path: &Path) -> String {
    let parts: Vec<_> = path
        .components()
        .filter_map(|part| match part {
            Component::Normal(name) => Some(name.to_string_lossy()),
            _ => None,
        })
        .collect();
    parts.join("/")
}

/// Written whole or not at all, and on the disk before the sender is told to start.
fn write_manifest(partial: &Path, manifest: &Manifest) -> Result<()> {
    let cant_write = "Could not write down the transfer.";
    let temporary = partial.join("manifest.new");
    let file = create_private_file(&temporary).context(cant_write)?;
    let mut writer = BufWriter::new(file);
    serde_json::to_writer(&mut writer, manifest).context(cant_write)?;
    writer.write_all(b"\n").context(cant_write)?;
    let file = writer.into_inner().context(cant_write)?;
    file.sync_all().context(cant_write)?;
    drop(file);
    fs::rename(&temporary, partial.join(MANIFEST)).context(cant_write)?;
    sync_folder(partial).context(cant_write)
}

/// Takes every file off the line, in the order offered. No answer goes back between them, except
/// to say the work goes on. Each folder moves into place the moment its last file is done.
async fn receive_files(
    stream: &mut SecureStream,
    keep_alive: &mut KeepAlive,
    transfer: &mut Transfer,
) -> Result<(), Stop> {
    // Folders with no files in them are already whole.
    for top in 0..transfer.tops.len() {
        land_folder_if_whole(stream, keep_alive, transfer, top)
            .await
            .map_err(Stop::Failed)?;
    }
    for index in 0..transfer.files.len() {
        let earlier = std::mem::replace(&mut transfer.files[index].earlier, Earlier::Landed);
        if matches!(earlier, Earlier::Landed) {
            continue;
        }
        let landed = receive_file(stream, keep_alive, transfer, index, earlier).await?;
        let top = transfer.files[index].top;
        transfer.tops[top].files_to_come -= 1;
        if transfer.tops[top].tree.is_none() {
            transfer.tops[top].landed = Some(landed);
        }
        land_folder_if_whole(stream, keep_alive, transfer, top)
            .await
            .map_err(Stop::Failed)?;
    }
    Ok(())
}

async fn land_folder_if_whole(
    stream: &mut SecureStream,
    keep_alive: &mut KeepAlive,
    transfer: &mut Transfer,
    index: usize,
) -> Result<()> {
    let top = &mut transfer.tops[index];
    if top.files_to_come > 0 || top.landed.is_some() {
        return Ok(());
    }
    let Some(tree) = top.tree.take() else {
        return Ok(());
    };
    let name = top.name.clone();
    let folder = transfer.folder.clone();
    let journal = transfer.journal.clone();
    let landed = keep_alive
        .during(
            stream,
            in_background(move || land_folder(&tree, &folder, &journal, index, &name)),
        )
        .await?;
    transfer.tops[index].landed = Some(landed);
    Ok(())
}

/// Moves a whole folder into the receive folder, under the first name free right now. What is in
/// it is on the disk first, so the folder is whole the moment it can be seen. If a crash comes
/// after the move and before its line reaches the disk, the folder has left `tree/` with every
/// file landed: that absence says the same thing.
fn land_folder(
    tree: &TopTree,
    folder: &Path,
    journal: &Mutex<Journal>,
    top: usize,
    name: &str,
) -> Result<PathBuf> {
    let cant_finish = || format!("Could not finish saving {name}");
    for inside in &tree.folders {
        sync_folder(inside).with_context(cant_finish)?;
    }
    for number in 1..=MAX_NAME_TRIES {
        let chosen = numbered(name, number, true);
        let target = folder.join(&chosen);
        if rename_no_overwrite(&tree.root, &target).with_context(cant_finish)? {
            sync_folder(folder).with_context(cant_finish)?;
            locked(journal).add(&Landed::Folder { top, path: chosen }, None, None)?;
            return Ok(target);
        }
    }
    bail!("Too many things are already called {name}.")
}

/// The next thing the other computer has to say about the data. The line going is one thing, and
/// the other computer sending what can't be read is quite another: it is there and well, so it
/// hears a verdict. Word that it is still at it answers nothing.
async fn next_frame(stream: &mut SecureStream, keep_alive: &mut KeepAlive) -> Result<Frame, Stop> {
    loop {
        let message = stream.recv().await.map_err(Stop::Lost)?;
        keep_alive.beat(stream).await;
        match wire::decode(&message).map_err(Stop::Failed)? {
            Frame::StillWorking => {}
            frame => return Ok(frame),
        }
    }
}

/// Opens a partial file. `from` is what is to be kept of it. Anything else there goes.
fn open_part(temp: &Path, from: Option<u64>, resumed: bool) -> Result<fs::File> {
    if let Some(have) = from {
        let mut file = fs::OpenOptions::new().write(true).open(temp)?;
        if file.metadata()?.len() != have {
            bail!("the partial file changed while it was waiting");
        }
        file.seek(SeekFrom::End(0))?;
        return Ok(file);
    }
    if resumed {
        match fs::remove_file(temp) {
            Err(error) if error.kind() != ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    Ok(create_private_file(temp)?)
}

/// Takes one file. `Ok` means it is whole, marked, and under its final name.
async fn receive_file(
    stream: &mut SecureStream,
    keep_alive: &mut KeepAlive,
    transfer: &Transfer,
    index: usize,
    earlier: Earlier,
) -> Result<PathBuf, Stop> {
    let planned = &transfer.files[index];
    let name = planned.name.clone();
    let failed = |error: anyhow::Error| Stop::Failed(error);
    let cant_save = || format!("Could not save {name}");
    let not_sent_properly = || failed(anyhow!("{name}: the data was not sent properly."));

    let no_trace = matches!(earlier, Earlier::NoTrace);
    let carrying_on = match earlier {
        Earlier::Partial { have, hasher } => match next_frame(stream, keep_alive).await? {
            Frame::ResumeFrom { from } if from == have => Some((have, *hasher)),
            Frame::ResumeFrom { from: 0 } => None,
            _ => return Err(not_sent_properly()),
        },
        _ => None,
    };
    let (mut received, mut hasher) = carrying_on.unwrap_or_else(|| (0, blake3::Hasher::new()));

    let temp = transfer.partial.join(format!("{index}.part"));
    let opening = temp.clone();
    let from = (received > 0).then_some(received);
    let resumed = transfer.resumed;
    let opened = keep_alive
        .during(
            stream,
            in_background(move || open_part(&opening, from, resumed)),
        )
        .await
        .with_context(cant_save)
        .map_err(failed)?;
    let mut file = File::from_std(opened);

    let mut unflushed = 0u64;
    let hash = loop {
        let frame = match next_frame(stream, keep_alive).await {
            Ok(frame) => frame,
            Err(stop) => {
                // So the length of what is kept is the length of what arrived.
                let _ = file.flush().await;
                return Err(stop);
            }
        };
        match frame {
            Frame::FileChunk { data } => {
                if data.is_empty() {
                    return Err(not_sent_properly());
                }
                received += data.len() as u64;
                if received > planned.size {
                    return Err(failed(anyhow!(
                        "{name}: more data arrived than was offered."
                    )));
                }
                hasher.update(&data);
                file.write_all(&data)
                    .await
                    .with_context(cant_save)
                    .map_err(failed)?;
                unflushed += data.len() as u64;
                if unflushed >= DATA_FLUSH_EVERY {
                    unflushed = 0;
                    keep_alive
                        .during(stream, file.sync_data())
                        .await
                        .with_context(cant_save)
                        .map_err(failed)?;
                }
            }
            Frame::FileEnd { hash } => break hash,
            _ => return Err(not_sent_properly()),
        }
    };
    if received != planned.size {
        return Err(failed(anyhow!(
            "{name}: less data arrived than was offered."
        )));
    }
    if *hasher.finalize().as_bytes() != hash {
        return Err(failed(anyhow!("{name} arrived damaged.")));
    }

    file.flush().await.with_context(cant_save).map_err(failed)?;
    let marking = temp.clone();
    keep_alive
        .during(
            stream,
            in_background(move || filemark::mark_received(&marking)),
        )
        .await
        .map_err(failed)?;
    keep_alive
        .during(stream, file.sync_all())
        .await
        .with_context(cant_save)
        .map_err(failed)?;
    drop(file);

    let parent = planned.parent.clone();
    let within = planned.within.clone();
    let journal = transfer.journal.clone();
    let saving = name.clone();
    let size = planned.size;
    keep_alive
        .during(
            stream,
            in_background(move || {
                let already = if no_trace {
                    find_already_landed(&parent, &saving, size, &hash, &journal)?
                } else {
                    None
                };
                let target = match &already {
                    Some(target) => {
                        fs::remove_file(&temp)?;
                        target.clone()
                    }
                    None => give_final_name(&temp, &parent, &saving)?,
                };
                let path = with_forward_slashes(&within.join(name_of(&target)));
                let mut journal = locked(&journal);
                if resumed {
                    journal.claimed.insert(target.clone());
                }
                let leftover = already.is_none().then_some(temp);
                journal.add(&Landed::File { index, path }, leftover, Some(&parent))?;
                Ok(target)
            }),
        )
        .await
        .with_context(cant_save)
        .map_err(failed)
}

/// Gives a finished partial file a second name, its final one, the first one free. Never replaces
/// anything. On a disk with no links the partial file's own name is gone afterwards.
fn give_final_name(temp: &Path, parent: &Path, name: &str) -> Result<PathBuf> {
    for number in 1..=MAX_NAME_TRIES {
        let target = parent.join(numbered(name, number, false));
        // A hard link fails when the name is taken, where a rename would replace what is there.
        match fs::hard_link(temp, &target) {
            Ok(()) => return Ok(target),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            // Some disks have no links.
            Err(_) => {
                if place_by_reservation(temp, &target)? {
                    return Ok(target);
                }
            }
        }
    }
    bail!("Too many things are already called {name}.")
}

/// For disks without links: takes the name with an empty file nobody else can have made, then
/// moves the data over that file. Returns false, touching nothing, if the name is taken.
pub fn place_by_reservation(temp: &Path, target: &Path) -> Result<bool> {
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)
    {
        Ok(reservation) => drop(reservation),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => return Ok(false),
        Err(error) => return Err(error.into()),
    }
    if let Err(error) = fs::rename(temp, target) {
        let _ = fs::remove_file(target);
        return Err(error.into());
    }
    Ok(true)
}

/// Moves a folder to a new name in the same disk. Returns false, touching nothing, if anything at
/// all has that name.
#[cfg(target_os = "macos")]
pub fn rename_no_overwrite(from: &Path, to: &Path) -> io::Result<bool> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_from = CString::new(from.as_os_str().as_bytes())?;
    let c_to = CString::new(to.as_os_str().as_bytes())?;
    // SAFETY: both are valid NUL-terminated strings that outlive the call.
    let result = unsafe { libc::renamex_np(c_from.as_ptr(), c_to.as_ptr(), libc::RENAME_EXCL) };
    if result == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::EEXIST) => Ok(false),
        // Disks such as exFAT don't offer this.
        Some(errno) if not_offered(errno) => rename_by_reservation(from, to),
        _ => Err(error),
    }
}

/// Whether a system error means this disk doesn't offer the call, rather than that the call
/// failed. By raw number, because Rust has no error kind of its own for some of these.
#[cfg(unix)]
pub fn not_offered(errno: i32) -> bool {
    errno == libc::ENOTSUP
        || errno == libc::EOPNOTSUPP
        || errno == libc::ENOSYS
        || errno == libc::EINVAL
}

/// Moves a folder to a new name in the same disk. Returns false, touching nothing, if anything at
/// all has that name. Without the replace flag, Windows refuses a name already taken.
#[cfg(windows)]
pub fn rename_no_overwrite(from: &Path, to: &Path) -> io::Result<bool> {
    use std::os::windows::ffi::OsStrExt;

    use windows_sys::Win32::Storage::FileSystem::{MOVEFILE_WRITE_THROUGH, MoveFileExW};

    // This call has the old limit on path length unless the paths are written the long way, which
    // is what canonicalize gives. The target doesn't exist yet, so its parent is what is resolved.
    let parent = to.parent().ok_or(ErrorKind::InvalidInput)?;
    let name = to.file_name().ok_or(ErrorKind::InvalidInput)?;
    let wide = |path: &Path| -> Vec<u16> { path.as_os_str().encode_wide().chain([0]).collect() };
    let wide_from = wide(&fs::canonicalize(from)?);
    let wide_to = wide(&fs::canonicalize(parent)?.join(name));
    let mut tries = 0;
    loop {
        // SAFETY: both are valid NUL-terminated UTF-16 strings that outlive the call.
        let moved =
            unsafe { MoveFileExW(wide_from.as_ptr(), wide_to.as_ptr(), MOVEFILE_WRITE_THROUGH) };
        if moved != 0 {
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        match error.kind() {
            ErrorKind::AlreadyExists => return Ok(false),
            // A virus scanner or the search indexer is looking at a file just written. It lets go
            // soon, and until then the folder can't move.
            _ if is_held_open(&error) && tries < MOVE_RETRIES => {
                tries += 1;
                std::thread::sleep(MOVE_RETRY_WAIT);
            }
            _ => return Err(error),
        }
    }
}

/// The two errors Windows gives when something else has a file open.
#[cfg(windows)]
fn is_held_open(error: &io::Error) -> bool {
    const ERROR_SHARING_VIOLATION: i32 = 32;

    error.kind() == ErrorKind::PermissionDenied
        || error.raw_os_error() == Some(ERROR_SHARING_VIOLATION)
}

#[cfg(windows)]
const MOVE_RETRIES: u32 = 40;
#[cfg(windows)]
const MOVE_RETRY_WAIT: Duration = Duration::from_millis(250);

#[cfg(all(unix, not(target_os = "macos")))]
pub fn rename_no_overwrite(from: &Path, to: &Path) -> io::Result<bool> {
    rename_by_reservation(from, to)
}

/// For where no direct call exists: takes the name with an empty folder nobody else can have
/// made, then moves over it. A move can only replace a folder that is empty, so this can't lose
/// anything even if something else gets in between. Returns false if the name is taken.
#[cfg(unix)]
pub fn rename_by_reservation(from: &Path, to: &Path) -> io::Result<bool> {
    match make_private_folder(to) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => return Ok(false),
        Err(error) => return Err(error),
    }
    if let Err(error) = fs::rename(from, to) {
        let _ = fs::remove_dir(to);
        return Err(error);
    }
    Ok(true)
}

/// Everything landed: makes the names durable and clears the working files.
async fn finish(transfer: &Transfer) -> Result<()> {
    sync_receive_folder(transfer).await?;
    // Every file is whole and durable by now, so if this fails the verdict is still true.
    let _ = flush_journal(transfer).await;
    let partial = transfer.partial.clone();
    // Nor does this change it. A leftover is only an unused folder.
    let _ = in_background(move || Ok(fs::remove_dir_all(&partial)?)).await;
    Ok(())
}

async fn flush_journal(transfer: &Transfer) -> Result<()> {
    let journal = transfer.journal.clone();
    in_background(move || locked(&journal).flush()).await
}

/// Forces the names at the top of the receive folder to the disk, so a `Complete` will survive a
/// power cut. Once per transfer, not once per file. What is inside a folder went to the disk
/// before that folder moved.
async fn sync_receive_folder(transfer: &Transfer) -> Result<()> {
    let folder = transfer.folder.clone();
    in_background(move || sync_folder(&folder).context("Could not finish saving to the disk."))
        .await
}

/// Removes a transfer's working folder. The manifest goes first and on its own, so that a crash
/// partway can only leave a folder with no manifest, which means nothing. A manifest left beside a
/// half-removed `tree/` would make a folder that never arrived look as if it had landed.
fn clear_out(partial: &Path) -> io::Result<()> {
    let gone_already = |error: &io::Error| error.kind() == ErrorKind::NotFound;
    match fs::remove_file(partial.join(MANIFEST)) {
        Err(error) if !gone_already(&error) => return Err(error),
        _ => {}
    }
    match sync_folder(partial) {
        Err(error) if !gone_already(&error) => return Err(error),
        _ => {}
    }
    match fs::remove_dir_all(partial) {
        Err(error) if !gone_already(&error) => Err(error),
        _ => Ok(()),
    }
}

/// Clears working folders nobody has touched for `older_than`, abandoned ones included. A folder
/// counts as touched when it or anything directly inside it changed. Finished files are not here.
pub fn sweep_old_partials(
    folder: &Path,
    now: std::time::SystemTime,
    older_than: std::time::Duration,
) {
    let root = folder.join(PARTIAL_FOLDER);
    // Only this app's own real folder: a link here could lead to originals or finished files.
    if !fs::symlink_metadata(&root).is_ok_and(|meta| meta.is_dir()) {
        return;
    }
    let Ok(read) = fs::read_dir(&root) else {
        return;
    };
    for item in read.flatten() {
        let path = item.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_dir() {
            continue;
        }
        let mut newest = meta.modified().ok();
        if let Ok(inside) = fs::read_dir(&path) {
            for child in inside.flatten() {
                if let Ok(time) = child.metadata().and_then(|m| m.modified()) {
                    newest = newest.max(Some(time));
                }
            }
        }
        let old = newest
            .is_some_and(|time| now.duration_since(time).is_ok_and(|age| age >= older_than));
        if old {
            let _ = clear_out(&path);
        }
    }
}

/// Throws away a transfer that can't go on, including any folder not yet whole. What already has
/// its final name stays: it arrived whole.
async fn discard(transfer: &Transfer) {
    let partial = transfer.partial.clone();
    let journal = transfer.journal.clone();
    let _ = in_background(move || {
        locked(&journal).forget();
        Ok(clear_out(&partial)?)
    })
    .await;
}

/// Tells the app what has landed at the top of the receive folder.
fn announce(transfer: &Transfer, from: PeerId, sink: &dyn EventSink) {
    let paths: Vec<PathBuf> = transfer
        .tops
        .iter()
        .filter(|top| !top.told)
        .filter_map(|top| top.landed.clone())
        .collect();
    if !paths.is_empty() {
        sink.on_event(Event::ItemsReceived { from, paths });
    }
}

/// Writes down that the app has heard, so a resumed transfer doesn't say it all over again. After a
/// crash before this, the app hears it twice, which beats not hearing it.
fn note_told(transfer: &Transfer) {
    let mut journal = locked(&transfer.journal);
    for (top, entry) in transfer.tops.iter().enumerate() {
        if entry.landed.is_some() && !entry.told {
            let _ = journal.add(&Landed::Told { top }, None, None);
        }
    }
}

fn plain_size(bytes: u64) -> String {
    const UNITS: [&str; 6] = ["bytes", "KB", "MB", "GB", "TB", "PB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1000.0 && unit < UNITS.len() - 1 {
        value /= 1000.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} bytes")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// `.nearby-partial` itself. Only ever a real folder of this app's: a link here would send
/// everything somewhere else.
fn make_working_folder(root: &Path) -> io::Result<()> {
    match make_private_folder(root) {
        Err(error) if error.kind() != ErrorKind::AlreadyExists => return Err(error),
        _ => {}
    }
    if !fs::symlink_metadata(root)?.is_dir() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "its working folder is not a real folder",
        ));
    }
    hide(root);
    Ok(())
}

#[cfg(unix)]
fn make_private_folder(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;

    fs::DirBuilder::new().mode(0o700).create(path)
}

#[cfg(not(unix))]
fn make_private_folder(path: &Path) -> io::Result<()> {
    fs::create_dir(path)
}

/// The receive folder itself and anything above it that is missing.
#[cfg(unix)]
fn make_private_folders(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;

    fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(path)
}

#[cfg(not(unix))]
fn make_private_folders(path: &Path) -> io::Result<()> {
    fs::create_dir_all(path)
}

/// A new file only its owner can read, and nobody can run. Nothing about the sender's copy
/// carries over.
fn create_private_file(path: &Path) -> io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        options.mode(0o600);
    }
    options.open(path)
}

/// Writes a folder's list of names to the disk. Some file systems can't do this for a folder, and
/// that isn't a reason to fail a transfer.
#[cfg(unix)]
fn sync_folder(path: &Path) -> io::Result<()> {
    match fs::File::open(path)?.sync_all() {
        Err(error) if error.raw_os_error().is_some_and(not_offered) => Ok(()),
        result => result,
    }
}

/// NTFS keeps its own journal of names, and a folder can only be flushed through a handle opened
/// in a special way that not every disk allows. So this is a best effort.
#[cfg(windows)]
fn sync_folder(path: &Path) -> io::Result<()> {
    use std::os::windows::fs::OpenOptionsExt;

    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS;

    let folder = fs::OpenOptions::new()
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path);
    if let Ok(folder) = folder {
        let _ = folder.sync_all();
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn sync_folder(_path: &Path) -> io::Result<()> {
    Ok(())
}

/// A leading dot already hides it on a Mac. Only cosmetic, so a failure here doesn't matter.
#[cfg(windows)]
fn hide(path: &Path) {
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::fs::MetadataExt;

    use windows_sys::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_HIDDEN, SetFileAttributesW};

    let Ok(metadata) = fs::metadata(path) else {
        return;
    };
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    // SAFETY: `wide` is a valid NUL-terminated UTF-16 string that outlives the call.
    unsafe {
        SetFileAttributesW(
            wide.as_ptr(),
            metadata.file_attributes() | FILE_ATTRIBUTE_HIDDEN,
        );
    }
}

#[cfg(not(windows))]
fn hide(_path: &Path) {}
