//! The sending side of a transfer. Only ever reads the sources.

use std::collections::{HashMap, HashSet};
use std::io::{self, ErrorKind, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, anyhow, bail};
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::time::{sleep, timeout};

use crate::names::{MAX_DEPTH, MAX_PATH_BYTES, numbered};
use crate::secure::SecureStream;
use crate::transfer::hash_prefix;
use crate::types::BlockReason;
use crate::wire::{
    self, CHUNK_SIZE, Frame, ItemKind, KEEP_ALIVE_EVERY, MAX_OFFER_BYTES, MAX_OFFER_ITEMS,
    OFFER_ITEM_COST, OfferItem, OfferReply, PROTOCOL_VERSION, ResumePoint, TransferId,
    clean_reason,
};

/// How much of an offer goes in one frame. Each item fits, since a path can't pass
/// [`MAX_PATH_BYTES`], and the frame stays well inside one Noise message.
const OFFER_PART_BYTES: usize = 48 * 1024;
/// How long a sender that has stopped tries to say so, over a line that may be stuck.
const ABANDON_WAIT: Duration = Duration::from_secs(5);

/// Everything one send will offer, worked out before any connection is made.
pub struct SendPlan {
    pub transfer_id: TransferId,
    pub items: Vec<PlanItem>,
    /// What was left out: links and other special entries. They are never followed or opened.
    pub skipped: Vec<PathBuf>,
}

pub struct PlanItem {
    pub offer: OfferItem,
    pub source: PathBuf,
    /// When the source last changed, as of making the plan.
    modified: Option<SystemTime>,
}

/// Walks the paths, and everything under the folders among them. A folder that can't be read
/// fails the whole send rather than quietly leaving files out.
pub fn plan(paths: &[PathBuf]) -> Result<SendPlan> {
    let mut random = [0u8; 16];
    getrandom::fill(&mut random).context("Could not get random bytes.")?;
    let mut plan = SendPlan {
        transfer_id: TransferId(random),
        items: Vec::new(),
        skipped: Vec::new(),
    };
    let mut offer_bytes = 0;
    let mut top_names = HashSet::new();
    let mut waiting = Vec::new();
    for path in paths {
        let name = top_name(path)?;
        let metadata = read_metadata(path)?;
        if !metadata.is_file() && !metadata.is_dir() {
            plan.skipped.push(path.clone());
            continue;
        }
        // Two sources can share a name. Sent as they are, they would be one folder over there.
        let number = (1..)
            .find(|number| {
                top_names.insert(numbered(&name, *number, metadata.is_dir()).to_lowercase())
            })
            .unwrap_or(1);
        let name = numbered(&name, number, metadata.is_dir());
        plan.add(path, name.clone(), &metadata, &mut offer_bytes)?;
        if metadata.is_dir() {
            waiting.push((path.clone(), name, 1));
        }
    }
    while let Some((folder, wire_path, depth)) = waiting.pop() {
        let cant_read = || format!("Could not read the folder {}.", folder.display());
        let mut entries = std::fs::read_dir(&folder)
            .with_context(cant_read)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<std::io::Result<Vec<_>>>()
            .with_context(cant_read)?;
        // The same order every time, and each folder's items before what is deeper down.
        entries.sort();
        for path in entries {
            let metadata = read_metadata(&path)?;
            if !metadata.is_file() && !metadata.is_dir() {
                plan.skipped.push(path);
                continue;
            }
            let name = wire_name(path.file_name().unwrap_or_default());
            let item_path = format!("{wire_path}/{name}");
            if depth >= MAX_DEPTH {
                bail!("{} is too many folders deep to send.", path.display());
            }
            plan.add(&path, item_path.clone(), &metadata, &mut offer_bytes)?;
            if metadata.is_dir() {
                waiting.push((path, item_path, depth + 1));
            }
        }
    }
    Ok(plan)
}

impl SendPlan {
    fn add(
        &mut self,
        source: &Path,
        path: String,
        metadata: &std::fs::Metadata,
        offer_bytes: &mut usize,
    ) -> Result<()> {
        if path.len() > MAX_PATH_BYTES {
            bail!("The path of {} is too long to send.", source.display());
        }
        *offer_bytes += path.len() + OFFER_ITEM_COST;
        if self.items.len() >= MAX_OFFER_ITEMS || *offer_bytes > MAX_OFFER_BYTES {
            bail!("This is too many files for one send. Send them in smaller groups.");
        }
        let kind = if metadata.is_dir() {
            ItemKind::Folder
        } else {
            ItemKind::File {
                size: metadata.len(),
            }
        };
        self.items.push(PlanItem {
            offer: OfferItem { path, kind },
            source: source.to_path_buf(),
            modified: metadata.modified().ok(),
        });
        Ok(())
    }
}

/// Looks at the entry itself. A link is never followed.
fn read_metadata(path: &Path) -> Result<std::fs::Metadata> {
    std::fs::symlink_metadata(path).with_context(|| format!("Could not read {}.", path.display()))
}

/// The name a path was given, even when it was written as `.` or `folder/..`.
fn top_name(path: &Path) -> Result<String> {
    let name = match path.file_name() {
        Some(name) => name.to_owned(),
        None => path
            .canonicalize()
            .with_context(|| format!("Could not read {}.", path.display()))?
            .file_name()
            .with_context(|| format!("{} has no name to send it under.", path.display()))?
            .to_owned(),
    };
    Ok(wire_name(&name))
}

/// A name as it goes on the wire. On the wire a `/` separates and a backslash means trouble, so
/// a backslash that is really part of a Mac name is replaced here, where it is known to be
/// innocent. A name that isn't valid text is sent as close as text allows.
fn wire_name(name: &std::ffi::OsStr) -> String {
    name.to_string_lossy().replace('\\', "_")
}

/// How a send ended, when it ended in a way that isn't a failure. A failure is an `Err`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The receiver confirmed it holds all of it, whole.
    Done,
    /// The line went, or an earlier connection for this transfer is still being given up on. Send
    /// the same plan again and it picks up where it stopped.
    Interrupted,
    /// A source changed or went away. Going on would mean reporting something that isn't so, and
    /// the receiver has been told to throw away what is not yet whole.
    Blocked(BlockReason),
}

/// How a send stopped short.
enum Stop {
    Lost,
    Blocked(BlockReason),
    Failed(anyhow::Error),
}

impl From<anyhow::Error> for Stop {
    fn from(error: anyhow::Error) -> Stop {
        Stop::Failed(error)
    }
}

/// Sends everything in the plan, leaving out what the receiver already has. A file partly there
/// goes on from where it stopped if its source still starts the same way, and from the beginning
/// if not. With `resume` false, every partly-there file goes from the beginning. Either way, what
/// the receiver says has landed stays landed, because nothing can replace it.
///
/// A line lost before the greeting is [`Outcome::Interrupted`]; a wrong greeting is an `Err`.
pub async fn run(stream: &mut SecureStream, plan: &SendPlan, resume: bool) -> Result<Outcome> {
    run_reporting(stream, plan, resume, &mut |_, _| {}).await
}

/// Counts bytes handled in one attempt and tells `report(done, total)` after each step. Bytes the
/// receiver already held count as handled. `done` only goes up and never passes `total`.
struct Progress<'a> {
    total: u64,
    done: u64,
    report: &'a mut (dyn FnMut(u64, u64) + Send),
}

impl Progress<'_> {
    fn advance(&mut self, bytes: u64) {
        self.done = self.done.saturating_add(bytes).min(self.total);
        (self.report)(self.done, self.total);
    }
}

/// Like [`run`], and calls `report(done, total)` as bytes are handled, once per chunk and once at
/// the end with `done == total`. The caller decides how often to pass that on.
pub async fn run_reporting(
    stream: &mut SecureStream,
    plan: &SendPlan,
    resume: bool,
    report: &mut (dyn FnMut(u64, u64) + Send),
) -> Result<Outcome> {
    // A line lost before the greeting is a blip, not a refusal: the send waits and tries again.
    if wire::write_frame(
        stream,
        &Frame::Hello {
            version: PROTOCOL_VERSION,
        },
    )
    .await
    .is_err()
    {
        return Ok(Outcome::Interrupted);
    }
    let Ok(greeting) = wire::read_frame(stream).await else {
        return Ok(Outcome::Interrupted);
    };
    match greeting {
        Frame::Hello {
            version: PROTOCOL_VERSION,
        } => {}
        Frame::Hello { .. } => bail!("The other computer runs a different version of the app."),
        _ => bail!("The other computer did not greet this one properly."),
    }

    match send_everything(stream, plan, resume, report).await {
        Ok(()) => Ok(Outcome::Done),
        Err(Stop::Lost) => Ok(Outcome::Interrupted),
        Err(Stop::Blocked(reason)) => {
            abandon(stream).await;
            Ok(Outcome::Blocked(reason))
        }
        Err(Stop::Failed(error)) => {
            abandon(stream).await;
            Err(error)
        }
    }
}

/// Sends chosen text. It travels as its own frames, is answered with one final word, and is never
/// written to disk. Nothing here keeps the text after it returns.
pub async fn run_text(stream: &mut SecureStream, text: &str) -> Result<()> {
    wire::write_frame(
        stream,
        &Frame::Hello {
            version: PROTOCOL_VERSION,
        },
    )
    .await?;
    match wire::read_frame(stream).await? {
        Frame::Hello {
            version: PROTOCOL_VERSION,
        } => {}
        Frame::Hello { .. } => bail!("The other computer runs a different version of the app."),
        _ => bail!("The other computer did not greet this one properly."),
    }
    let parts: Vec<&[u8]> = text.as_bytes().chunks(wire::TEXT_PART).collect();
    let last = parts.len().saturating_sub(1);
    for (index, part) in parts.iter().enumerate() {
        let frame = Frame::Text {
            data: part.to_vec(),
            more: index < last,
        };
        wire::write_frame(stream, &frame).await?;
    }
    loop {
        match wire::read_frame(stream).await? {
            Frame::StillWorking => {}
            Frame::Complete { failure: None } => return Ok(()),
            Frame::Complete {
                failure: Some(reason),
            } => return Err(failed(&reason)),
            other => bail!(
                "The other computer gave no final answer; it sent {}.",
                other.kind()
            ),
        }
    }
}

/// Best effort: if this doesn't arrive, what the receiver holds waits to be cleared by age.
async fn abandon(stream: &mut SecureStream) {
    let _ = timeout(ABANDON_WAIT, wire::write_frame(stream, &Frame::Abandon)).await;
}

async fn send_everything(
    stream: &mut SecureStream,
    plan: &SendPlan,
    resume: bool,
    report: &mut (dyn FnMut(u64, u64) + Send),
) -> Result<(), Stop> {
    let files: Vec<(&PlanItem, u64)> = plan
        .items
        .iter()
        .filter_map(|item| match item.offer.kind {
            ItemKind::File { size } => Some((item, size)),
            ItemKind::Folder => None,
        })
        .collect();

    let mut progress = Progress {
        total: files.iter().map(|(_, size)| *size).sum(),
        done: 0,
        report,
    };
    send_offer(stream, plan, &files).await?;
    let earlier = read_reply(stream, &files).await?;

    for (index, (item, size)) in files.iter().enumerate() {
        if earlier.landed.contains(&(index as u64)) {
            check_not_changed_since_plan(item, *size).await?;
            progress.advance(*size);
        } else {
            let point = earlier.resume.get(&(index as u64));
            send_file(stream, item, *size, point, resume, &mut progress).await?;
        }
    }
    // The last word, before the wait for the other computer's confirmation.
    progress.advance(0);

    loop {
        match read_frame(stream).await? {
            Frame::StillWorking => {}
            Frame::Complete { failure: None } => return Ok(()),
            Frame::Complete {
                failure: Some(reason),
            } => return Err(failed(&reason).into()),
            _ => return Err(anyhow!("The other computer gave no final answer.").into()),
        }
    }
}

/// A frame from the other computer. The line going is one thing, and the other computer saying
/// something that makes no sense is quite another.
async fn read_frame(stream: &mut SecureStream) -> Result<Frame, Stop> {
    let message = stream.recv().await.map_err(|_| Stop::Lost)?;
    Ok(wire::decode(&message)?)
}

async fn write_frame(stream: &mut SecureStream, frame: &Frame) -> Result<(), Stop> {
    wire::write_frame(stream, frame)
        .await
        .map_err(|_| Stop::Lost)
}

/// Sends the list, split to fit in frames. A refusal can come before the end of it.
async fn send_offer(
    stream: &mut SecureStream,
    plan: &SendPlan,
    files: &[(&PlanItem, u64)],
) -> Result<(), Stop> {
    let mut parts: Vec<Vec<OfferItem>> = vec![Vec::new()];
    let mut part_bytes = 0;
    for item in &plan.items {
        let cost = item.offer.path.len() + OFFER_ITEM_COST;
        if part_bytes + cost > OFFER_PART_BYTES {
            parts.push(Vec::new());
            part_bytes = 0;
        }
        part_bytes += cost;
        if let Some(part) = parts.last_mut() {
            part.push(item.offer.clone());
        }
    }
    let last = parts.len() - 1;
    for (index, items) in parts.into_iter().enumerate() {
        if stream.has_incoming().await {
            read_reply(stream, files).await?;
            return Err(
                anyhow!("The other computer answered before hearing the whole offer.").into(),
            );
        }
        let frame = Frame::Offer {
            transfer_id: plan.transfer_id,
            items,
            more: index != last,
        };
        write_frame(stream, &frame).await?;
    }
    Ok(())
}

/// What the receiver says it already has. Checked to be possible, and never believed beyond that.
#[derive(Default)]
struct Earlier {
    resume: HashMap<u64, ResumePoint>,
    landed: HashSet<u64>,
}

async fn read_reply(
    stream: &mut SecureStream,
    files: &[(&PlanItem, u64)],
) -> Result<Earlier, Stop> {
    let impossible = || anyhow!("The other computer's answer to the offer makes no sense.");
    let mut earlier = Earlier::default();
    let mut next_point = 0;
    let mut next_landed = 0;
    loop {
        let (resume, landed, more) = match read_frame(stream).await? {
            Frame::StillWorking => continue,
            Frame::OfferReply(OfferReply::Accept {
                resume,
                landed,
                more,
            }) => (resume, landed, more),
            Frame::OfferReply(OfferReply::Refuse { reason }) => {
                return Err(anyhow!("Refused: {}", clean_reason(&reason)).into());
            }
            Frame::OfferReply(OfferReply::Busy) => return Err(Stop::Lost),
            _ => return Err(anyhow!("The other computer did not answer the offer.").into()),
        };
        // Otherwise empty parts could go on for ever. Counting up bounds all the rest.
        if more && resume.is_empty() && landed.is_empty() {
            return Err(impossible().into());
        }
        for point in resume {
            let size = usize::try_from(point.index)
                .ok()
                .and_then(|index| files.get(index))
                .map(|(_, size)| *size)
                .ok_or_else(impossible)?;
            if point.index < next_point || point.have_bytes > size {
                return Err(impossible().into());
            }
            next_point = point.index + 1;
            earlier.resume.insert(point.index, point);
        }
        for index in landed {
            if index < next_landed || index >= files.len() as u64 {
                return Err(impossible().into());
            }
            next_landed = index + 1;
            earlier.landed.insert(index);
        }
        if !more {
            break;
        }
    }
    if earlier.resume.keys().any(|i| earlier.landed.contains(i)) {
        return Err(impossible().into());
    }
    Ok(earlier)
}

/// What a source looks like right now, for telling whether it changed under the send. An edit
/// that leaves both of these as they were can't be seen this way: a program that puts the time
/// back, or a disk whose clock is too coarse to show it, such as exFAT with its two seconds.
#[derive(PartialEq, Eq)]
struct Snapshot {
    len: u64,
    modified: Option<SystemTime>,
}

impl Snapshot {
    fn of(metadata: &std::fs::Metadata) -> Snapshot {
        Snapshot {
            len: metadata.len(),
            modified: metadata.modified().ok(),
        }
    }
}

/// A source that can't be looked at. Gone is one thing, and a person can see to it. Anything else
/// is a failure, and says which file.
fn cant_look(source: &Path, error: io::Error) -> Stop {
    if error.kind() == ErrorKind::NotFound {
        Stop::Blocked(BlockReason::Missing)
    } else {
        Stop::Failed(
            anyhow::Error::new(error).context(format!("Could not read {}.", source.display())),
        )
    }
}

/// A file the receiver has whole isn't read again. It can't be replaced over there, so if its
/// source has moved on since the plan was made, the honest answer is to say so.
async fn check_not_changed_since_plan(item: &PlanItem, size: u64) -> Result<(), Stop> {
    let metadata = tokio::fs::symlink_metadata(&item.source)
        .await
        .map_err(|error| cant_look(&item.source, error))?;
    if metadata.is_file() && metadata.len() == size && metadata.modified().ok() == item.modified {
        Ok(())
    } else {
        Err(Stop::Blocked(BlockReason::Changed))
    }
}

async fn send_file(
    stream: &mut SecureStream,
    item: &PlanItem,
    size: u64,
    point: Option<&ResumePoint>,
    resume: bool,
    progress: &mut Progress<'_>,
) -> Result<(), Stop> {
    let source = &item.source;
    let cant_read = || format!("Could not read {}.", source.display());
    let changed = || Stop::Blocked(BlockReason::Changed);
    let mut file = File::open(source).await.map_err(|error| {
        if error.kind() == ErrorKind::NotFound {
            Stop::Blocked(BlockReason::Missing)
        } else {
            Stop::Failed(
                anyhow::Error::new(error).context(format!("Could not open {}.", source.display())),
            )
        }
    })?;
    let metadata = file.metadata().await.with_context(cant_read)?;
    if !metadata.is_file() || metadata.len() != size {
        return Err(changed());
    }
    let before = Snapshot::of(&metadata);

    let mut hasher = blake3::Hasher::new();
    let mut sent = 0u64;
    if let Some(point) = point {
        if resume {
            let (returned, prefix) =
                hash_source_prefix(stream, file, point.have_bytes, source).await?;
            file = returned;
            if *prefix.finalize().as_bytes() == point.prefix_hash {
                hasher = prefix;
                sent = point.have_bytes;
            }
        }
        if sent == 0 {
            // Back to the start, however far the comparing read.
            let mut rewinding = file.into_std().await;
            rewinding.seek(SeekFrom::Start(0)).with_context(cant_read)?;
            file = File::from_std(rewinding);
        }
        write_frame(stream, &Frame::ResumeFrom { from: sent }).await?;
        progress.done = progress.done.saturating_add(sent).min(progress.total);
    }

    let mut buffer = vec![0u8; CHUNK_SIZE];
    loop {
        let read = file.read(&mut buffer).await.with_context(cant_read)?;
        if read == 0 {
            break;
        }
        sent += read as u64;
        if sent > size {
            return Err(changed());
        }
        hasher.update(&buffer[..read]);
        check_for_early_answer(stream).await?;
        write_frame(
            stream,
            &Frame::FileChunk {
                data: buffer[..read].to_vec(),
            },
        )
        .await?;
        progress.advance(read as u64);
    }
    if sent != size {
        return Err(changed());
    }
    // Before the hash goes: the bytes above may be a mix of two versions, and that hash would
    // vouch for them. By path, so a file saved over by a new one counts as well.
    let after = tokio::fs::metadata(source)
        .await
        .map_err(|error| cant_look(source, error))?;
    if Snapshot::of(&after) != before {
        return Err(changed());
    }
    check_for_early_answer(stream).await?;
    write_frame(
        stream,
        &Frame::FileEnd {
            hash: *hasher.finalize().as_bytes(),
        },
    )
    .await
}

/// Hashes what the receiver says it has, away from the threads that move data, and keeps telling
/// the receiver the work goes on. It would give up on a silent line, and this can take a while.
async fn hash_source_prefix(
    stream: &mut SecureStream,
    file: File,
    have_bytes: u64,
    source: &Path,
) -> Result<(File, blake3::Hasher), Stop> {
    let mut reading = file.into_std().await;
    let mut work = tokio::task::spawn_blocking(move || {
        let hashed = hash_prefix(&mut reading, have_bytes);
        (reading, hashed)
    });
    let (reading, hashed) = loop {
        tokio::select! {
            biased;
            done = &mut work => break done.context("The disk work stopped unexpectedly.")?,
            () = sleep(KEEP_ALIVE_EVERY) => write_frame(stream, &Frame::StillWorking).await?,
        }
    };
    let (hasher, read) = hashed.with_context(|| format!("Could not read {}.", source.display()))?;
    if read != have_bytes {
        return Err(Stop::Blocked(BlockReason::Changed));
    }
    Ok((File::from_std(reading), hasher))
}

/// The receiver says little during the data: that it is still working, or that something went
/// wrong, which stops the send and says why. A claim of success before all the data has gone is
/// not believed.
async fn check_for_early_answer(stream: &mut SecureStream) -> Result<(), Stop> {
    if !stream.has_incoming().await {
        return Ok(());
    }
    match read_frame(stream).await? {
        Frame::StillWorking => Ok(()),
        Frame::Complete {
            failure: Some(reason),
        } => Err(failed(&reason).into()),
        _ => Err(anyhow!("The other computer answered before all the data was sent.").into()),
    }
}

fn failed(reason: &str) -> anyhow::Error {
    anyhow!("The other computer failed: {}", clean_reason(reason))
}
