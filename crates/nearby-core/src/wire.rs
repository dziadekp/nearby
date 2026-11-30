//! The messages that travel inside the encrypted channel.

use std::fmt;
use std::time::Duration;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::pairing::is_invisible_or_separator;
use crate::secure::{MAX_PLAINTEXT, SecureStream};

pub const PROTOCOL_VERSION: u32 = 4;

/// File data per [`Frame::FileChunk`]. Leaves room for the frame's own encoding inside one Noise
/// message.
pub const CHUNK_SIZE: usize = 60 * 1024;
const _: () = assert!(CHUNK_SIZE + 16 <= MAX_PLAINTEXT);

/// The most items one offer may hold.
pub const MAX_OFFER_ITEMS: usize = 100_000;
/// The most bytes of names one offer may hold, counting each item's fixed cost of
/// [`OFFER_ITEM_COST`] bytes.
pub const MAX_OFFER_BYTES: usize = 32 * 1024 * 1024;
pub const OFFER_ITEM_COST: usize = 16;
/// The most bytes of text one send may carry.
pub const MAX_TEXT_BYTES: usize = 1_048_576;
/// Text bytes per [`Frame::Text`]. Well inside one Noise message.
pub const TEXT_PART: usize = 32 * 1024;
/// The most of another computer's words that is ever passed on.
pub const MAX_REASON_CHARS: usize = 200;
/// How often a computer with nothing to say tells the other it is still at it. Well inside the
/// time after which a silent line is given up on.
pub const KEEP_ALIVE_EVERY: Duration = Duration::from_secs(10);

/// Identifies one transfer on both computers. Exactly 16 bytes on the wire, whatever the other
/// computer sends, and written only as 32 hex characters, so it is safe in a folder name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TransferId(pub [u8; 16]);

impl fmt::Display for TransferId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ItemKind {
    File { size: u64 },
    Folder,
}

/// One thing in an offer. `path` is relative, with `/` between its parts. It comes from another
/// computer, so it means nothing until [`crate::names::safe_relative_path`] has passed it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfferItem {
    pub path: String,
    pub kind: ItemKind,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Frame {
    /// The first frame each way.
    Hello { version: u32 },
    /// The sender proposes files and folders. A long list goes in several of these, all with the
    /// same id, and `more` is false on the last. Parents come before what is in them.
    Offer {
        transfer_id: TransferId,
        items: Vec<OfferItem>,
        more: bool,
    },
    /// One answer to an offer. An accept can take several of these, and `more` is false on the
    /// last. Nothing comes back between them.
    OfferReply(OfferReply),
    FileChunk {
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    /// The BLAKE3 hash of the whole file, even when only the end of it was sent this time. Files
    /// travel in the order they were offered, each as its chunks then this, with no answer between
    /// them, leaving out those the receiver listed as landed.
    FileEnd { hash: [u8; 32] },
    /// The receiver's verdict. `None` means every item is saved under its final name, and those
    /// names will survive a power cut.
    Complete { failure: Option<String> },
    /// Pairing: this computer's name, sent once the code has been proven.
    PairDevice { name: String },
    /// Pairing: the computer that showed the code has saved the other one.
    PairSaved,
    /// Still busy, though with nothing to say yet. From the receiver: a send of thousands of tiny
    /// files is all in the socket long before the receiver gets through it. From the sender: it is
    /// hashing what it sent before, and no data can come until that is done.
    StillWorking,
    /// The sender's answer to a [`ResumePoint`], before that file's data and only for a file that
    /// had one. `from` is that point's `have_bytes` if the source still starts the same way, and 0
    /// if it doesn't, which means the partial file is to be thrown away.
    ResumeFrom { from: u64 },
    /// The sender has stopped for good, and this transfer id won't be back. The receiver throws
    /// away what is not yet whole. A sender that merely lost the line never says this.
    Abandon,
    /// Chosen text, sent instead of an offer. A long text goes in several of these, and `more` is
    /// false on the last. The receiver answers with [`Frame::Complete`]. Never saved as a file.
    Text {
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
        more: bool,
    },
}

/// Prints a frame's shape and sizes only, never the bytes or words it carries, so a stray `{:?}`
/// can't put file data or text in a log.
impl fmt::Debug for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Frame::Hello { version } => f.debug_struct("Hello").field("version", version).finish(),
            Frame::Offer { transfer_id, items, more } => f
                .debug_struct("Offer")
                .field("transfer_id", transfer_id)
                .field("items", &items.len())
                .field("more", more)
                .finish(),
            Frame::OfferReply(reply) => f.debug_tuple("OfferReply").field(reply).finish(),
            Frame::FileChunk { data } => f.debug_struct("FileChunk").field("bytes", &data.len()).finish(),
            Frame::FileEnd { .. } => f.write_str("FileEnd"),
            Frame::Complete { failure } => f
                .debug_struct("Complete")
                .field("failed", &failure.is_some())
                .finish(),
            Frame::PairDevice { .. } => f.write_str("PairDevice"),
            Frame::PairSaved => f.write_str("PairSaved"),
            Frame::StillWorking => f.write_str("StillWorking"),
            Frame::ResumeFrom { from } => f.debug_struct("ResumeFrom").field("from", from).finish(),
            Frame::Abandon => f.write_str("Abandon"),
            Frame::Text { data, more } => f
                .debug_struct("Text")
                .field("bytes", &data.len())
                .field("more", more)
                .finish(),
        }
    }
}

impl Frame {
    /// What sort of frame this is, and nothing it carries. Error text and logs use this, never
    /// `{:?}`, which would print file bytes or text.
    pub fn kind(&self) -> &'static str {
        match self {
            Frame::Hello { .. } => "a greeting",
            Frame::Offer { .. } => "an offer",
            Frame::OfferReply(_) => "an answer to an offer",
            Frame::FileChunk { .. } => "file data",
            Frame::FileEnd { .. } => "the end of a file",
            Frame::Complete { .. } => "a final answer",
            Frame::PairDevice { .. } | Frame::PairSaved => "a pairing message",
            Frame::StillWorking => "a keep-alive",
            Frame::ResumeFrom { .. } => "a resume point",
            Frame::Abandon => "a cancellation",
            Frame::Text { .. } => "text",
        }
    }
}

/// A file the receiver already holds the start of. To the sender this is only a request to compare:
/// it never takes the receiver's word that the two match.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumePoint {
    /// The file's position among the files of the offer, starting from 0.
    pub index: u64,
    pub have_bytes: u64,
    /// The BLAKE3 hash of those bytes.
    pub prefix_hash: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OfferReply {
    /// Go ahead. Both lists are empty for a transfer not seen before. `resume` is the files
    /// partly here. `landed` is the files whole under their final names, which are not to be sent
    /// and need no comparing, because they can't be replaced whatever the answer would be. Each
    /// list counts up, across the parts of the reply too.
    Accept {
        resume: Vec<ResumePoint>,
        landed: Vec<u64>,
        more: bool,
    },
    Refuse {
        reason: String,
    },
    /// An earlier connection for this same transfer hasn't been given up on yet. Come back soon.
    Busy,
}

/// The other computer's words, made fit for this computer's screen and log: short, with nothing
/// in them that can disturb a display.
pub fn clean_reason(reason: &str) -> String {
    let cleaned: String = reason
        .chars()
        .filter(|c| !c.is_control() && !is_invisible_or_separator(*c))
        .take(MAX_REASON_CHARS)
        .collect();
    match cleaned.trim() {
        "" => "It gave no reason.".to_string(),
        cleaned => cleaned.to_string(),
    }
}

pub async fn write_frame(stream: &mut SecureStream, frame: &Frame) -> Result<()> {
    stream.send(&postcard::to_stdvec(frame)?).await
}

pub async fn read_frame(stream: &mut SecureStream) -> Result<Frame> {
    decode(&stream.recv().await?)
}

/// Reads a message that arrived whole and authentic. An error here isn't the line going: the other
/// computer really said this.
pub fn decode(message: &[u8]) -> Result<Frame> {
    postcard::from_bytes(message).context("The other computer sent a damaged message.")
}
