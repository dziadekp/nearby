//! Types shared across the public API.

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::SystemTime;

use anyhow::bail;
use serde::{Deserialize, Serialize};

/// A computer's identity: its Noise static public key. Written as 64 hex characters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct PeerId(pub [u8; 32]);

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl FromStr for PeerId {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> anyhow::Result<PeerId> {
        if text.len() != 64 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            bail!("A computer's id is 64 hex characters.");
        }
        let mut id = [0u8; 32];
        for (index, out) in id.iter_mut().enumerate() {
            *out = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16)?;
        }
        Ok(PeerId(id))
    }
}

impl From<PeerId> for String {
    fn from(id: PeerId) -> String {
        id.to_string()
    }
}

impl TryFrom<String> for PeerId {
    type Error = anyhow::Error;

    fn try_from(text: String) -> anyhow::Result<PeerId> {
        text.parse()
    }
}

/// Identifies one send on the sending computer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SendId(pub u128);

/// Why a send stopped and won't go on until a person has looked at it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BlockReason {
    /// A source was changed, so what was offered isn't what is there.
    Changed,
    /// A source is gone.
    Missing,
}

/// A paired computer, as the app shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerStatus {
    pub id: PeerId,
    pub name: String,
    pub reachable: bool,
    pub last_seen: Option<SystemTime>,
}

/// Where to find the computer showing a pairing code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PairTarget {
    /// A computer in pairing mode, picked from [`crate::Engine::pairing_candidates`] by its id.
    Candidate(String),
    Address(SocketAddr),
}

/// A computer on the network that is in pairing mode right now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairingCandidate {
    /// Random, and changes every time that computer starts.
    pub id: String,
    /// The name it chose to show. Cleaned like any name that comes from another computer.
    pub name: String,
    pub addr: SocketAddr,
}

/// What the engine reports to the app.
#[derive(Clone, PartialEq, Eq)]
pub enum Event {
    /// A paired computer appeared, went away or changed its name. Read [`crate::Engine::peers`].
    PeersChanged,
    /// The other computer confirmed it holds everything that was sent.
    Sent {
        send_id: SendId,
        peer: PeerId,
    },
    Failed {
        send_id: SendId,
        reason: String,
    },
    /// How far a send of files has got: `done` of `total` bytes, counting what the other computer
    /// already held. At most a few a second, and the last has `done == total`. Only `Sent` means
    /// it worked. Files only; text sends raise none.
    Progress {
        send_id: SendId,
        done: u64,
        total: u64,
    },
    /// A source changed or went away, so the send stopped. Nothing is reported as sent.
    Blocked {
        send_id: SendId,
        reason: BlockReason,
    },
    /// A send waited longer than the allowed time and was taken off the list. The files are
    /// untouched.
    Expired {
        send_id: SendId,
    },
    /// Things in a send that were left out because they are not files or folders: links and other
    /// special entries. Raised before the send starts, so the person hears of them either way.
    Skipped {
        send_id: SendId,
        paths: Vec<PathBuf>,
    },
    /// Files and folders that have arrived whole from a paired computer. Each path is what was
    /// saved at the top of the receive folder.
    ItemsReceived {
        from: PeerId,
        paths: Vec<PathBuf>,
    },
    /// Text chosen on a paired computer has arrived. It is handed over here and nowhere else: not
    /// saved as a file, not written to the log.
    TextReceived {
        from: PeerId,
        text: String,
    },
    /// A computer offered a transfer this one already holds part of, but with a different list.
    /// What was not yet whole was thrown away, and it started again as a new transfer.
    OfferChanged {
        from: PeerId,
    },
    /// A pairing has finished and this computer now trusts `peer`.
    PairingFinished {
        peer: PeerId,
    },
    /// The code this computer was showing ended without a pairing: an attempt failed or it ran
    /// out. Not raised when the app itself cancelled or replaced the code. The reason is plain
    /// text for the screen and never contains the code.
    PairingEnded {
        reason: String,
    },
}

/// Receives the engine's events. Called from the engine's own threads.
/// Prints everything except the words of received text, which show as a length only.
impl std::fmt::Debug for Event {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Event::PeersChanged => f.write_str("PeersChanged"),
            Event::Sent { send_id, peer } => f
                .debug_struct("Sent")
                .field("send_id", send_id)
                .field("peer", peer)
                .finish(),
            Event::Failed { send_id, reason } => f
                .debug_struct("Failed")
                .field("send_id", send_id)
                .field("reason", reason)
                .finish(),
            Event::Progress { send_id, done, total } => f
                .debug_struct("Progress")
                .field("send_id", send_id)
                .field("done", done)
                .field("total", total)
                .finish(),
            Event::Blocked { send_id, reason } => f
                .debug_struct("Blocked")
                .field("send_id", send_id)
                .field("reason", reason)
                .finish(),
            Event::Expired { send_id } => f.debug_struct("Expired").field("send_id", send_id).finish(),
            Event::Skipped { send_id, paths } => f
                .debug_struct("Skipped")
                .field("send_id", send_id)
                .field("paths", paths)
                .finish(),
            Event::ItemsReceived { from, paths } => f
                .debug_struct("ItemsReceived")
                .field("from", from)
                .field("paths", paths)
                .finish(),
            Event::TextReceived { from, text } => f
                .debug_struct("TextReceived")
                .field("from", from)
                .field("text_bytes", &text.len())
                .finish(),
            Event::OfferChanged { from } => f.debug_struct("OfferChanged").field("from", from).finish(),
            Event::PairingFinished { peer } => {
                f.debug_struct("PairingFinished").field("peer", peer).finish()
            }
            Event::PairingEnded { reason } => {
                f.debug_struct("PairingEnded").field("reason", reason).finish()
            }
        }
    }
}

pub trait EventSink: Send + Sync {
    fn on_event(&self, event: Event);
}

/// The engine's source of the current time. Tests supply one they can move.
pub trait Clock: Send + Sync {
    fn now(&self) -> SystemTime;
}

/// The computer's own clock.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// Whether a waiting send is under way right now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitingState {
    Waiting,
    /// A person has to look at it: see `BlockReason`.
    Blocked(BlockReason),
    Sending,
}

/// A send that has not finished.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitingItem {
    /// Display metadata only; never includes text contents or full paths.
    pub names: Vec<String>,
    pub total_bytes: u64,
    pub expires: SystemTime,
    pub id: SendId,
    pub to: PeerId,
    pub created: SystemTime,
    pub state: WaitingState,
}
