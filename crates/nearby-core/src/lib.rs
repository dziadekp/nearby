//! The nearby sharing core: an engine that sends files between a person's own computers over an
//! encrypted link, with no server involved.

pub mod activity;
pub mod diagnose;
pub mod discovery;
pub mod engine;
pub mod filemark;
mod gate;
pub mod identity;
pub mod names;
pub mod pairing;
pub mod queue;
pub mod secrets;
pub mod settings;
pub mod secure;
pub mod store;
pub mod system;
pub mod transfer;
pub mod types;
pub mod wire;

pub use anyhow::{Error, Result};
pub use activity::{ActivityEntry, ActivityResult, Direction};
pub use diagnose::{Cause, Diagnosis, ProbeSnapshot, explain};
pub use engine::{DiscoveryFactory, Engine, EngineConfig};
pub use identity::Identity;
pub use secrets::SecretBackend;
pub use settings::Settings;
pub use store::{Peer, Store};
pub use system::DiskEncryption;
pub use types::{
    BlockReason, Clock, Event, EventSink, PairTarget, PairingCandidate, PeerId, PeerStatus, SendId,
    SystemClock, WaitingItem, WaitingState,
};
