//! Paired computers on disk. Every write is atomic and readable only by the owner.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::types::PeerId;

const PEERS_FILE: &str = "peers.json";
const ADDRESSES_FILE: &str = "addresses.json";

/// The lowercase hex of a network key, as written to disk.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A computer this one trusts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Peer {
    pub id: PeerId,
    pub name: String,
    pub addr: Option<SocketAddr>,
}

#[derive(Default, Serialize, Deserialize)]
struct PeersFile {
    peers: Vec<Peer>,
}

/// Where each paired computer was found, per network: peer id, then network key, then address.
#[derive(Default, Serialize, Deserialize)]
struct AddressesFile {
    /// Where a handshake with the pinned key passed.
    addresses: BTreeMap<String, BTreeMap<String, SocketAddr>>,
    /// Typed in by a person and not yet proven by a handshake.
    #[serde(default)]
    typed: BTreeMap<String, BTreeMap<String, SocketAddr>>,
}

/// Reads the file on every lookup, so a peer added by another process counts at once.
pub struct Store {
    peers_path: PathBuf,
    addresses_path: PathBuf,
    write_lock: Mutex<()>,
}

impl Store {
    pub fn open(data_dir: &Path) -> Result<Store> {
        ensure_private_dir(data_dir)?;
        Ok(Store {
            peers_path: data_dir.join(PEERS_FILE),
            addresses_path: data_dir.join(ADDRESSES_FILE),
            write_lock: Mutex::new(()),
        })
    }

    /// Adds a peer, replacing any earlier entry with the same id.
    pub fn add_peer(&self, peer: Peer) -> Result<()> {
        self.change_peers(|peers| {
            peers.retain(|existing| existing.id != peer.id);
            peers.push(peer);
        })
    }

    /// Saves the result of a pairing. The key is the identity: a new key is always a new entry,
    /// whatever its name, and the same key gets its name updated. An address already known is
    /// kept unless `peer` brings a new one.
    pub(crate) fn save_paired(&self, peer: Peer) -> Result<()> {
        self.change_peers(
            |peers| match peers.iter_mut().find(|existing| existing.id == peer.id) {
                Some(existing) => {
                    existing.name = peer.name;
                    existing.addr = peer.addr.or(existing.addr);
                }
                None => peers.push(peer),
            },
        )
    }

    /// Removes a peer. Removing one that isn't there is not an error.
    /// The remembered addresses go too.
    pub fn remove_peer(&self, id: &PeerId) -> Result<()> {
        self.change_peers(|peers| peers.retain(|existing| existing.id != *id))?;
        self.change_addresses(|file| {
            file.addresses.remove(&id.to_string());
            file.typed.remove(&id.to_string());
        })
    }

    /// Remembers where `id` was on the network `network`. Another network keeps its own address.
    pub fn remember_address(
        &self,
        id: &PeerId,
        network: &[u8; 16],
        addr: SocketAddr,
    ) -> Result<()> {
        if self.address_on(id, network) == Some(addr) {
            return Ok(());
        }
        self.change_addresses(|file| {
            file.addresses
                .entry(id.to_string())
                .or_default()
                .insert(hex(network), addr);
        })
    }

    /// Keeps an address a person typed, apart from the verified one: a typo must not replace an
    /// address that works.
    pub fn remember_typed_address(
        &self,
        id: &PeerId,
        network: &[u8; 16],
        addr: SocketAddr,
    ) -> Result<()> {
        self.change_addresses(|file| {
            file.typed
                .entry(id.to_string())
                .or_default()
                .insert(hex(network), addr);
        })
    }

    /// The address typed in for `id` on `network`, if no handshake has proven it yet.
    pub fn typed_address_on(&self, id: &PeerId, network: &[u8; 16]) -> Option<SocketAddr> {
        self.read_addresses()
            .ok()?
            .typed
            .get(&id.to_string())?
            .get(&hex(network))
            .copied()
    }

    /// Called when a handshake with `id`'s key passed at `addr`: that address is now the verified
    /// one, and a typed address that was this one is no longer needed.
    pub fn verified_address(
        &self,
        id: &PeerId,
        network: &[u8; 16],
        addr: SocketAddr,
    ) -> Result<()> {
        self.remember_address(id, network, addr)?;
        if self.typed_address_on(id, network) == Some(addr) {
            self.change_addresses(|file| {
                if let Some(per_network) = file.typed.get_mut(&id.to_string()) {
                    per_network.remove(&hex(network));
                }
            })?;
        }
        Ok(())
    }

    /// The address `id` had the last time it was seen on `network`.
    pub fn address_on(&self, id: &PeerId, network: &[u8; 16]) -> Option<SocketAddr> {
        self.read_addresses()
            .ok()?
            .addresses
            .get(&id.to_string())?
            .get(&hex(network))
            .copied()
    }

    fn change_addresses(&self, change: impl FnOnce(&mut AddressesFile)) -> Result<()> {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // These are only hints, so a damaged file is replaced rather than blocking new ones.
        let mut file = self.read_addresses().unwrap_or_default();
        change(&mut file);
        write_private_atomically(&self.addresses_path, &serde_json::to_vec_pretty(&file)?)
            .context("Could not save where the paired computers were found.")
    }

    fn read_addresses(&self) -> Result<AddressesFile> {
        match fs::read(&self.addresses_path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .context("The saved addresses of paired computers are damaged."),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(AddressesFile::default()),
            Err(error) => Err(error).context("Could not read the saved addresses."),
        }
    }

    fn change_peers(&self, change: impl FnOnce(&mut Vec<Peer>)) -> Result<()> {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // A damaged file stops here, so paired computers are never silently wiped.
        let mut file = self.read_peers()?;
        change(&mut file.peers);
        write_private_atomically(&self.peers_path, &serde_json::to_vec_pretty(&file)?)
            .context("Could not save the list of paired computers.")
    }

    /// Whether the saved list can be read. A damaged file is reported here, not hidden.
    pub(crate) fn check(&self) -> Result<()> {
        self.read_peers().map(|_| ())
    }

    /// All peers. A file that can't be read counts as none, like [`Store::peer`].
    pub fn peers(&self) -> Vec<Peer> {
        self.read_peers().map(|file| file.peers).unwrap_or_default()
    }

    /// Finds a peer. A file that can't be read counts as no peer, so the gate fails closed.
    pub fn peer(&self, id: &PeerId) -> Option<Peer> {
        self.read_peers()
            .ok()?
            .peers
            .into_iter()
            .find(|peer| peer.id == *id)
    }

    fn read_peers(&self) -> Result<PeersFile> {
        match fs::read(&self.peers_path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .context("The saved list of paired computers is damaged."),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(PeersFile::default()),
            Err(error) => Err(error).context("Could not read the list of paired computers."),
        }
    }
}

/// Creates the folder if needed and, on Unix, keeps it owner-only.
pub(crate) fn ensure_private_dir(path: &Path) -> Result<()> {
    fs::create_dir_all(path).with_context(|| format!("Could not create {}.", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
            .with_context(|| format!("Could not protect {}.", path.display()))?;
    }
    Ok(())
}

/// Writes a temp file next to `path`, flushes it to disk, then renames it over `path`. A crash
/// leaves either the old contents or the new, never a mix.
pub(crate) fn write_private_atomically(path: &Path, contents: &[u8]) -> Result<()> {
    let mut random = [0u8; 8];
    getrandom::fill(&mut random).context("Could not get random bytes.")?;
    let temp = path.with_extension(format!("{:016x}.tmp", u64::from_ne_bytes(random)));
    let result = write_new_private(&temp, contents).and_then(|()| fs::rename(&temp, path));
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result?;
    #[cfg(unix)]
    if let Some(folder) = path.parent() {
        File::open(folder)?.sync_all()?;
    }
    Ok(())
}

fn write_new_private(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file: File = options.open(path)?;
    file.write_all(contents)?;
    file.sync_all()
}
