//! The waiting list: sends that have been asked for and not yet finished. One small file per
//! item under `data_dir/queue`, each written atomically. The files being sent stay where they
//! are: the list holds their paths, never a copy.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::store::write_private_atomically;
use crate::types::{BlockReason, PeerId, SendId};

const QUEUE_DIR: &str = "queue";

/// One send that is waiting or under way.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entry {
    /// The send id as 32 hex characters.
    pub id: String,
    pub to: PeerId,
    /// Seconds since the Unix epoch.
    pub created: u64,
    pub paths: Vec<PathBuf>,
    /// Kept across attempts and restarts, so the other computer can pick up what it holds.
    pub transfer_id: [u8; 16],
    /// What each path looked like when it was asked for. Empty on an item saved before this.
    #[serde(default)]
    pub sources: Vec<Fingerprint>,
    /// Set when a person has to look at it before it goes on.
    #[serde(default)]
    pub blocked: Option<BlockReason>,
    /// Waiting text, sealed: 12 nonce bytes then the ciphertext. Never the text itself.
    #[serde(default)]
    pub sealed: Option<Vec<u8>>,
    /// Size of the waiting text in bytes. The only thing about it the log may hold.
    #[serde(default)]
    pub text_len: u64,
}

const TEXT_KEY: &str = "queue-text-key";

/// The key that seals waiting text, made on first use and kept in the secret store.
pub fn text_key(secrets: &crate::secrets::SecretBackend) -> Result<[u8; 32]> {
    if let Some(found) = secrets.get(TEXT_KEY)? {
        if let Ok(key) = <[u8; 32]>::try_from(found.as_slice()) {
            return Ok(key);
        }
    }
    let mut key = [0u8; 32];
    getrandom::fill(&mut key).context("Could not get random bytes.")?;
    secrets.set(TEXT_KEY, &key)?;
    Ok(key)
}

pub fn seal(key: &[u8; 32], text: &str) -> Result<Vec<u8>> {
    use chacha20poly1305::aead::Aead;
    use chacha20poly1305::{ChaCha20Poly1305, KeyInit, Nonce};
    let mut nonce = [0u8; 12];
    getrandom::fill(&mut nonce).context("Could not get random bytes.")?;
    let cipher = ChaCha20Poly1305::new(key.into());
    let mut out = nonce.to_vec();
    out.extend(
        cipher
            .encrypt(Nonce::from_slice(&nonce), text.as_bytes())
            .map_err(|_| anyhow::anyhow!("Could not protect the waiting text."))?,
    );
    Ok(out)
}

pub fn open_sealed(key: &[u8; 32], sealed: &[u8]) -> Result<String> {
    use chacha20poly1305::aead::Aead;
    use chacha20poly1305::{ChaCha20Poly1305, KeyInit, Nonce};
    anyhow::ensure!(sealed.len() > 12, "The waiting text is damaged.");
    let (nonce, body) = sealed.split_at(12);
    let plain = ChaCha20Poly1305::new(key.into())
        .decrypt(Nonce::from_slice(nonce), body)
        .map_err(|_| anyhow::anyhow!("The waiting text could not be opened."))?;
    String::from_utf8(plain).context("The waiting text is damaged.")
}

/// How a chosen file or folder looked: for a folder, the total of everything inside it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fingerprint {
    pub count: u64,
    pub size: u64,
    /// Newest change time inside, in nanoseconds since the Unix epoch.
    pub modified: u64,
}

fn look(path: &Path, into: &mut Fingerprint) -> std::io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    into.count += 1;
    if let Ok(time) = meta.modified().and_then(|t| {
        t.duration_since(std::time::UNIX_EPOCH)
            .map_err(std::io::Error::other)
    }) {
        into.modified = into.modified.max(time.as_nanos() as u64);
    }
    if meta.is_dir() {
        for item in fs::read_dir(path)? {
            look(&item?.path(), into)?;
        }
    } else {
        into.size += meta.len();
    }
    Ok(())
}

pub fn fingerprint(path: &Path) -> std::io::Result<Fingerprint> {
    let mut found = Fingerprint {
        count: 0,
        size: 0,
        modified: 0,
    };
    look(path, &mut found)?;
    Ok(found)
}

/// Fingerprints for a new item. A path that can't be read now gets an empty one, so the check
/// finds it missing or changed rather than fine.
pub fn fingerprints(paths: &[PathBuf]) -> Vec<Fingerprint> {
    paths
        .iter()
        .map(|path| {
            fingerprint(path).unwrap_or(Fingerprint {
                count: 0,
                size: 0,
                modified: 0,
            })
        })
        .collect()
}

/// Compares what is there now with what was recorded. Run before every attempt.
pub fn check_sources(entry: &Entry) -> Option<BlockReason> {
    let mut changed = false;
    for (index, path) in entry.paths.iter().enumerate() {
        match fingerprint(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Some(BlockReason::Missing);
            }
            Err(_) => changed = true,
            Ok(now) => {
                if entry.sources.get(index).is_some_and(|seen| *seen != now) {
                    changed = true;
                }
            }
        }
    }
    changed.then_some(BlockReason::Changed)
}

impl Entry {
    pub fn send_id(&self) -> SendId {
        SendId(u128::from_str_radix(&self.id, 16).unwrap_or(0))
    }
}

pub fn id_text(id: SendId) -> String {
    format!("{:032x}", id.0)
}

pub struct Queue {
    dir: PathBuf,
    write_lock: Mutex<()>,
}

impl Queue {
    pub fn open(data_dir: &Path) -> Result<Queue> {
        let dir = data_dir.join(QUEUE_DIR);
        fs::create_dir_all(&dir).context("Could not create the waiting list.")?;
        Ok(Queue {
            dir,
            write_lock: Mutex::new(()),
        })
    }

    fn file(&self, id: &str) -> PathBuf {
        self.dir.join(format!("{id}.json"))
    }

    pub fn add(&self, entry: &Entry) -> Result<()> {
        let _guard = self.write_lock.lock().unwrap_or_else(|p| p.into_inner());
        write_private_atomically(&self.file(&entry.id), &serde_json::to_vec_pretty(entry)?)
    }

    /// Returns whether the item was there.
    pub fn remove(&self, id: SendId) -> bool {
        let _guard = self.write_lock.lock().unwrap_or_else(|p| p.into_inner());
        fs::remove_file(self.file(&id_text(id))).is_ok()
    }

    pub fn get(&self, id: SendId) -> Option<Entry> {
        self.list().into_iter().find(|entry| entry.id == id_text(id))
    }

    pub fn set_blocked(&self, id: SendId, reason: BlockReason) {
        if let Some(mut entry) = self.get(id) {
            entry.blocked = Some(reason);
            let _ = self.add(&entry);
        }
    }

    /// Oldest first. A file that can't be read is left alone.
    pub fn list(&self) -> Vec<Entry> {
        let Ok(read) = fs::read_dir(&self.dir) else {
            return Vec::new();
        };
        let mut entries: Vec<Entry> = read
            .filter_map(|item| item.ok())
            .map(|item| item.path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .filter_map(|path| serde_json::from_slice(&fs::read(path).ok()?).ok())
            .collect();
        entries.sort_by(|a, b| (a.created, &a.id).cmp(&(b.created, &b.id)));
        entries
    }
}
