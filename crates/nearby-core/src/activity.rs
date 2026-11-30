//! The activity log: one JSON line per send or receive, at `data_dir/activity.jsonl`. It stays on
//! this computer, owner-only on Unix. It holds when, which computer, item names, sizes and the
//! result. It never holds text content or file contents.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::store::write_private_atomically;
use crate::types::{Clock, PeerId};

const ACTIVITY_FILE: &str = "activity.jsonl";
const MAX_ITEMS: usize = 100;
const MAX_NAME_CHARS: usize = 255;
const MAX_DETAIL_CHARS: usize = 500;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Sent,
    Received,
    /// Not a transfer: something this computer wants a person to know about.
    Problem,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityResult {
    Succeeded,
    Failed,
    /// A source changed or went missing, so a person has to look at it.
    Blocked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityEntry {
    pub when: SystemTime,
    pub direction: Direction,
    pub peer_name: String,
    pub peer_id: Option<PeerId>,
    /// Top-level names only.
    pub items: Vec<String>,
    pub total_bytes: u64,
    pub result: ActivityResult,
    /// Plain words about a failure. Empty when it went well.
    pub detail: String,
}

pub struct ActivityLog {
    path: PathBuf,
    clock: Arc<dyn Clock>,
    lock: Mutex<()>,
}

fn clip(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

impl ActivityLog {
    pub fn open(data_dir: &Path, clock: Arc<dyn Clock>) -> ActivityLog {
        ActivityLog {
            path: data_dir.join(ACTIVITY_FILE),
            clock,
            lock: Mutex::new(()),
        }
    }

    /// Adds a line stamped with the engine's clock. A log that can't be written never stops a
    /// transfer.
    pub fn record(
        &self,
        direction: Direction,
        peer: Option<(PeerId, String)>,
        items: Vec<String>,
        total_bytes: u64,
        result: ActivityResult,
        detail: &str,
    ) {
        let (peer_id, peer_name) = match peer {
            Some((id, name)) => (Some(id), clip(&name, MAX_NAME_CHARS)),
            None => (None, String::new()),
        };
        let entry = ActivityEntry {
            when: self.clock.now(),
            direction,
            peer_name,
            peer_id,
            items: items
                .iter()
                .take(MAX_ITEMS)
                .map(|name| clip(name, MAX_NAME_CHARS))
                .collect(),
            total_bytes,
            result,
            detail: clip(detail, MAX_DETAIL_CHARS),
        };
        let _ = self.append(&entry);
    }

    fn append(&self, entry: &ActivityEntry) -> Result<()> {
        let _guard = self.lock.lock().unwrap_or_else(|p| p.into_inner());
        let mut line = serde_json::to_vec(entry)?;
        line.push(b'\n');
        let mut options = OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(&self.path)?.write_all(&line)?;
        Ok(())
    }

    fn read_all(&self) -> Vec<ActivityEntry> {
        let Ok(text) = fs::read_to_string(&self.path) else {
            return Vec::new();
        };
        text.lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    /// Newest first.
    pub fn recent(&self, limit: usize) -> Vec<ActivityEntry> {
        let _guard = self.lock.lock().unwrap_or_else(|p| p.into_inner());
        let mut all = self.read_all();
        all.sort_by(|a, b| b.when.cmp(&a.when));
        all.truncate(limit);
        all
    }

    /// Removes entries older than `days`.
    pub fn prune(&self, days: u32) {
        let _guard = self.lock.lock().unwrap_or_else(|p| p.into_inner());
        let keep_for = Duration::from_secs(u64::from(days) * 24 * 60 * 60);
        let now = self.clock.now();
        let all = self.read_all();
        let kept: Vec<&ActivityEntry> = all
            .iter()
            .filter(|entry| {
                now.duration_since(entry.when)
                    .map_or(true, |age| age <= keep_for)
            })
            .collect();
        if kept.len() == all.len() {
            return;
        }
        let mut out = Vec::new();
        for entry in kept {
            if serde_json::to_writer(&mut out, entry).is_ok() {
                out.push(b'\n');
            }
        }
        let _ = write_private_atomically(&self.path, &out);
    }
}
