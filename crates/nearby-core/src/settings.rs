//! The few things a person can change. One small file in the data folder, written atomically.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::store::write_private_atomically;

const SETTINGS_FILE: &str = "settings.json";
pub const DEFAULT_RETENTION_DAYS: u32 = 365;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settings {
    /// Where received files are saved.
    pub receive_folder: PathBuf,
    /// How long the activity log keeps an entry.
    pub log_retention_days: u32,
}

/// The system Downloads folder plus `Nearby`.
pub fn default_receive_folder() -> PathBuf {
    let downloads = directories::UserDirs::new()
        .and_then(|dirs| dirs.download_dir().map(Path::to_path_buf))
        .or_else(|| directories::BaseDirs::new().map(|dirs| dirs.home_dir().join("Downloads")))
        .unwrap_or_else(|| PathBuf::from("Downloads"));
    downloads.join("Nearby")
}

pub struct SettingsStore {
    path: PathBuf,
    current: Mutex<Settings>,
}

impl SettingsStore {
    /// Reads the saved settings. With none saved, `seed` is the receive folder (or the default
    /// when absent) and it is saved at once, so it seeds the setting on first start only. The
    /// second value is a problem to put in the log: a damaged file falls back to the seed.
    pub fn open(data_dir: &Path, seed: Option<PathBuf>) -> (SettingsStore, Option<String>) {
        let path = data_dir.join(SETTINGS_FILE);
        let fresh = Settings {
            receive_folder: seed.unwrap_or_else(default_receive_folder),
            log_retention_days: DEFAULT_RETENTION_DAYS,
        };
        let (current, problem) = match fs::read(&path) {
            Ok(bytes) => match serde_json::from_slice(&bytes) {
                Ok(saved) => (saved, None),
                Err(_) => (
                    fresh,
                    Some("The saved settings were damaged, so the defaults are in use.".into()),
                ),
            },
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let _ = serde_json::to_vec_pretty(&fresh)
                    .map_err(anyhow::Error::from)
                    .and_then(|bytes| write_private_atomically(&path, &bytes));
                (fresh, None)
            }
            Err(_) => (
                fresh,
                Some("The saved settings could not be read, so the defaults are in use.".into()),
            ),
        };
        let store = SettingsStore {
            path,
            current: Mutex::new(current),
        };
        (store, problem)
    }

    pub fn get(&self) -> Settings {
        self.current
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn set(&self, new: Settings) -> Result<()> {
        if new.receive_folder.as_os_str().is_empty() {
            bail!("Choose a folder for received files.");
        }
        if new.log_retention_days == 0 {
            bail!("The log must be kept for at least one day.");
        }
        let mut current = self.current.lock().unwrap_or_else(|p| p.into_inner());
        write_private_atomically(&self.path, &serde_json::to_vec_pretty(&new)?)
            .context("Could not save the settings.")?;
        *current = new;
        Ok(())
    }
}
