//! Where secrets such as the device key are kept: in the system's own secret store (Keychain on a
//! Mac, Credential Manager on Windows). Test engines may use plain files instead.

use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;

use anyhow::{Context, Result};
use fs4::fs_std::FileExt;

use crate::store::{ensure_private_dir, write_private_atomically};

#[derive(Clone, Debug)]
pub enum SecretBackend {
    /// The system secret store. `service` names this app's entries there.
    Os { service: String },
    /// One owner-only file per secret in this folder. For test engines and session test runs only.
    FileForTests(PathBuf),
}

/// Held while the device key is looked for and, if missing, made, so two copies starting at once
/// can't each make one. Released when dropped, or if the process dies.
pub struct SecretLock(Option<fs::File>);

impl Drop for SecretLock {
    fn drop(&mut self) {
        if let Some(file) = &self.0 {
            let _ = FileExt::unlock(file);
        }
    }
}

impl SecretBackend {
    /// Returns the secret, or `None` when it has never been set.
    pub fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        match self {
            Self::FileForTests(folder) => match fs::read(folder.join(name)) {
                Ok(value) => Ok(Some(value)),
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
                Err(error) => {
                    Err(error).with_context(|| format!("Could not read the secret {name}."))
                }
            },
            Self::Os { service } => match os_entry(service, name)?.get_secret() {
                Ok(value) => Ok(Some(value)),
                Err(keyring::Error::NoEntry) => Ok(None),
                Err(error) => Err(anyhow::anyhow!(
                    "Could not read the secret {name} from the system secret store: {error}"
                )),
            },
        }
    }

    pub fn set(&self, name: &str, value: &[u8]) -> Result<()> {
        match self {
            Self::FileForTests(folder) => {
                ensure_private_dir(folder)?;
                write_private_atomically(&folder.join(name), value)
                    .with_context(|| format!("Could not save the secret {name}."))
            }
            Self::Os { service } => os_entry(service, name)?.set_secret(value).map_err(|error| {
                anyhow::anyhow!(
                    "Could not save the secret {name} in the system secret store: {error}"
                )
            }),
        }
    }

    /// Removes the secret. Not an error if it was never there.
    pub fn delete(&self, name: &str) -> Result<()> {
        match self {
            Self::FileForTests(folder) => match fs::remove_file(folder.join(name)) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error.into()),
            },
            Self::Os { service } => match os_entry(service, name)?.delete_credential() {
                Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
                Err(error) => Err(anyhow::anyhow!("Could not remove the secret {name}: {error}")),
            },
        }
    }

    /// Takes the one lock that guards making a secret for the first time. Waits for another
    /// process that holds it.
    pub fn lock(&self) -> Result<SecretLock> {
        let path = match self {
            // Test engines only: nothing to guard, and no extra file in the folder.
            Self::FileForTests(_) => return Ok(SecretLock(None)),
            // Per user on both systems, and named for the service so separate apps don't wait.
            Self::Os { service } => {
                let safe: String = service
                    .chars()
                    .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
                    .collect();
                std::env::temp_dir().join(format!("{safe}.secret-lock"))
            }
        };
        let file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .context("Could not open the lock that guards the device key.")?;
        FileExt::lock_exclusive(&file).context("Could not take the lock for the device key.")?;
        Ok(SecretLock(Some(file)))
    }
}

#[cfg(any(target_os = "macos", windows))]
fn os_entry(service: &str, name: &str) -> Result<keyring::Entry> {
    keyring::Entry::new(service, name)
        .map_err(|error| anyhow::anyhow!("Could not reach the system secret store: {error}"))
}

#[cfg(not(any(target_os = "macos", windows)))]
fn os_entry(_service: &str, _name: &str) -> Result<keyring::Entry> {
    anyhow::bail!("The system secret store is only available on a Mac or Windows computer.")
}
