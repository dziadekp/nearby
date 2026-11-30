//! This computer's long-lived key.

use anyhow::{Result, bail};

use crate::secrets::SecretBackend;
use crate::secure::noise_builder;
use crate::types::PeerId;

const DEVICE_KEY: &str = "device-key";

/// The device key pair. Deliberately has no `Debug`, so the private half can't reach a log.
pub struct Identity {
    private: [u8; 32],
    id: PeerId,
}

impl Identity {
    /// Loads the device key, creating it on first use.
    pub fn load_or_create(secrets: &SecretBackend) -> Result<Identity> {
        if let Some(stored) = secrets.get(DEVICE_KEY)? {
            return Self::from_stored(&stored);
        }
        // Two copies starting together: one makes the key, the other waits and then finds it.
        let _lock = secrets.lock()?;
        if let Some(stored) = secrets.get(DEVICE_KEY)? {
            return Self::from_stored(&stored);
        }
        let pair = noise_builder().generate_keypair()?;
        let stored = [pair.private.as_slice(), pair.public.as_slice()].concat();
        secrets.set(DEVICE_KEY, &stored)?;
        Self::from_stored(&stored)
    }

    fn from_stored(stored: &[u8]) -> Result<Identity> {
        let Ok(stored) = <[u8; 64]>::try_from(stored) else {
            bail!("The saved device key is damaged.");
        };
        let (private, public) = stored.split_at(32);
        Ok(Identity {
            private: private.try_into()?,
            id: PeerId(public.try_into()?),
        })
    }

    pub fn id(&self) -> PeerId {
        self.id
    }

    pub(crate) fn private_key(&self) -> &[u8; 32] {
        &self.private
    }
}
