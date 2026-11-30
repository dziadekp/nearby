//! Task 7: the device key lives in the system secret store, with the real thing under test.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use nearby_core::{Engine, EngineConfig, Event, EventSink, Identity, SecretBackend, SystemClock};
use tempfile::TempDir;

struct Quiet;
impl EventSink for Quiet {
    fn on_event(&self, _event: Event) {}
}

/// A store entry that is removed again when the test ends, even if it fails.
struct Account(SecretBackend);

impl Account {
    fn new() -> Account {
        let mut random = [0u8; 8];
        getrandom::fill(&mut random).unwrap();
        let service = format!(
            "nearby-test-{}",
            random.iter().map(|b| format!("{b:02x}")).collect::<String>()
        );
        Account(SecretBackend::Os { service })
    }
}

impl Drop for Account {
    fn drop(&mut self) {
        let _ = self.0.delete("device-key");
        let _ = self.0.delete("round-trip");
    }
}

#[test]
fn real_os_store_round_trip() {
    let account = Account::new();
    assert_eq!(account.0.get("round-trip").unwrap(), None);
    account.0.set("round-trip", &[7u8; 64]).unwrap();
    assert_eq!(account.0.get("round-trip").unwrap(), Some(vec![7u8; 64]));
    account.0.set("round-trip", &[9u8; 64]).unwrap();
    assert_eq!(account.0.get("round-trip").unwrap(), Some(vec![9u8; 64]));
    account.0.delete("round-trip").unwrap();
    assert_eq!(account.0.get("round-trip").unwrap(), None);
}

#[test]
fn device_identity_is_stable_across_restarts() {
    let account = Account::new();
    let first = Identity::load_or_create(&account.0).unwrap().id();
    let again = Identity::load_or_create(&account.0).unwrap().id();
    assert_eq!(first, again);
}

fn holds(dir: &Path, needle: &[u8]) -> bool {
    fs::read_dir(dir).unwrap().flatten().any(|item| {
        let path = item.path();
        if path.is_dir() {
            holds(&path, needle)
        } else {
            fs::read(&path).is_ok_and(|bytes| bytes.windows(needle.len()).any(|w| w == needle))
        }
    })
}

#[test]
fn device_key_never_appears_in_the_data_folder() {
    let account = Account::new();
    let dir = TempDir::new().unwrap();
    let engine = Engine::start(
        EngineConfig {
            data_dir: dir.path().join("data"),
            device_name: "a".to_string(),
            secrets: account.0.clone(),
            listen_port: 0,
            discovery: false,
            receive_folder: Some(dir.path().join("inbox")),
            clock: Arc::new(SystemClock),
            same_machine_for_tests: false,
        },
        Arc::new(Quiet),
    )
    .unwrap();
    let id = engine.device_id();
    engine.stop();
    let stored = account.0.get("device-key").unwrap().expect("key not in the store");
    assert_eq!(&stored[32..], &id.0, "the store holds a different key");
    let private = &stored[..32];
    let hex: String = private.iter().map(|b| format!("{b:02x}")).collect();
    assert!(!holds(dir.path(), private), "private key bytes found on disk");
    assert!(!holds(dir.path(), hex.as_bytes()), "private key text found on disk");
}
