//! Things asked of the computer itself: staying awake while data moves, and whether the disk
//! is encrypted.

use std::process::Command;
use std::sync::Mutex;

/// Whether the disk holding the files is encrypted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskEncryption {
    On,
    Off,
    Unknown,
}

struct Holder {
    count: usize,
    awake: Option<keepawake::KeepAwake>,
}

static HOLDER: Mutex<Holder> = Mutex::new(Holder { count: 0, awake: None });

/// Keeps the computer from sleeping for as long as it lives. Many may be alive at once; the
/// computer is let go when the last one is dropped.
pub(crate) struct AwakeHold(());

impl AwakeHold {
    pub(crate) fn new() -> AwakeHold {
        let mut holder = HOLDER.lock().unwrap_or_else(|e| e.into_inner());
        if holder.count == 0 {
            holder.awake = keepawake::Builder::default()
                .idle(true)
                .sleep(true)
                .reason("Nearby is moving files")
                .app_name("Nearby")
                .create()
                .ok();
        }
        holder.count += 1;
        AwakeHold(())
    }
}

impl Drop for AwakeHold {
    fn drop(&mut self) {
        let mut holder = HOLDER.lock().unwrap_or_else(|e| e.into_inner());
        holder.count -= 1;
        if holder.count == 0 {
            holder.awake = None;
        }
    }
}

pub(crate) fn disk_encryption() -> DiskEncryption {
    #[cfg(target_os = "macos")]
    {
        let Ok(out) = Command::new("fdesetup").arg("status").output() else {
            return DiskEncryption::Unknown;
        };
        let text = String::from_utf8_lossy(&out.stdout);
        if text.contains("FileVault is On") {
            DiskEncryption::On
        } else if text.contains("FileVault is Off") {
            DiskEncryption::Off
        } else {
            DiskEncryption::Unknown
        }
    }
    #[cfg(windows)]
    {
        // The shell's own property for the system drive; no administrator rights needed.
        let script = "$d=$env:SystemDrive; (New-Object -ComObject Shell.Application).NameSpace($d+'\\').Self.ExtendedProperty('System.Volume.BitLockerProtection')";
        use std::os::windows::process::CommandExt;
        // CREATE_NO_WINDOW: without it a black console window flashes each time the app opens.
        let Ok(out) = Command::new("powershell")
            .args(["-NoProfile", "-NonInteractive", "-Command", script])
            .creation_flags(0x0800_0000)
            .output()
        else {
            return DiskEncryption::Unknown;
        };
        match String::from_utf8_lossy(&out.stdout).trim() {
            "1" | "3" | "5" => DiskEncryption::On,
            "0" | "2" | "4" => DiskEncryption::Off,
            _ => DiskEncryption::Unknown,
        }
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    {
        let _ = Command::new("true");
        DiskEncryption::Unknown
    }
}
