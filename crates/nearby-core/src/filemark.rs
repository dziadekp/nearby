//! The operating system's "this came from elsewhere" mark, so Gatekeeper or SmartScreen asks before
//! a received file can run.

use std::path::Path;

use anyhow::Result;

/// Marks a file as having come from another computer. The mark belongs to the file itself, so it
/// stays when the file gets another name, including a second name through a hard link.
#[cfg(target_os = "macos")]
pub fn mark_received(path: &Path) -> Result<()> {
    use std::time::{SystemTime, UNIX_EPOCH};

    use anyhow::Context;

    const ATTRIBUTE: &str = "com.apple.quarantine";
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    // 0081: fetched by an app, and not yet approved by the person.
    let value = format!("0081;{seconds:08x};Nearby;");
    xattr::set(path, ATTRIBUTE, value.as_bytes())
        .with_context(|| format!("Could not mark {} as received.", path.display()))
}

/// Mark of the Web: a Zone.Identifier stream saying the file came from the internet zone (3).
#[cfg(windows)]
pub fn mark_received(path: &Path) -> Result<()> {
    use anyhow::Context;

    let mut stream = path.as_os_str().to_owned();
    stream.push(":Zone.Identifier");
    std::fs::write(&stream, "[ZoneTransfer]\r\nZoneId=3\r\n")
        .with_context(|| format!("Could not mark {} as received.", path.display()))
}

/// Neither product system: no such mark exists.
#[cfg(not(any(target_os = "macos", windows)))]
pub fn mark_received(_path: &Path) -> Result<()> {
    Ok(())
}
