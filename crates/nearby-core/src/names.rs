//! Turns a path offered by another computer into one that is safe on this one.
//!
//! The same rules apply on both systems, so a file can move on from a Mac to a Windows computer
//! later and keeps a legal name. A path that tries to leave the receive folder is an error. Any
//! other odd name is only made legal: the file still arrives.

use std::path::{Component, PathBuf};

use anyhow::{Result, bail};
use unicode_normalization::UnicodeNormalization;

use crate::pairing::is_invisible_or_separator;

/// Where unfinished transfers are kept, at the top of the receive folder. No item may use this
/// name.
pub const PARTIAL_FOLDER: &str = ".nearby-partial";
/// The longest offered path, in bytes. Well past what either system can really store, and small
/// enough that one always fits in one frame.
pub const MAX_PATH_BYTES: usize = 4096;
/// The most folders one path may go down.
pub const MAX_DEPTH: usize = 128;
/// The longest name of one file or folder, in bytes. Both systems stop at 255, and this leaves
/// room for a ` (2)`.
const MAX_NAME_BYTES: usize = 240;
/// The longest extension kept whole when a long name is shortened.
const MAX_KEPT_EXTENSION_BYTES: usize = 32;
const REPLACEMENT: char = '_';

/// Checks an offered path and returns its safe form: only plain names, no way up and no way out,
/// each name legal on both systems. An error means the offer should be refused.
pub fn safe_relative_path(offered: &str) -> Result<PathBuf> {
    if offered.is_empty() {
        bail!("An item has no name.");
    }
    if offered.len() > MAX_PATH_BYTES {
        bail!("An item's path is too long.");
    }
    if offered.contains('\0') {
        bail!("An item's name is not allowed.");
    }
    if offered.starts_with(['/', '\\']) || has_drive_prefix(offered) {
        bail!("An item's path is not relative.");
    }
    let mut safe = PathBuf::new();
    let mut depth = 0;
    for part in offered.split('/') {
        // A backslash is a separator on Windows, so nothing on either side of one may lead up.
        if part.is_empty() || part.split('\\').any(|piece| piece == "." || piece == "..") {
            bail!("An item's name is not allowed.");
        }
        depth += 1;
        if depth > MAX_DEPTH {
            bail!("An item is too many folders deep.");
        }
        safe.push(safe_name(part));
    }
    // What was built must be plain names only, whatever the rules above missed.
    if !safe.components().all(|c| matches!(c, Component::Normal(_))) {
        bail!("An item's name is not allowed.");
    }
    Ok(safe)
}

/// `C:\x` and `C:/x`. A bare `C:x` is only a name with a colon in it, which gets replaced.
fn has_drive_prefix(path: &str) -> bool {
    let bytes = path.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'/' | b'\\')
}

/// One name, legal on both systems. Never empty, and never `.` or `..`.
fn safe_name(raw: &str) -> String {
    let replaced: String = raw
        .nfc()
        .map(|c| if is_illegal(c) { REPLACEMENT } else { c })
        .collect();
    let shortened = shorten(strip_trailing(&replaced));
    let name = match strip_trailing(&shortened) {
        "" => REPLACEMENT.to_string(),
        name => name.to_string(),
    };
    if is_reserved(&name) {
        format!("{REPLACEMENT}{name}")
    } else {
        name
    }
}

/// Characters one system or the other forbids, and those that disguise a name on screen.
fn is_illegal(c: char) -> bool {
    matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*')
        || c.is_control()
        || is_invisible_or_separator(c)
}

/// Windows drops dots and spaces at the end of a name.
fn strip_trailing(name: &str) -> &str {
    name.trim_end_matches(['.', ' '])
}

/// Shortens a long name at a character boundary, keeping its extension when that is short.
fn shorten(name: &str) -> std::borrow::Cow<'_, str> {
    if name.len() <= MAX_NAME_BYTES {
        return name.into();
    }
    let extension = match name.rfind('.') {
        Some(dot) if name.len() - dot <= MAX_KEPT_EXTENSION_BYTES => &name[dot..],
        _ => "",
    };
    let mut end = MAX_NAME_BYTES - extension.len();
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{extension}", &name[..end]).into()
}

/// Names Windows keeps for devices, whatever the extension, and this app's own working folder.
fn is_reserved(name: &str) -> bool {
    if name.eq_ignore_ascii_case(PARTIAL_FOLDER) {
        return true;
    }
    let stem = name.split('.').next().unwrap_or(name).trim_end_matches(' ');
    let upper = stem.to_uppercase();
    if matches!(
        upper.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) {
        return true;
    }
    let number = upper
        .strip_prefix("COM")
        .or_else(|| upper.strip_prefix("LPT"));
    matches!(
        number,
        Some(
            "0" | "1"
                | "2"
                | "3"
                | "4"
                | "5"
                | "6"
                | "7"
                | "8"
                | "9"
                | "\u{b9}"
                | "\u{b2}"
                | "\u{b3}"
        )
    )
}

/// The name to try after `name` is taken: `report.pdf` becomes `report (2).pdf`. Folders are
/// numbered at the end of the whole name, because a dot in a folder name starts no extension.
pub fn numbered(name: &str, number: u32, is_folder: bool) -> String {
    if number < 2 {
        return name.to_string();
    }
    match name.rfind('.') {
        Some(dot) if dot > 0 && !is_folder => {
            format!("{} ({number}){}", &name[..dot], &name[dot..])
        }
        _ => format!("{name} ({number})"),
    }
}
