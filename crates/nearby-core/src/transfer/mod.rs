//! Moving files over a secure stream.

use std::io::{self, Read};

pub mod receive;
pub mod send;

/// Hashes the next `len` bytes, or all there are if that is fewer, and says how many it got. The
/// hasher can carry on from there. Disk work: run it on a blocking thread.
pub(crate) fn hash_prefix(reader: &mut impl Read, len: u64) -> io::Result<(blake3::Hasher, u64)> {
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    let mut done = 0u64;
    while done < len {
        let want = buffer.len().min((len - done) as usize);
        match reader.read(&mut buffer[..want]) {
            Ok(0) => break,
            Ok(read) => {
                hasher.update(&buffer[..read]);
                done += read as u64;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok((hasher, done))
}
