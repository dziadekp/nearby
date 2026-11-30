//! The encrypted channel: Noise XX over TCP. There is no unencrypted mode.
//!
//! Every message on the socket is a 4-byte big-endian length, then one Noise message.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use snow::{Builder, HandshakeState, TransportState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::identity::Identity;
use crate::types::PeerId;

const NOISE_PATTERN: &str = "Noise_XX_25519_ChaChaPoly_BLAKE2s";
const NOISE_PAIRING_PATTERN: &str = "Noise_XXpsk3_25519_ChaChaPoly_BLAKE2s";
/// The location of the pre-shared key in [`NOISE_PAIRING_PATTERN`].
const PSK_LOCATION: u8 = 3;
/// The Noise limit for one message, including its authentication tag.
const MAX_NOISE_MESSAGE: usize = 65535;
const TAG_LEN: usize = 16;
/// The most plaintext one call to [`SecureStream::send`] can carry.
pub const MAX_PLAINTEXT: usize = MAX_NOISE_MESSAGE - TAG_LEN;
/// Handshake messages carry only keys, 96 bytes at most, and arrive before anyone is authenticated.
const MAX_HANDSHAKE_MESSAGE: usize = 128;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// A silent socket is given up on after this long, so a vanished computer can't hang a transfer.
const IO_TIMEOUT: Duration = Duration::from_secs(60);
const CONNECTION_LOST: &str = "The connection to the other computer was lost.";
const DROPPED_AFTER_HANDSHAKE: &str = "The other computer closed the connection right after \
    connecting. It may not be paired with this one, or it may be too busy.";

pub(crate) fn noise_builder() -> Builder<'static> {
    Builder::new(
        NOISE_PATTERN
            .parse()
            .expect("the pattern is a valid Noise name"),
    )
}

/// An encrypted, authenticated connection to the computer holding [`SecureStream::remote_id`].
pub struct SecureStream {
    tcp: TcpStream,
    noise: TransportState,
    remote: PeerId,
    buffer: Vec<u8>,
    /// False until the other computer's first message arrives. A peer gate that refuses this
    /// computer is the one thing that closes the line while this is still false.
    heard_from_remote: bool,
}

/// Connects and runs the handshake as the initiator. The caller must compare `remote_id` with the
/// key it expects before sending anything: the handshake alone only proves who answered.
pub async fn connect(addr: SocketAddr, identity: &Identity) -> Result<SecureStream> {
    let handshake = async {
        let tcp = TcpStream::connect(addr).await?;
        let noise = noise_builder()
            .local_private_key(identity.private_key())?
            .build_initiator()?;
        finish_handshake(tcp, noise).await
    };
    timeout(HANDSHAKE_TIMEOUT, handshake)
        .await
        .with_context(|| format!("Timed out connecting to {addr}."))?
        .with_context(|| format!("Could not connect to {addr}."))
}

/// Runs the handshake as the responder and returns the key the other side proved it holds.
/// Reads no frame: the caller's peer gate decides what happens next.
pub async fn accept(tcp: TcpStream, identity: &Identity) -> Result<(SecureStream, PeerId)> {
    let handshake = async {
        let noise = noise_builder()
            .local_private_key(identity.private_key())?
            .build_responder()?;
        finish_handshake(tcp, noise).await
    };
    let stream = timeout(HANDSHAKE_TIMEOUT, handshake)
        .await
        .context("The handshake timed out.")??;
    let remote = stream.remote;
    Ok((stream, remote))
}

/// The joining side of a pairing, on a connection that has already run SPAKE2. Finishing proves
/// nothing yet: the other computer's first message on the returned stream is what shows it holds
/// the same key.
pub(crate) async fn pair_as_initiator(
    tcp: TcpStream,
    identity: &Identity,
    psk: &[u8; 32],
    prologue: &[u8],
) -> Result<SecureStream> {
    let noise = pairing_builder(identity, psk, prologue)?.build_initiator()?;
    finish_handshake(tcp, noise).await
}

/// The side showing the code. Finishing proves the other computer holds the same key.
pub(crate) async fn pair_as_responder(
    tcp: TcpStream,
    identity: &Identity,
    psk: &[u8; 32],
    prologue: &[u8],
) -> Result<SecureStream> {
    let noise = pairing_builder(identity, psk, prologue)?.build_responder()?;
    finish_handshake(tcp, noise).await
}

fn pairing_builder<'a>(
    identity: &'a Identity,
    psk: &'a [u8; 32],
    prologue: &'a [u8],
) -> Result<Builder<'a>> {
    let pattern = NOISE_PAIRING_PATTERN
        .parse()
        .expect("the pattern is a valid Noise name");
    Ok(Builder::new(pattern)
        .local_private_key(identity.private_key())?
        .psk(PSK_LOCATION, psk)?
        .prologue(prologue)?)
}

async fn finish_handshake(mut tcp: TcpStream, mut noise: HandshakeState) -> Result<SecureStream> {
    tcp.set_nodelay(true)?;
    let mut buffer = vec![0u8; MAX_NOISE_MESSAGE];
    while !noise.is_handshake_finished() {
        if noise.is_my_turn() {
            let len = noise.write_message(&[], &mut buffer)?;
            write_message(&mut tcp, &buffer[..len]).await?;
        } else {
            let message = read_message(&mut tcp, MAX_HANDSHAKE_MESSAGE).await?;
            noise.read_message(&message, &mut buffer)?;
        }
    }
    let Some(remote) = noise.get_remote_static() else {
        bail!("The other computer did not present a key.");
    };
    let remote = PeerId(remote.try_into()?);
    Ok(SecureStream {
        tcp,
        noise: noise.into_transport_mode()?,
        remote,
        buffer,
        heard_from_remote: false,
    })
}

async fn write_message(tcp: &mut TcpStream, message: &[u8]) -> Result<()> {
    let mut framed = Vec::with_capacity(4 + message.len());
    framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
    framed.extend_from_slice(message);
    tcp.write_all(&framed).await?;
    Ok(())
}

async fn read_message(tcp: &mut TcpStream, max: usize) -> Result<Vec<u8>> {
    let mut len = [0u8; 4];
    tcp.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len) as usize;
    if len > max {
        bail!("The other computer sent a message that is too long.");
    }
    let mut message = vec![0u8; len];
    tcp.read_exact(&mut message).await?;
    Ok(message)
}

impl SecureStream {
    /// The Noise static key the other computer proved it holds.
    pub fn remote_id(&self) -> PeerId {
        self.remote
    }

    /// Whether something from the other computer is already waiting, or the line has closed.
    /// Never waits, so a sender can look between chunks.
    pub async fn has_incoming(&self) -> bool {
        let mut byte = [0u8; 1];
        timeout(Duration::ZERO, self.tcp.peek(&mut byte))
            .await
            .is_ok()
    }

    /// Encrypts and sends one message of at most [`MAX_PLAINTEXT`] bytes.
    pub async fn send(&mut self, plaintext: &[u8]) -> Result<()> {
        if plaintext.len() > MAX_PLAINTEXT {
            bail!("A message is too long to send.");
        }
        let len = self.noise.write_message(plaintext, &mut self.buffer)?;
        timeout(
            IO_TIMEOUT,
            write_message(&mut self.tcp, &self.buffer[..len]),
        )
        .await
        .context("The other computer stopped responding.")?
        .context(CONNECTION_LOST)
    }

    /// Receives and decrypts one message. Fails on anything altered in transit.
    pub async fn recv(&mut self) -> Result<Vec<u8>> {
        let message = timeout(IO_TIMEOUT, read_message(&mut self.tcp, MAX_NOISE_MESSAGE))
            .await
            .context("The other computer stopped responding.")?
            .context(if self.heard_from_remote {
                CONNECTION_LOST
            } else {
                DROPPED_AFTER_HANDSHAKE
            })?;
        self.heard_from_remote = true;
        let len = self.noise.read_message(&message, &mut self.buffer)?;
        Ok(self.buffer[..len].to_vec())
    }
}
