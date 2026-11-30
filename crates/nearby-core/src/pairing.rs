//! Pairing two computers with a short typed code.
//!
//! One computer shows a code. The other opens a connection that starts with [`PREFACE`], and the
//! two run SPAKE2 over plain frames, which turns the code into a strong shared key without letting
//! a listener test guesses later. That key, bound to everything said so far, becomes the pre-shared
//! key of a `Noise_XXpsk3` handshake, which authenticates both static keys. Device names travel
//! inside that channel.
//!
//! A code buys one attempt. The first connection that greets properly takes the code out of the
//! engine for good, before anything it says is looked at, and no other attempt can start until
//! this one has ended. So guessing costs a code per guess, however the attempt ends. The computer
//! showing the code hears about it through `Event::PairingEnded`, as it does when the code runs out.
//!
//! Nothing is stored until the code is proven both ways. The joining computer's last handshake
//! message proves it to the computer showing the code. The name that computer then sends proves
//! it back. The computer showing the code saves first and says so, and only then does the joining
//! computer save.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use spake2::{Ed25519Group, Identity as SpakeIdentity, Password, Spake2};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::timeout;

use crate::identity::Identity;
use crate::secure::{self, SecureStream};
use crate::store::{Peer, Store};
use crate::types::{Clock, Event, EventSink, PeerId};
use crate::wire::{self, Frame};

/// How long a code can be used for.
pub const CODE_LIFETIME: Duration = Duration::from_secs(5 * 60);
/// The limit on one whole pairing exchange, from either side.
pub const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(15);
/// How often the clock is read while a code is showing, to notice that it ran out.
pub const EXPIRY_CHECK_EVERY: Duration = Duration::from_secs(1);
/// The first bytes of a pairing connection, ending in the version of this protocol. A normal
/// connection starts with the length of a Noise message, whose first byte is always zero, so the
/// first byte alone tells the two apart.
pub const PREFACE: [u8; 8] = *b"NBYPAIR1";
const _: () = assert!(PREFACE[0] != 0);

const CODE_DIGITS: usize = 6;
const CODE_RANGE: u32 = 1_000_000;
const SPAKE_ID_A: &[u8] = b"nearby-pair-v1-A";
const SPAKE_ID_B: &[u8] = b"nearby-pair-v1-B";
/// The exact size of a SPAKE2 message over Ed25519, and the only size accepted.
const SPAKE_MESSAGE_LEN: usize = 33;
const PSK_CONTEXT: &str = "nearby-pair-v1 noise psk";
const MAX_DEVICE_NAME_CHARS: usize = 64;
const UNNAMED: &str = "Unnamed computer";

const BUSY: &str = "A pairing is already under way on this computer.";
const CANCELLED: &str = "The pairing was cancelled.";
// What the computer showing the code is told. These are fixed texts, so they can't carry the code.
const ENDED_DID_NOT_FINISH: &str = "The pairing did not finish. The code may have been typed wrong \
    or the connection may have dropped. Make a new code to try again.";
const ENDED_TOOK_TOO_LONG: &str = "The pairing took too long. Make a new code to try again.";
const ENDED_COULD_NOT_SAVE: &str = "The other computer could not be saved to the list of paired \
    computers. Make a new code to try again.";
const ENDED_RAN_OUT: &str = "The code ran out. Make a new code to try again.";

const DID_NOT_FINISH: &str = "The pairing did not finish. The code may be wrong or the connection \
    may have dropped. Make a new code on the other computer and try again.";
const TIMED_OUT: &str = "The pairing took too long. Make a new code on the other computer and try \
    again.";

/// Whether this connection asks for pairing, going by its first byte. Reads nothing off the line,
/// and waits as long as the caller lets it: the caller owns the deadline.
pub(crate) async fn wants_pairing(tcp: &TcpStream) -> Result<bool> {
    let mut first = [0u8; 1];
    let read = tcp.peek(&mut first).await?;
    if read == 0 {
        bail!("The other computer closed the connection.");
    }
    Ok(first[0] != 0)
}

/// This engine's one pairing slot. Deliberately has no `Debug`, so a code can't reach a log.
pub(crate) struct Pairing {
    device_name: String,
    clock: Arc<dyn Clock>,
    sink: Arc<dyn EventSink>,
    state: Mutex<State>,
}

enum State {
    Idle,
    Showing { code: String, issued: SystemTime },
    Running { cancel: Arc<Notify> },
}

/// Holds the slot while an attempt runs, and frees it however the attempt ends.
struct Attempt<'a> {
    pairing: &'a Pairing,
    cancel: Arc<Notify>,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        *self.pairing.state() = State::Idle;
    }
}

impl Attempt<'_> {
    async fn cancelled(&self) {
        self.cancel.notified().await;
    }
}

impl Pairing {
    pub(crate) fn new(
        device_name: String,
        clock: Arc<dyn Clock>,
        sink: Arc<dyn EventSink>,
    ) -> Pairing {
        Pairing {
            device_name: clean_device_name(&device_name),
            clock,
            sink,
            state: Mutex::new(State::Idle),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// A clock set back past the moment of issue counts as expired, so moving the clock can't
    /// stretch a code's life.
    fn is_live(&self, issued: SystemTime) -> bool {
        self.clock
            .now()
            .duration_since(issued)
            .is_ok_and(|age| age < CODE_LIFETIME)
    }

    fn has_live_code(&self, state: &State) -> bool {
        matches!(state, State::Showing { issued, .. } if self.is_live(*issued))
    }

    /// Makes a new code and returns it with the moment it was issued, which
    /// [`Pairing::watch_expiry`] needs.
    pub(crate) fn begin(&self) -> Result<(String, SystemTime)> {
        let code = new_code()?;
        let issued = self.clock.now();
        let mut state = self.state();
        if matches!(*state, State::Running { .. }) {
            bail!(BUSY);
        }
        // A code that ran out and is being replaced before the next expiry check still ended.
        let ran_out = matches!(&*state, State::Showing { issued, .. } if !self.is_live(*issued));
        *state = State::Showing {
            code: code.clone(),
            issued,
        };
        drop(state);
        if ran_out {
            self.raise_ran_out();
        }
        Ok((code, issued))
    }

    /// Waits while the code issued at `issued` is showing, and raises `PairingEnded` if it runs
    /// out. Ends without an event once that code has been used, cancelled or replaced. If two
    /// watchers share a code, the state change under the lock lets only one of them raise it.
    pub(crate) async fn watch_expiry(&self, issued: SystemTime) {
        loop {
            tokio::time::sleep(EXPIRY_CHECK_EVERY).await;
            let mut state = self.state();
            match &*state {
                State::Showing {
                    issued: current, ..
                } if *current == issued => {
                    if self.is_live(issued) {
                        continue;
                    }
                    *state = State::Idle;
                }
                _ => return,
            }
            drop(state);
            self.raise_ran_out();
            return;
        }
    }

    /// The one place that tells the app a code ran out, whoever noticed first.
    fn raise_ran_out(&self) {
        self.sink.on_event(Event::PairingEnded {
            reason: ENDED_RAN_OUT.to_string(),
        });
    }

    /// Whether a code is showing and still good, so this computer is in pairing mode.
    pub(crate) fn is_showing(&self) -> bool {
        self.has_live_code(&self.state())
    }

    /// The name to show other computers: only while in pairing mode.
    pub(crate) fn device_name(&self) -> &str {
        &self.device_name
    }

    pub(crate) fn cancel(&self) {
        let mut state = self.state();
        if let State::Running { cancel } = &*state {
            cancel.notify_one();
            return;
        }
        *state = State::Idle;
    }

    /// Takes the code out of the slot for good, and starts the one attempt it pays for.
    fn claim(&self) -> Result<(String, Attempt<'_>)> {
        let mut state = self.state();
        let code = match &*state {
            State::Showing { code, issued } if self.is_live(*issued) => code.clone(),
            _ => bail!("No code is waiting."),
        };
        let cancel = Arc::new(Notify::new());
        *state = State::Running {
            cancel: cancel.clone(),
        };
        let attempt = Attempt {
            pairing: self,
            cancel,
        };
        Ok((code, attempt))
    }

    fn start_joining(&self) -> Result<Attempt<'_>> {
        let mut state = self.state();
        if matches!(*state, State::Running { .. }) {
            bail!(BUSY);
        }
        if self.has_live_code(&state) {
            bail!("This computer is showing a pairing code. Cancel it first.");
        }
        // A code that ran out is replaced here, so this is the place that must say so.
        let ran_out = matches!(*state, State::Showing { .. });
        let cancel = Arc::new(Notify::new());
        *state = State::Running {
            cancel: cancel.clone(),
        };
        drop(state);
        if ran_out {
            self.raise_ran_out();
        }
        Ok(Attempt {
            pairing: self,
            cancel,
        })
    }

    /// Answers a connection that [`wants_pairing`]. Out of pairing mode, the connection is dropped
    /// before a byte of it has been read. The greeting must arrive by `deadline`, which the caller
    /// shares with everything else it waits for before this point. `claimed` runs once the code
    /// is taken, which is when the caller stops counting this connection as unproven.
    pub(crate) async fn respond(
        &self,
        mut tcp: TcpStream,
        identity: &Identity,
        store: &Store,
        deadline: tokio::time::Instant,
        claimed: impl FnOnce(),
    ) -> Result<PeerId> {
        if !self.has_live_code(&self.state()) {
            bail!("A pairing connection arrived outside pairing mode.");
        }
        let mut preface = [0u8; PREFACE.len()];
        tokio::time::timeout_at(deadline, tcp.read_exact(&mut preface))
            .await
            .context(TIMED_OUT)??;
        if preface != PREFACE {
            bail!("A connection opened with something other than the pairing greeting.");
        }

        let (code, attempt) = self.claim()?;
        claimed();
        let exchange = async {
            let met = tokio::select! {
                biased;
                () = attempt.cancelled() => return Ok(None),
                met = self.meet_as_responder(tcp, &code, identity) => met,
            };
            let (mut stream, name) = met.context(ENDED_DID_NOT_FINISH)?;
            let remote = stream.remote_id();
            store
                .save_paired(Peer {
                    id: remote,
                    name,
                    addr: None,
                })
                .context(ENDED_COULD_NOT_SAVE)?;
            // The peer is saved whatever happens now. If this never arrives the other computer saves
            // nothing and says so, and pairing again sets both sides right.
            let _ = wire::write_frame(&mut stream, &Frame::PairSaved).await;
            Ok::<_, anyhow::Error>(Some(remote))
        };
        let outcome = timeout(EXCHANGE_TIMEOUT, exchange)
            .await
            .context(ENDED_TOOK_TOO_LONG)
            .and_then(|finished| finished);
        // Freed first, so whoever hears about the end can make a new code straight away.
        drop(attempt);
        match outcome {
            Ok(Some(peer)) => Ok(peer),
            Ok(None) => bail!(CANCELLED),
            Err(error) => {
                // Display gives the outermost context only, which is one of the fixed texts.
                self.sink.on_event(Event::PairingEnded {
                    reason: error.to_string(),
                });
                Err(error)
            }
        }
    }

    async fn meet_as_responder(
        &self,
        mut tcp: TcpStream,
        code: &str,
        identity: &Identity,
    ) -> Result<(SecureStream, String)> {
        let message_a = read_spake_message(&mut tcp).await?;
        let (spake, message_b) = Spake2::<Ed25519Group>::start_b(
            &Password::new(code.as_bytes()),
            &SpakeIdentity::new(SPAKE_ID_A),
            &SpakeIdentity::new(SPAKE_ID_B),
        );
        tcp.write_all(&spake_frame(&message_b)).await?;
        let key = spake
            .finish(&message_a)
            .map_err(|_| anyhow::anyhow!("The other computer's first message was damaged."))?;
        let (psk, prologue) = derive_keys(&key, &message_a, &message_b);

        // Finishing here proves the other computer used the same code.
        let mut stream = secure::pair_as_responder(tcp, identity, &psk, &prologue).await?;
        self.send_name(&mut stream).await?;
        let name = receive_name(&mut stream).await?;
        Ok((stream, name))
    }

    /// Runs the joining side. A code that isn't six digits stays on this computer and costs the
    /// other computer nothing. The code goes nowhere but into SPAKE2.
    pub(crate) async fn join(
        &self,
        addr: SocketAddr,
        code: &str,
        identity: &Identity,
        store: &Store,
    ) -> Result<PeerId> {
        let code = normalize_code(code)?;
        let attempt = self.start_joining()?;
        let exchange = async {
            tokio::select! {
                biased;
                () = attempt.cancelled() => bail!(CANCELLED),
                met = self.meet_as_joiner(addr, &code, identity) => met,
            }
        };
        let (remote, name) = timeout(EXCHANGE_TIMEOUT, exchange)
            .await
            .context(TIMED_OUT)??;
        store.save_paired(Peer {
            id: remote,
            name,
            addr: Some(addr),
        })?;
        Ok(remote)
    }

    async fn meet_as_joiner(
        &self,
        addr: SocketAddr,
        code: &str,
        identity: &Identity,
    ) -> Result<(PeerId, String)> {
        let tcp = TcpStream::connect(addr)
            .await
            .with_context(|| format!("Could not connect to {addr}."))?;
        self.exchange_as_joiner(tcp, code, identity)
            .await
            .context(DID_NOT_FINISH)
    }

    async fn exchange_as_joiner(
        &self,
        mut tcp: TcpStream,
        code: &str,
        identity: &Identity,
    ) -> Result<(PeerId, String)> {
        let (spake, message_a) = Spake2::<Ed25519Group>::start_a(
            &Password::new(code.as_bytes()),
            &SpakeIdentity::new(SPAKE_ID_A),
            &SpakeIdentity::new(SPAKE_ID_B),
        );
        tcp.write_all(&[&PREFACE[..], &spake_frame(&message_a)].concat())
            .await?;
        let message_b = read_spake_message(&mut tcp).await?;
        let key = spake
            .finish(&message_b)
            .map_err(|_| anyhow::anyhow!("The other computer's first message was damaged."))?;
        let (psk, prologue) = derive_keys(&key, &message_a, &message_b);

        let mut stream = secure::pair_as_initiator(tcp, identity, &psk, &prologue).await?;
        // Decrypting this is what proves the other computer used the same code.
        let name = receive_name(&mut stream).await?;
        self.send_name(&mut stream).await?;
        match wire::read_frame(&mut stream).await? {
            Frame::PairSaved => Ok((stream.remote_id(), name)),
            _ => bail!("The other computer sent something unexpected."),
        }
    }

    async fn send_name(&self, stream: &mut SecureStream) -> Result<()> {
        let frame = Frame::PairDevice {
            name: self.device_name.clone(),
        };
        wire::write_frame(stream, &frame).await
    }
}

async fn receive_name(stream: &mut SecureStream) -> Result<String> {
    match wire::read_frame(stream).await? {
        Frame::PairDevice { name } => Ok(clean_device_name(&name)),
        _ => bail!("The other computer sent something unexpected."),
    }
}

fn spake_frame(message: &[u8]) -> Vec<u8> {
    [&(message.len() as u32).to_be_bytes(), message].concat()
}

/// Reads one SPAKE2 frame. Any other length is refused before a byte of it is read.
async fn read_spake_message(tcp: &mut TcpStream) -> Result<Vec<u8>> {
    let mut len = [0u8; 4];
    tcp.read_exact(&mut len).await?;
    if u32::from_be_bytes(len) as usize != SPAKE_MESSAGE_LEN {
        bail!("The other computer sent a message of the wrong size.");
    }
    let mut message = vec![0u8; SPAKE_MESSAGE_LEN];
    tcp.read_exact(&mut message).await?;
    Ok(message)
}

/// The pre-shared key and the Noise prologue. Both cover the protocol's identities and everything
/// sent in the clear, so a changed message fails the handshake, and the SPAKE2 output itself is
/// never used as a key. All the parts have fixed lengths, so they can't be run together.
fn derive_keys(spake_key: &[u8], message_a: &[u8], message_b: &[u8]) -> ([u8; 32], Vec<u8>) {
    let transcript = [&PREFACE, SPAKE_ID_A, SPAKE_ID_B, message_a, message_b].concat();
    let psk = *blake3::Hasher::new_derive_key(PSK_CONTEXT)
        .update(spake_key)
        .update(&transcript)
        .finalize()
        .as_bytes();
    (psk, transcript)
}

/// A uniformly random code from the system's secure random source. Values above the largest whole
/// multiple of the range are drawn again, so no code is likelier than another.
fn new_code() -> Result<String> {
    let limit = u32::MAX - u32::MAX % CODE_RANGE;
    loop {
        let mut random = [0u8; 4];
        getrandom::fill(&mut random).context("Could not get random bytes.")?;
        let value = u32::from_ne_bytes(random);
        if value < limit {
            return Ok(format!(
                "{:0width$}",
                value % CODE_RANGE,
                width = CODE_DIGITS
            ));
        }
    }
}

/// Allows the spaces and dashes people type when reading a code out. The error never repeats what
/// was typed.
fn normalize_code(typed: &str) -> Result<String> {
    let code: String = typed
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '-')
        .collect();
    if code.len() != CODE_DIGITS || !code.bytes().all(|byte| byte.is_ascii_digit()) {
        bail!("A pairing code has {CODE_DIGITS} digits.");
    }
    Ok(code)
}

/// Names are shown on screen and come from the other computer, so they lose anything that could
/// disturb the display, and get a length limit.
pub(crate) fn clean_device_name(name: &str) -> String {
    let visible: String = name
        .chars()
        .filter(|c| !c.is_control() && !is_invisible_or_separator(*c))
        .collect();
    let capped: String = visible.trim().chars().take(MAX_DEVICE_NAME_CHARS).collect();
    match capped.trim_end() {
        "" => UNNAMED.to_string(),
        name => name.to_string(),
    }
}

/// Unicode format characters (direction marks, zero-width characters, byte-order marks, tags)
/// and every separator except a plain space: line and paragraph separators, no-break and other
/// odd spaces. None of them has any use in a name, and several can disturb a display.
pub(crate) fn is_invisible_or_separator(c: char) -> bool {
    (c.is_whitespace() && c != ' ')
        || matches!(c,
            '\u{00ad}' | '\u{0600}'..='\u{0605}' | '\u{061c}' | '\u{06dd}' | '\u{070f}'
            | '\u{0890}'..='\u{0891}' | '\u{08e2}' | '\u{180e}' | '\u{200b}'..='\u{200f}'
            | '\u{202a}'..='\u{202e}' | '\u{2060}'..='\u{2064}' | '\u{2066}'..='\u{206f}'
            | '\u{feff}' | '\u{fff9}'..='\u{fffb}' | '\u{110bd}' | '\u{110cd}'
            | '\u{13430}'..='\u{1343f}' | '\u{1bca0}'..='\u{1bca3}'
            | '\u{1d173}'..='\u{1d17a}' | '\u{e0001}' | '\u{e0020}'..='\u{e007f}')
}
