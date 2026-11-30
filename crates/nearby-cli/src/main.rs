//! A small program for testing the core by hand.

use std::io::{Read, Write};
use std::net::SocketAddr;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use clap::{Parser, Subcommand};
use nearby_core::pairing::CODE_LIFETIME;
use nearby_core::{
    BlockReason, Engine, EngineConfig, Event, EventSink, Identity, PairTarget, PeerId,
    SecretBackend, SystemClock,
};

const DEFAULT_PORT: u16 = 47820;
const DEFAULT_RAW_PORT: u16 = 47821;
static NO_DISCOVERY: AtomicBool = AtomicBool::new(false);
const DEFAULT_NAME: &str = "nearby-cli";

#[derive(Parser)]
#[command(name = "nearby", about = "Test program for the nearby sharing core")]
struct Cli {
    /// Folder holding this computer's key and paired computers.
    #[arg(long)]
    data_dir: PathBuf,
    /// Do not look for other computers automatically. For testing typed addresses.
    #[arg(long)]
    no_discovery: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print this computer's id.
    Id,
    /// Show a pairing code and wait for another computer to type it.
    PairShow {
        #[arg(long, default_value_t = DEFAULT_PORT)]
        port: u16,
        /// The name the other computer will know this one by.
        #[arg(long, default_value = DEFAULT_NAME)]
        name: String,
    },
    /// Pair with the computer showing a code.
    PairJoin {
        /// Where the other computer is listening.
        #[arg(long)]
        addr: SocketAddr,
        #[arg(long)]
        code: String,
        /// The name the other computer will know this one by.
        #[arg(long, default_value = DEFAULT_NAME)]
        name: String,
    },
    /// Wait for files from paired computers.
    Serve {
        #[arg(long, default_value_t = DEFAULT_PORT)]
        port: u16,
        /// Where received files go. Defaults to "received" inside the data folder.
        #[arg(long)]
        receive_folder: Option<PathBuf>,
    },
    /// List paired computers and whether each answers right now, then list computers in pairing
    /// mode.
    Peers {
        /// How long to look, in seconds.
        #[arg(long, default_value_t = 4)]
        wait: u64,
    },
    /// Tell this computer where a paired computer is, for when it can't be found by itself.
    SetAddress {
        #[arg(long)]
        peer: PeerId,
        /// The other computer's address and port, for example 192.168.1.23:47820.
        addr: SocketAddr,
    },
    /// Explain why a paired computer can't be seen, or check this computer's network alone.
    Doctor {
        #[arg(long)]
        peer: Option<PeerId>,
        /// How long to look first, in seconds.
        #[arg(long, default_value_t = 4)]
        wait: u64,
    },
    /// Send one file to a paired computer.
    Send {
        #[arg(long)]
        to: PeerId,
        path: PathBuf,
    },
    /// Send some text to a paired computer that is running `serve`.
    SendText {
        #[arg(long)]
        to: PeerId,
        text: String,
    },
    /// Send a generated dummy file to a paired computer and print the speed in MB/s.
    Bench {
        #[arg(long)]
        to: PeerId,
        /// Size of the dummy file, for example 500MB or 5GB (or a plain number of bytes).
        #[arg(long, value_parser = parse_size)]
        size: u64,
    },
    /// Measure the plain link with no encryption and no file, for comparison with `bench`.
    Rawbench {
        #[command(subcommand)]
        side: RawSide,
    },
}

#[derive(Subcommand)]
enum RawSide {
    /// Wait for a raw-speed test and print the speed of each one received.
    Serve {
        #[arg(long, default_value_t = DEFAULT_RAW_PORT)]
        port: u16,
    },
    /// Send random bytes to a computer running `rawbench serve` and print the speed.
    Connect {
        addr: SocketAddr,
        #[arg(long, value_parser = parse_size)]
        size: u64,
    },
}

struct ChannelSink(mpsc::Sender<Event>);

impl EventSink for ChannelSink {
    fn on_event(&self, event: Event) {
        let _ = self.0.send(event);
    }
}

fn secrets_in(data_dir: &Path) -> SecretBackend {
    SecretBackend::FileForTests(data_dir.join("secrets"))
}

fn start_engine(
    data_dir: &Path,
    listen_port: u16,
    receive_folder: PathBuf,
    device_name: &str,
) -> Result<(Engine, mpsc::Receiver<Event>)> {
    let (tx, events) = mpsc::channel();
    let engine = Engine::start(
        EngineConfig {
            data_dir: data_dir.to_path_buf(),
            device_name: device_name.to_string(),
            secrets: secrets_in(data_dir),
            listen_port,
            discovery: !NO_DISCOVERY.load(Ordering::Relaxed),
            receive_folder: Some(receive_folder),
            clock: Arc::new(SystemClock),
            same_machine_for_tests: false,
        },
        Arc::new(ChannelSink(tx)),
    )?;
    Ok((engine, events))
}

fn main() -> Result<()> {
    let Cli {
        data_dir,
        no_discovery,
        command,
    } = Cli::parse();
    NO_DISCOVERY.store(no_discovery, Ordering::Relaxed);
    match command {
        Command::Id => println!("{}", Identity::load_or_create(&secrets_in(&data_dir))?.id()),
        Command::PairShow { port, name } => {
            let (engine, events) = start_engine(&data_dir, port, data_dir.join("received"), &name)?;
            let code = engine.begin_pairing()?;
            println!("Id: {}", engine.device_id());
            println!("Listening on port {}.", engine.listen_addr().port());
            println!(
                "Pairing code: {code}. Type it on the other computer within {} minutes.",
                CODE_LIFETIME.as_secs() / 60
            );
            let peer = wait_for_pairing(&events)?;
            print_paired(&engine, peer);
            engine.stop();
        }
        Command::PairJoin { addr, code, name } => {
            let (engine, _events) = start_engine(&data_dir, 0, data_dir.join("received"), &name)?;
            let peer = engine.complete_pairing(PairTarget::Address(addr), &code)?;
            print_paired(&engine, peer);
            engine.stop();
        }
        Command::Serve {
            port,
            receive_folder,
        } => {
            let folder = receive_folder.unwrap_or_else(|| data_dir.join("received"));
            let (engine, _events) = start_engine(&data_dir, port, folder.clone(), DEFAULT_NAME)?;
            println!("Id: {}", engine.device_id());
            println!("Listening on port {}.", engine.listen_addr().port());
            println!(
                "Saving files to {}. Press Ctrl-C to stop.",
                folder.display()
            );
            loop {
                std::thread::park();
            }
        }
        Command::Doctor { peer, wait } => {
            let (engine, _events) =
                start_engine(&data_dir, 0, data_dir.join("received"), DEFAULT_NAME)?;
            std::thread::sleep(std::time::Duration::from_secs(wait));
            let d = engine.diagnose(peer.as_ref());
            println!("{:?}: {}", d.cause, d.message);
            if let Some(fix) = d.fix {
                println!("What to do: {fix}");
            }
            engine.stop();
        }
        Command::Peers { wait } => {
            let (engine, _events) =
                start_engine(&data_dir, 0, data_dir.join("received"), DEFAULT_NAME)?;
            std::thread::sleep(std::time::Duration::from_secs(wait));
            for peer in engine.peers() {
                let state = if peer.reachable {
                    "reachable"
                } else {
                    "offline"
                };
                println!("{} \"{}\": {state}", peer.id, peer.name);
            }
            for candidate in engine.pairing_candidates() {
                println!(
                    "In pairing mode: \"{}\" at {} (id {})",
                    candidate.name, candidate.addr, candidate.id
                );
            }
            engine.stop();
        }
        Command::SetAddress { peer, addr } => {
            let (engine, _events) =
                start_engine(&data_dir, 0, data_dir.join("received"), DEFAULT_NAME)?;
            engine.set_manual_address(&peer, addr)?;
            // Give the check at that address a moment, then say what happened.
            std::thread::sleep(Duration::from_secs(3));
            let reachable = engine
                .peers()
                .into_iter()
                .any(|status| status.id == peer && status.reachable);
            engine.stop();
            println!("Saved {addr}.");
            if reachable {
                println!("That computer answers there.");
            } else {
                println!("That computer does not answer there yet. Is it running `serve`?");
            }
        }
        Command::Bench { to, size } => {
            let folder = data_dir.join("bench");
            std::fs::create_dir_all(&folder)?;
            // A new name each run, so each run's copy on the other computer can be told apart.
            let stamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs());
            let dummy = folder.join(format!("bench-{size}-bytes-{stamp}.bin"));
            // Sparse where the disk allows it: the file only has to exist and have the right size.
            std::fs::File::create(&dummy)?.set_len(size)?;
            let (engine, events) =
                start_engine(&data_dir, 0, data_dir.join("received"), DEFAULT_NAME)?;
            let started = Instant::now();
            if let Err(error) = engine.send_paths(&to, vec![dummy.clone()]) {
                let _ = std::fs::remove_file(&dummy);
                return Err(error);
            }
            let outcome = loop {
                let event = events
                    .recv()
                    .context("The engine stopped before finishing the send.")?;
                match event {
                    Event::Sent { .. } => break Ok(()),
                    Event::Failed { reason, .. } => break Err(anyhow!(reason)),
                    Event::Blocked { reason, .. } => {
                        break Err(anyhow!("The send stopped: {}", blocked_reason(reason)));
                    }
                    _ => {}
                }
            };
            let elapsed = started.elapsed();
            engine.stop();
            let _ = std::fs::remove_file(&dummy);
            outcome?;
            println!("Sent {size} bytes in {:.2} s.", elapsed.as_secs_f64());
            println!("Speed: {:.1} MB/s", megabytes_per_second(size, elapsed));
            println!(
                "The other computer keeps its copy in its received folder. Delete it when done."
            );
        }
        Command::Rawbench { side } => match side {
            RawSide::Serve { port } => raw_serve(port)?,
            RawSide::Connect { addr, size } => raw_connect(addr, size)?,
        },
        Command::SendText { to, text } => {
            let (engine, events) =
                start_engine(&data_dir, 0, data_dir.join("received"), DEFAULT_NAME)?;
            // A moment to find the other computer, since text is only sent to one that answers.
            let mut tries = 0;
            let mut sending = engine.send_text(&to, text.clone());
            while sending.is_err() && tries < 8 {
                tries += 1;
                std::thread::sleep(Duration::from_millis(500));
                sending = engine.send_text(&to, text.clone());
            }
            let id = sending?;
            let outcome = loop {
                let event = events
                    .recv()
                    .context("The engine stopped before finishing the send.")?;
                match event {
                    Event::Sent { send_id, .. } if send_id == id => break Ok(()),
                    Event::Failed { send_id, reason } if send_id == id => {
                        break Err(anyhow!(reason));
                    }
                    _ => {}
                }
            };
            engine.stop();
            outcome?;
            println!("Sent.");
        }
        Command::Send { to, path } => {
            let (engine, events) =
                start_engine(&data_dir, 0, data_dir.join("received"), DEFAULT_NAME)?;
            let id = engine.send_paths(&to, vec![path])?;
            let outcome = loop {
                let event = events
                    .recv()
                    .context("The engine stopped before finishing the send.")?;
                match event {
                    Event::Sent { send_id, .. } if send_id == id => break Ok(()),
                    Event::Failed { send_id, reason } if send_id == id => {
                        break Err(anyhow!(reason));
                    }
                    Event::Blocked { send_id, reason } if send_id == id => {
                        break Err(anyhow!("The send stopped: {}", blocked_reason(reason)));
                    }
                    _ => {}
                }
            };
            engine.stop();
            outcome?;
            println!("Sent.");
        }
    }
    Ok(())
}

fn blocked_reason(reason: BlockReason) -> &'static str {
    match reason {
        BlockReason::Changed => "a file changed while it was being sent.",
        BlockReason::Missing => "a file is no longer there.",
    }
}

/// Waits for the code's end. The engine reports every way it can end, including running out.
fn wait_for_pairing(events: &mpsc::Receiver<Event>) -> Result<PeerId> {
    loop {
        let event = events
            .recv()
            .context("The engine stopped before the pairing ended.")?;
        match event {
            Event::PairingFinished { peer } => return Ok(peer),
            Event::PairingEnded { reason } => bail!("{reason}"),
            _ => {}
        }
    }
}

fn print_paired(engine: &Engine, peer: PeerId) {
    let name = engine
        .peers()
        .into_iter()
        .find(|status| status.id == peer)
        .map_or_else(String::new, |status| status.name);
    println!("Paired with \"{name}\", id {peer}.");
}

/// Reads "5GB", "500 MB", "64KB" or a plain number of bytes. A GB is 1000 MB, as on drive labels.
fn parse_size(text: &str) -> Result<u64, String> {
    let text = text.trim().to_ascii_uppercase();
    let digits_end = text
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(digits_end);
    let number: f64 = number
        .parse()
        .map_err(|_| format!("\"{text}\" is not a size. Try 500MB or 5GB."))?;
    let factor: f64 = match unit.trim() {
        "" | "B" => 1.0,
        "KB" => 1e3,
        "MB" => 1e6,
        "GB" => 1e9,
        _ => return Err(format!("Unknown unit in \"{text}\". Use KB, MB or GB.")),
    };
    let bytes = number * factor;
    if bytes < 1.0 {
        return Err("The size must be at least 1 byte.".to_string());
    }
    Ok(bytes as u64)
}

fn megabytes_per_second(bytes: u64, elapsed: Duration) -> f64 {
    bytes as f64 / 1e6 / elapsed.as_secs_f64().max(1e-9)
}

/// Waits for raw-speed tests. Each connection sends bytes until it closes its sending side; the
/// reply byte tells the sender every byte arrived.
fn raw_serve(port: u16) -> Result<()> {
    let listener = TcpListener::bind(("0.0.0.0", port))
        .with_context(|| format!("Could not listen on port {port}."))?;
    println!("Raw-speed test listening on port {port}. Press Ctrl-C to stop.");
    for stream in listener.incoming() {
        // One reset connection or stray connect must not end the server.
        match stream {
            Ok(stream) => {
                if let Err(error) = raw_serve_one(stream) {
                    println!("That connection failed: {error}. Still listening.");
                }
            }
            Err(error) => println!("Could not accept a connection: {error}. Still listening."),
        }
    }
    Ok(())
}

fn raw_connect(addr: SocketAddr, size: u64) -> Result<()> {
    let mut chunk = vec![0u8; 1 << 20];
    getrandom::fill(&mut chunk).map_err(|e| anyhow!("No random bytes: {e}"))?;
    let mut stream =
        TcpStream::connect(addr).with_context(|| format!("Could not connect to {addr}."))?;
    stream.set_nodelay(true)?;
    let started = Instant::now();
    let mut left = size;
    while left > 0 {
        let n = left.min(chunk.len() as u64) as usize;
        stream.write_all(&chunk[..n])?;
        left -= n as u64;
    }
    stream.shutdown(Shutdown::Write)?;
    let mut ack = [0u8; 1];
    stream
        .read_exact(&mut ack)
        .context("The other computer closed before confirming.")?;
    let elapsed = started.elapsed();
    println!("Sent {size} bytes in {:.2} s.", elapsed.as_secs_f64());
    println!("Raw speed: {:.1} MB/s", megabytes_per_second(size, elapsed));
    Ok(())
}

fn raw_serve_one(mut stream: TcpStream) -> Result<()> {
    let peer = stream.peer_addr()?;
    let started = Instant::now();
    let mut buffer = vec![0u8; 1 << 20];
    let mut total = 0u64;
    loop {
        let n = stream.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        total += n as u64;
    }
    let elapsed = started.elapsed();
    stream.write_all(&[1])?;
    println!(
        "Received {total} bytes from {peer}. Raw speed: {:.1} MB/s",
        megabytes_per_second(total, elapsed)
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::parse_size;

    #[test]
    fn sizes_read_as_typed() {
        assert_eq!(parse_size("5GB"), Ok(5_000_000_000));
        assert_eq!(parse_size(" 500 mb "), Ok(500_000_000));
        assert_eq!(parse_size("1234"), Ok(1234));
        assert!(parse_size("5 parsecs").is_err());
        assert!(parse_size("0").is_err());
    }
}
