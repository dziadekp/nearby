//! The commands the window calls. Each one reaches the real `Engine` and does nothing else, so a
//! test on a Mac proves the same path the window takes. Ids cross as text: a `SendId` is 128 bits,
//! which JavaScript numbers cannot hold.
//!
//! Left out on purpose: `Store::add_peer`, which skips pairing.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use nearby_core::queue::id_text;
use nearby_core::{
    ActivityEntry, ActivityResult, BlockReason, Cause, DiskEncryption, Direction, Engine, Event, EventSink, PairTarget, PairingCandidate, PeerId, PeerStatus, SendId,
    Settings, WaitingItem, WaitingState,
};
use serde::Serialize;
use serde_json::{Value, json};

/// The name events travel under to the window.
pub const EVENT_NAME: &str = "nearby://event";

#[derive(Serialize, Debug, PartialEq)]
pub struct PeerView {
    pub id: String,
    pub name: String,
    pub reachable: bool,
    /// Seconds since 1970, when the computer was last seen.
    pub last_seen: Option<u64>,
}

#[derive(Serialize, Debug, PartialEq)]
pub struct CandidateView {
    pub id: String,
    pub name: String,
    pub addr: String,
}

#[derive(Serialize, Debug, PartialEq)]
pub struct WaitingView {
    pub names: Vec<String>,
    pub total_bytes: u64,
    pub created: u64,
    pub expires: u64,
    pub id: String,
    pub to: String,
    pub state: String,
}

fn secs(time: SystemTime) -> u64 {
    time.duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn parse_send_id(text: &str) -> Result<SendId> {
    Ok(SendId(u128::from_str_radix(text, 16).context("That is not a send id.")?))
}

pub fn peers(engine: &Engine) -> Vec<PeerView> {
    engine.peers().into_iter().map(peer_view).collect()
}

fn peer_view(p: PeerStatus) -> PeerView {
    PeerView { id: p.id.to_string(), name: p.name, reachable: p.reachable, last_seen: p.last_seen.map(secs) }
}

pub fn refresh_now(engine: &Engine) {
    engine.refresh_now();
}

/// Starts pairing and returns the code to show. Right after a cancel the engine can briefly refuse,
/// so it is tried a few times.
pub fn begin_pairing(engine: &Engine) -> Result<String> {
    let mut last = None;
    for _ in 0..5 {
        match engine.begin_pairing() {
            Ok(code) => return Ok(code),
            Err(error) => last = Some(error),
        }
        std::thread::sleep(Duration::from_millis(300));
    }
    Err(last.expect("at least one attempt"))
}

pub fn cancel_pairing(engine: &Engine) {
    engine.cancel_pairing();
}

pub fn pairing_candidates(engine: &Engine) -> Vec<CandidateView> {
    engine.pairing_candidates().into_iter().map(candidate_view).collect()
}

fn candidate_view(c: PairingCandidate) -> CandidateView {
    CandidateView { id: c.id, name: c.name, addr: c.addr.to_string() }
}

/// `target` is a candidate id from `pairing_candidates`, or an address written `host:port`
/// prefixed with `addr:`. The engine's call blocks and panics inside an async runtime, which is
/// where Tauri runs commands, so it runs on a blocking thread.
pub async fn complete_pairing(engine: Arc<Engine>, target: String, code: String) -> Result<String> {
    tauri::async_runtime::spawn_blocking(move || -> Result<String> {
        let target = match target.strip_prefix("addr:") {
            Some(text) => PairTarget::Address(parse_address(text)?),
            None => PairTarget::Candidate(target),
        };
        Ok(engine.complete_pairing(target, &code)?.to_string())
    })
    .await
    .context("Pairing stopped unexpectedly.")?
}

pub fn forget(engine: &Engine, id: &str) -> Result<()> {
    engine.forget(&id.parse::<PeerId>()?)
}

pub fn send_paths(engine: &Engine, to: &str, paths: Vec<String>) -> Result<String> {
    if paths.is_empty() {
        bail!("There is nothing to send.");
    }
    let id = engine.send_paths(&to.parse::<PeerId>()?, paths.into_iter().map(PathBuf::from).collect())?;
    Ok(id_text(id))
}

pub fn send_text(engine: &Engine, to: &str, text: String) -> Result<String> {
    if text.is_empty() {
        bail!("There is nothing to send.");
    }
    Ok(id_text(engine.send_text(&to.parse::<PeerId>()?, text)?))
}

/// The name shown for this computer.
pub fn this_computer() -> String {
    std::env::var("COMPUTERNAME").ok().filter(|n| !n.is_empty()).unwrap_or_else(|| "Windows PC".into())
}

pub fn waiting(engine: &Engine) -> Vec<WaitingView> {
    engine.waiting().into_iter().map(waiting_view).collect()
}

fn waiting_view(w: WaitingItem) -> WaitingView {
    let state = match w.state {
        WaitingState::Waiting => "waiting".to_string(),
        WaitingState::Sending => "sending".to_string(),
        WaitingState::Blocked(BlockReason::Changed) => "blocked:changed".to_string(),
        WaitingState::Blocked(BlockReason::Missing) => "blocked:missing".to_string(),
    };
    WaitingView { id: id_text(w.id), to: w.to.to_string(), state, names: w.names, total_bytes: w.total_bytes, created: secs(w.created), expires: secs(w.expires) }
}

pub fn cancel(engine: &Engine, send_id: &str) -> Result<()> {
    engine.cancel(parse_send_id(send_id)?)
}

pub fn resend_latest(engine: &Engine, send_id: &str) -> Result<String> {
    Ok(id_text(engine.resend_latest(parse_send_id(send_id)?)?))
}

/// What the window receives. The window reads `kind` and shows the rest as plain text.
pub fn event_json(event: &Event) -> Value {
    match event {
        Event::PeersChanged => json!({"kind": "peers_changed"}),
        Event::Sent { send_id, peer } => json!({"kind": "sent", "send_id": id_text(*send_id), "peer": peer.to_string()}),
        Event::Failed { send_id, reason } => json!({"kind": "failed", "send_id": id_text(*send_id), "reason": reason}),
        Event::Progress { send_id, done, total } => json!({"kind": "progress", "send_id": id_text(*send_id), "done": done, "total": total}),
        Event::Blocked { send_id, reason } => json!({"kind": "blocked", "send_id": id_text(*send_id), "reason": format!("{reason:?}").to_lowercase()}),
        Event::Expired { send_id } => json!({"kind": "expired", "send_id": id_text(*send_id)}),
        Event::Skipped { send_id, paths } => json!({"kind": "skipped", "send_id": id_text(*send_id), "paths": paths.iter().map(|p| p.display().to_string()).collect::<Vec<_>>()}),
        Event::ItemsReceived { from, paths } => json!({"kind": "items_received", "from": from.to_string(), "names": paths.iter().filter_map(|p| p.file_name()).map(|n| n.to_string_lossy().into_owned()).collect::<Vec<_>>()}),
        // The window never holds received text: it goes to the clipboard in Rust.
        Event::TextReceived { from, .. } => json!({"kind": "text_received", "from": from.to_string()}),
        Event::OfferChanged { from } => json!({"kind": "offer_changed", "from": from.to_string()}),
        Event::PairingFinished { peer } => json!({"kind": "pairing_finished", "peer": peer.to_string()}),
        Event::PairingEnded { reason } => json!({"kind": "pairing_ended", "reason": reason}),
    }
}

/// Passes each engine event on as JSON, through `emit`. The app gives it a function that emits
/// under [`EVENT_NAME`].
pub struct JsonSink<F: Fn(Value) + Send + Sync>(pub F);

impl<F: Fn(Value) + Send + Sync> EventSink for JsonSink<F> {
    fn on_event(&self, event: Event) {
        (self.0)(event_json(&event));
    }
}

/// How many arrivals are kept.
const ARRIVALS_KEPT: usize = 10;
const TEXTS_KEPT: usize = 20;

/// One text that went out or came in, as the window shows it.
#[derive(Serialize, Debug, PartialEq, Clone)]
pub struct TextView {
    pub id: String,
    pub sent: bool,
    pub computer: String,
    pub text: String,
    /// Seconds since 1970.
    pub when: u64,
}

/// The latest texts in both directions, newest first, so one can be read and copied again
/// after the clipboard has moved on. In memory only: gone when Nearby quits, never on disk.
#[derive(Default)]
pub struct Texts {
    inner: Mutex<(u64, Vec<TextView>)>,
}

impl Texts {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&self, sent: bool, computer: &str, text: &str) -> String {
        let when = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.0 += 1;
        let id = guard.0.to_string();
        guard.1.insert(0, TextView { id: id.clone(), sent, computer: computer.to_string(), text: text.to_string(), when });
        guard.1.truncate(TEXTS_KEPT);
        id
    }

    pub fn views(&self) -> Vec<TextView> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).1.clone()
    }

    pub fn text_of(&self, id: &str) -> Option<String> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).1.iter().find(|t| t.id == id).map(|t| t.text.clone())
    }

    pub fn remove(&self, id: &str) {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).1.retain(|t| t.id != id);
    }
}

/// The name of a paired computer, for labelling a text sent to it.
pub fn peer_name(engine: &Engine, id: &str) -> String {
    engine.peers().into_iter().find(|p| p.id.to_string() == id).map_or_else(|| "another computer".to_string(), |p| p.name)
}

#[derive(Serialize, Debug, PartialEq)]
pub struct ArrivalView {
    pub id: String,
    pub computer: String,
    pub body: String,
    /// Whether there is a received file to show in its folder.
    pub can_show: bool,
}

struct Arrival {
    id: String,
    computer: String,
    body: String,
    paths: Vec<PathBuf>,
}

/// The latest things that arrived, newest first. The paths stay here: the window only ever sees
/// an id, so it cannot ask for any other place to be revealed.
#[derive(Default)]
pub struct Arrivals {
    inner: Mutex<(u64, Vec<Arrival>)>,
}

impl Arrivals {
    pub fn new() -> Self {
        Self::default()
    }

    /// Lists an arrival and returns its id. `paths` is empty for text.
    pub fn add(&self, computer: &str, body: &str, paths: Vec<PathBuf>) -> String {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.0 += 1;
        let id = guard.0.to_string();
        guard.1.insert(0, Arrival { id: id.clone(), computer: computer.to_string(), body: body.to_string(), paths });
        guard.1.truncate(ARRIVALS_KEPT);
        id
    }

    pub fn views(&self) -> Vec<ArrivalView> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .1
            .iter()
            .map(|a| ArrivalView { id: a.id.clone(), computer: a.computer.clone(), body: a.body.clone(), can_show: !a.paths.is_empty() })
            .collect()
    }

    /// The file to show for that arrival: its first one. Unknown ids and text give nothing.
    pub fn reveal_target(&self, id: &str) -> Option<PathBuf> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.1.iter().find(|a| a.id == id).and_then(|a| a.paths.first().cloned())
    }
}

/// The notification words. No names means text.
pub fn arrival_notice(computer: &str, names: &[String]) -> (String, String) {
    let title = format!("From {computer}");
    let body = match names {
        [] => "Text copied to your clipboard".to_string(),
        [one] => one.clone(),
        [first, rest @ ..] => format!("{first} and {} more", rest.len()),
    };
    (title, body)
}

/// The real paths in a launch's arguments. The first argument is the program. Flags are ignored,
/// relative paths are read from `cwd`, and anything that does not exist is dropped, so a stray
/// argument never starts a send. Each path appears once.
/// Login registration uses this explicit flag; normal launches and Send To stay interactive.
pub fn is_background_launch(args: &[String]) -> bool {
    args.iter().skip(1).any(|arg| arg == "--background")
}

pub fn paths_from_args(args: &[String], cwd: &Path) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = Vec::new();
    for arg in args.iter().skip(1) {
        if arg.is_empty() || arg.starts_with('-') {
            continue;
        }
        let path = cwd.join(arg);
        if !path.exists() {
            continue;
        }
        let same = |other: &PathBuf| match (other.canonicalize(), path.canonicalize()) {
            (Ok(a), Ok(b)) => a == b,
            _ => *other == path,
        };
        if !found.iter().any(same) {
            found.push(path);
        }
    }
    found
}

/// What the window may see of the paths waiting for a computer to be chosen.
#[derive(Serialize, Debug, PartialEq)]
pub struct PendingView {
    pub names: Vec<String>,
    pub count: usize,
}

/// Paths from Send To, held until a computer is chosen. The window only sees names.
#[derive(Default)]
pub struct PendingSend {
    paths: Mutex<Vec<PathBuf>>,
}

impl PendingSend {
    pub fn new() -> Self {
        Self::default()
    }

    /// Replaces any older pending paths.
    pub fn set(&self, paths: Vec<PathBuf>) {
        *self.paths.lock().unwrap_or_else(|e| e.into_inner()) = paths;
    }

    pub fn clear(&self) {
        self.paths.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    pub fn view(&self) -> Option<PendingView> {
        let guard = self.paths.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_empty() {
            return None;
        }
        let names = guard
            .iter()
            .map(|p| p.file_name().map_or_else(|| p.display().to_string(), |n| n.to_string_lossy().into_owned()))
            .collect();
        Some(PendingView { names, count: guard.len() })
    }

    fn snapshot(&self) -> Vec<PathBuf> {
        self.paths.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

/// Sends everything pending as one send. The paths stay pending if the send is refused, so the
/// person can pick again; they are cleared once the engine has queued it.
pub fn send_pending(engine: &Engine, pending: &PendingSend, to: &str) -> Result<String> {
    let paths = pending.snapshot();
    if paths.is_empty() {
        bail!("There is nothing waiting to be sent.");
    }
    let id = engine.send_paths(&to.parse::<PeerId>()?, paths)?;
    pending.clear();
    Ok(id_text(id))
}

/// The event telling the window something is waiting for a computer. Names only.
pub fn pending_event(view: &PendingView) -> Value {
    json!({"kind": "pending_send", "names": view.names, "count": view.count})
}

// ---- settings, activity, "Why can't I see it?" ----

#[derive(Serialize, Debug, PartialEq)]
pub struct ActivityRow {
    /// Seconds since 1970.
    pub when: u64,
    pub computer: String,
    /// "sent", "received" or "problem".
    pub direction: String,
    pub items: Vec<String>,
    pub total_bytes: u64,
    /// "done", "failed" or "stopped".
    pub result: String,
    pub detail: String,
}

fn activity_row(e: ActivityEntry) -> ActivityRow {
    ActivityRow {
        when: secs(e.when),
        computer: e.peer_name,
        direction: match e.direction {
            Direction::Sent => "sent",
            Direction::Received => "received",
            Direction::Problem => "problem",
        }
        .to_string(),
        items: e.items,
        total_bytes: e.total_bytes,
        result: match e.result {
            ActivityResult::Succeeded => "done",
            ActivityResult::Failed => "failed",
            ActivityResult::Blocked => "stopped",
        }
        .to_string(),
        detail: e.detail,
    }
}

pub fn activity(engine: &Engine, limit: usize) -> Vec<ActivityRow> {
    engine.activity(limit).into_iter().map(activity_row).collect()
}

#[derive(Serialize, Debug, PartialEq)]
pub struct SettingsView {
    pub receive_folder: String,
    pub log_retention_days: u32,
}

pub fn settings(engine: &Engine) -> SettingsView {
    let s = engine.settings();
    SettingsView { receive_folder: s.receive_folder.display().to_string(), log_retention_days: s.log_retention_days }
}

pub fn set_settings(engine: &Engine, receive_folder: String, log_retention_days: u32) -> Result<()> {
    engine.set_settings(Settings { receive_folder: PathBuf::from(receive_folder.trim()), log_retention_days })
}

/// One sentence for every finding the core can return. No wildcard arm, so a new `Cause` breaks
/// the build. Same sentences as the Mac, with the firewall one written for Windows.
pub fn cause_sentence(cause: Cause) -> &'static str {
    match cause {
        Cause::Firewall => "A firewall is probably in the way.",
        Cause::MacPermissionDenied => "This computer isn't allowed to reach other computers on your network.",
        Cause::Vpn => "A VPN is probably getting in the way.",
        Cause::RouterBlocking => "Your network probably doesn't let computers see each other.",
        Cause::OtherComputerOff => "The other computer is probably off, asleep, or has Nearby closed.",
        Cause::NoNetwork => "This computer isn't connected to a network.",
        Cause::AllGood => "Nothing wrong was found.",
    }
}

const WINDOWS_FIREWALL_HELP: &str =
    "On Windows: Windows Security, Firewall & network protection, Allow an app through firewall, make sure Nearby is allowed.";

#[derive(Serialize, Debug, PartialEq)]
pub struct FindingView {
    pub headline: String,
    pub message: String,
    pub fix: Option<String>,
    /// Extra steps for this kind of finding, if any.
    pub extra: Option<String>,
}

pub fn diagnose(engine: &Engine, id: Option<&str>) -> Result<FindingView> {
    let peer = match id {
        Some(text) if !text.is_empty() => Some(text.parse::<PeerId>()?),
        _ => None,
    };
    let d = engine.diagnose(peer.as_ref());
    Ok(FindingView {
        headline: cause_sentence(d.cause).to_string(),
        message: d.message,
        fix: d.fix,
        extra: (d.cause == Cause::Firewall).then(|| WINDOWS_FIREWALL_HELP.to_string()),
    })
}

/// "on", "off" or "unknown". The window shows a warning only for "off".
pub fn disk_encryption(engine: &Engine) -> &'static str {
    match engine.disk_encryption() {
        DiskEncryption::On => "on",
        DiskEncryption::Off => "off",
        DiskEncryption::Unknown => "unknown",
    }
}

/// Where the person's own start-at-login choice is kept, in the app's data folder.
pub const AUTOSTART_CHOICE_FILE: &str = "autostart-choice";

/// True when Nearby should put itself back in Windows' start-at-login list: it is not there,
/// and the person never turned it off. `choice` is the saved file's text, `enabled` what
/// Windows says now (None when it can't say).
pub fn should_restore_autostart(choice: Option<&str>, enabled: Option<bool>) -> bool {
    enabled == Some(false) && choice.map(str::trim) != Some("off")
}

/// An address as a person types it: `192.168.1.20:47820`, or just `192.168.1.20`, which gets
/// Nearby's usual port.
pub fn parse_address(text: &str) -> Result<SocketAddr> {
    let text = text.trim();
    if let Ok(addr) = text.parse::<SocketAddr>() {
        return Ok(addr);
    }
    text.parse::<std::net::IpAddr>()
        .map(|ip| SocketAddr::new(ip, 47820))
        .ok()
        .context("That address is not valid. Write it like 192.168.1.20")
}

/// Saves a typed address. It says "saved", never "found": nothing has been checked yet.
pub fn set_manual_address(engine: &Engine, id: &str, addr: &str) -> Result<String> {
    let addr = parse_address(addr)?;
    engine.set_manual_address(&id.parse::<PeerId>()?, addr)?;
    Ok("Saved. Nearby will try that address.".to_string())
}

/// A real address of this computer on the local network: the first usable IPv4 on the default
/// interface, else on any interface.
fn local_ipv4() -> Option<std::net::Ipv4Addr> {
    let usable = |ip: &std::net::Ipv4Addr| !ip.is_loopback() && !ip.is_unspecified() && !ip.is_link_local();
    if let Ok(interface) = netdev::get_default_interface() {
        if let Some(ip) = interface.ipv4_addrs().into_iter().find(usable) {
            return Some(ip);
        }
    }
    netdev::get_interfaces().iter().flat_map(|i| i.ipv4_addrs()).find(usable)
}

/// This computer's address, as other computers would type it. The engine can only say how to
/// reach itself from this computer (or that it listens everywhere), so a loopback or unspecified
/// address is swapped for a real IPv4. None when there is none.
pub fn listen_addr(engine: &Engine) -> Option<String> {
    listen_text(engine.listen_addr(), local_ipv4())
}

pub fn listen_text(engine_addr: SocketAddr, real: Option<std::net::Ipv4Addr>) -> Option<String> {
    let ip = engine_addr.ip();
    if ip.is_unspecified() || ip.is_loopback() {
        real.map(|ip| SocketAddr::from((ip, engine_addr.port())).to_string())
    } else {
        Some(engine_addr.to_string())
    }
}
