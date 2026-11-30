//! "Why can't I see it?" `collect` looks at this computer; `explain` is pure and turns what was
//! found into one plain reason and a fix.

use std::net::{IpAddr, SocketAddr, TcpStream};
use std::process::Command;
use std::time::Duration;

/// The real reason a computer can't be seen, as best as can be told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    Firewall,
    MacPermissionDenied,
    Vpn,
    RouterBlocking,
    OtherComputerOff,
    NoNetwork,
    AllGood,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnosis {
    pub cause: Cause,
    pub message: String,
    pub fix: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Os {
    Mac,
    Windows,
    Other,
}

/// How the last try to connect to the other computer's address ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectFailure {
    NoRouteToHost,
    Refused,
    TimedOut,
    Other,
}

/// What `collect` found. `None` means it could not be read, which is never taken as bad news.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeSnapshot {
    pub os: Os,
    /// This computer has an address on some network (a 169.254 address does not count).
    pub has_network: bool,
    /// The default route goes through a tunnel. A tunnel that merely exists does not count.
    pub default_route_is_tunnel: bool,
    /// Why this computer is not looking for others, if it was meant to and could not start.
    pub discovery_problem: Option<String>,
    /// Whether this computer sees its own announcement. `None` when it is not announcing.
    pub sees_own_announcement: Option<bool>,
    /// A computer was asked about. When false, only this computer's own network is judged.
    pub peer_asked: bool,
    /// The asked-about computer answered with its pinned key just now.
    pub peer_reachable: bool,
    /// This computer has been seen at an address on the network it is on now.
    pub peer_seen_on_this_network: bool,
    /// How the try at the remembered address ended, and whether that address is local.
    pub connect_failure: Option<ConnectFailure>,
    pub connect_target_is_local: bool,
    /// Windows only: whether the firewall is on, and whether any inbound rule mentions "nearby".
    pub firewall_on: Option<bool>,
    pub firewall_rule_present: Option<bool>,
}

fn diagnosis(cause: Cause, message: &str, fix: Option<&str>) -> Diagnosis {
    Diagnosis { cause, message: message.to_string(), fix: fix.map(str::to_string) }
}

/// Turns a snapshot into the one reason that fits best. Says "probably" when it cannot be sure.
pub fn explain(s: &ProbeSnapshot) -> Diagnosis {
    let mut found = explain_cause(s);
    if let Some(problem) = &s.discovery_problem {
        if !matches!(found.cause, Cause::AllGood | Cause::NoNetwork) {
            found.message.push_str(&format!(" (Looking for computers failed to start: {problem}.)"));
        }
    }
    found
}

fn explain_cause(s: &ProbeSnapshot) -> Diagnosis {
    if !s.has_network {
        return diagnosis(
            Cause::NoNetwork,
            "This computer is not connected to a network.",
            Some("Connect to Wi-Fi or plug in a network cable, then look again."),
        );
    }
    if !s.peer_asked {
        if s.default_route_is_tunnel {
            return diagnosis(
                Cause::Vpn,
                "A VPN is probably sending your network traffic away from your local network, so other computers can't be reached.",
                Some("Turn the VPN off, or allow local network access in the VPN's settings, then look again."),
            );
        }
        return diagnosis(
            Cause::AllGood,
            "No problem found on this computer's network. Pick a computer to check the other side.",
            None,
        );
    }
    if s.peer_reachable {
        return diagnosis(Cause::AllGood, "Everything looks fine. The other computer answers.", None);
    }
    if s.default_route_is_tunnel {
        return diagnosis(
            Cause::Vpn,
            "A VPN is probably sending your network traffic away from your local network, so the other computer can't be reached.",
            Some("Turn the VPN off, or allow local network access in the VPN's settings, then look again."),
        );
    }
    if s.os == Os::Mac
        && s.connect_failure == Some(ConnectFailure::NoRouteToHost)
        && s.connect_target_is_local
    {
        return diagnosis(
            Cause::MacPermissionDenied,
            "This Mac is probably not allowed to talk to other computers on your network.",
            Some("Open System Settings, Privacy & Security, Local Network, and turn Nearby on."),
        );
    }
    // A missing rule alone proves nothing: Windows lets connections in without one. The firewall
    // is blamed only when a connection also failed.
    let connect_failed = matches!(
        s.connect_failure,
        Some(ConnectFailure::TimedOut | ConnectFailure::Refused)
    );
    if s.os == Os::Windows
        && s.firewall_on == Some(true)
        && s.firewall_rule_present == Some(false)
        && connect_failed
    {
        return diagnosis(
            Cause::Firewall,
            "The Windows firewall is probably blocking Nearby.",
            Some("Allow Nearby through Windows Firewall, on private and public networks, then look again."),
        );
    }
    if s.peer_seen_on_this_network {
        return diagnosis(
            Cause::OtherComputerOff,
            "The other computer is probably turned off, asleep, or has Nearby closed. It has been seen on this network before.",
            Some("Wake it up and open Nearby on it, then look again."),
        );
    }
    diagnosis(
        Cause::RouterBlocking,
        "This network probably does not let computers see each other. This is common on office and guest Wi-Fi. The other computer has not been seen on this network before.",
        Some("Join the same Wi-Fi as the other computer, turn off 'client isolation' in the router, or type its address."),
    )
}

/// What the engine already knows, handed to `collect`.
pub struct Known {
    pub peer_asked: bool,
    pub discovery_problem: Option<String>,
    pub sees_own_announcement: Option<bool>,
    pub peer_reachable: bool,
    pub peer_seen_on_this_network: bool,
    pub peer_addr: Option<SocketAddr>,
}

/// Looks at this computer. Tries one short connection to the remembered address.
pub fn collect(known: Known) -> ProbeSnapshot {
    let os = if cfg!(target_os = "macos") {
        Os::Mac
    } else if cfg!(windows) {
        Os::Windows
    } else {
        Os::Other
    };
    let interface = netdev::get_default_interface().ok();
    let has_network = interface
        .as_ref()
        .is_some_and(|i| i.ipv4.iter().any(|n| !n.addr().is_link_local() && !n.addr().is_loopback()))
        || netdev::get_interfaces().iter().any(|i| {
            i.is_up() && !i.is_loopback() && i.ipv4.iter().any(|n| !n.addr().is_link_local())
        });
    let default_route_is_tunnel = interface
        .as_ref()
        .is_some_and(|i| i.if_type == netdev::prelude::InterfaceType::Tunnel || i.is_tun());

    let mut connect_failure = None;
    let mut connect_target_is_local = false;
    if known.peer_asked && !known.peer_reachable {
        if let Some(addr) = known.peer_addr {
            connect_target_is_local = is_local(addr.ip());
            // Windows tries a refused connection again for about two seconds before saying so, so
            // a limit of two seconds or less reports a closed port as a silent one.
            if let Err(error) = TcpStream::connect_timeout(&addr, Duration::from_secs(4)) {
                connect_failure = Some(classify(&error));
            }
        }
    }
    let (firewall_on, firewall_rule_present) = if os == Os::Windows {
        windows_firewall()
    } else {
        (None, None)
    };
    ProbeSnapshot {
        os,
        has_network,
        default_route_is_tunnel,
        discovery_problem: known.discovery_problem,
        sees_own_announcement: known.sees_own_announcement,
        peer_asked: known.peer_asked,
        peer_reachable: known.peer_reachable,
        peer_seen_on_this_network: known.peer_seen_on_this_network,
        connect_failure,
        connect_target_is_local,
        firewall_on,
        firewall_rule_present,
    }
}

fn is_local(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_private() || v4.is_link_local(),
        IpAddr::V6(v6) => (v6.segments()[0] & 0xffc0) == 0xfe80 || (v6.segments()[0] & 0xfe00) == 0xfc00,
    }
}

fn classify(error: &std::io::Error) -> ConnectFailure {
    use std::io::ErrorKind;
    if error.kind() == ErrorKind::ConnectionRefused {
        return ConnectFailure::Refused;
    }
    if error.kind() == ErrorKind::TimedOut || error.kind() == ErrorKind::WouldBlock {
        return ConnectFailure::TimedOut;
    }
    // "No route to host" is EHOSTUNREACH: 65 on macOS, 113 on Linux.
    if matches!(error.raw_os_error(), Some(65 | 113)) {
        return ConnectFailure::NoRouteToHost;
    }
    ConnectFailure::Other
}

/// Whether the Windows firewall is on, and whether any inbound rule mentions "nearby" in any
/// letter case. `None` when `netsh` could not be read.
fn windows_firewall() -> (Option<bool>, Option<bool>) {
    let run = |args: &[&str]| run_netsh(args);
    let on = run(&["advfirewall", "show", "allprofiles", "state"])
        .map(|text| text.lines().any(|l| l.trim_start().starts_with("state") && l.trim_end().ends_with("on")));
    let rule = run(&["advfirewall", "firewall", "show", "rule", "name=all", "dir=in"])
        .map(|text| text.contains("nearby"));
    (on, rule)
}

/// Runs netsh from its full System32 path and gives up after 5 seconds. `None` when it fails or
/// times out, which is read as "unknown", never as bad news.
fn run_netsh(args: &[&str]) -> Option<String> {
    use std::io::Read;
    use std::process::Stdio;
    use std::time::Instant;
    let root = std::env::var("SystemRoot").unwrap_or_else(|_| "C:\\Windows".to_string());
    let path = std::path::Path::new(&root).join("System32").join("netsh.exe");
    let mut command = Command::new(path);
    command.args(args).stdout(Stdio::piped()).stderr(Stdio::null());
    #[cfg(windows)]
    {
        // CREATE_NO_WINDOW: no console window flashes while the check runs.
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x0800_0000);
    }
    let mut child = command.spawn().ok()?;
    let mut stdout = child.stdout.take()?;
    let reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if start.elapsed() < Duration::from_secs(5) => {
                std::thread::sleep(Duration::from_millis(50))
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = reader.join();
                return None;
            }
        }
    }
    let bytes = reader.join().ok()?;
    Some(String::from_utf8_lossy(&bytes).to_lowercase())
}
