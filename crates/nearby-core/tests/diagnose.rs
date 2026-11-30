//! "Why can't I see it?" Snapshots follow what a real Windows computer showed.

use nearby_core::diagnose::{self, collect, ConnectFailure, Known, Os};
use nearby_core::{explain, Cause, ProbeSnapshot};

fn base() -> ProbeSnapshot {
    ProbeSnapshot {
        os: Os::Windows,
        has_network: true,
        default_route_is_tunnel: false,
        discovery_problem: None,
        sees_own_announcement: Some(true),
        peer_asked: true,
        peer_reachable: false,
        peer_seen_on_this_network: false,
        connect_failure: Some(ConnectFailure::TimedOut),
        connect_target_is_local: true,
        firewall_on: Some(true),
        firewall_rule_present: Some(true),
    }
}

fn table() -> Vec<(ProbeSnapshot, Cause)> {
    vec![
        (ProbeSnapshot { firewall_rule_present: Some(false), ..base() }, Cause::Firewall),
        (
            ProbeSnapshot {
                os: Os::Mac,
                connect_failure: Some(ConnectFailure::NoRouteToHost),
                firewall_on: None,
                firewall_rule_present: None,
                ..base()
            },
            Cause::MacPermissionDenied,
        ),
        (ProbeSnapshot { default_route_is_tunnel: true, ..base() }, Cause::Vpn),
        (base(), Cause::RouterBlocking),
        (ProbeSnapshot { peer_seen_on_this_network: true, ..base() }, Cause::OtherComputerOff),
        (ProbeSnapshot { has_network: false, ..base() }, Cause::NoNetwork),
        (ProbeSnapshot { peer_reachable: true, ..base() }, Cause::AllGood),
    ]
}

#[test]
fn each_cause_gets_its_own_message() {
    let mut messages = Vec::new();
    for (snapshot, cause) in table() {
        let d = explain(&snapshot);
        assert_eq!(d.cause, cause);
        assert!(!d.message.is_empty());
        messages.push(d.message);
    }
    messages.sort();
    messages.dedup();
    assert_eq!(messages.len(), 7);
}

#[test]
fn seen_on_this_network_before_means_probably_off() {
    let d = explain(&ProbeSnapshot { peer_seen_on_this_network: true, ..base() });
    assert_eq!(d.cause, Cause::OtherComputerOff);
}

#[test]
fn never_seen_on_this_network_means_probably_router() {
    assert_eq!(explain(&base()).cause, Cause::RouterBlocking);
}

#[test]
fn wording_says_probably_when_it_cannot_be_sure() {
    for (snapshot, cause) in table() {
        let d = explain(&snapshot);
        if !matches!(cause, Cause::AllGood | Cause::NoNetwork) {
            assert!(d.message.contains("probably"), "{cause:?}: {}", d.message);
        }
    }
}

#[test]
fn real_machine_shapes_do_not_blame_the_firewall_or_a_vpn() {
    // Firewall on, no rule, but nothing failed: not blocked.
    let quiet = ProbeSnapshot {
        firewall_rule_present: Some(false),
        connect_failure: None,
        peer_seen_on_this_network: true,
        ..base()
    };
    assert_eq!(explain(&quiet).cause, Cause::OtherComputerOff);
    // A stopped tunnel adapter exists but holds no default route: not a VPN.
    assert_eq!(explain(&base()).cause, Cause::RouterBlocking);
    // A rule that cannot be read is never taken as missing.
    let unread = ProbeSnapshot { firewall_rule_present: None, ..base() };
    assert_ne!(explain(&unread).cause, Cause::Firewall);
}

#[test]
fn no_computer_asked_gives_a_network_only_answer() {
    let d = explain(&ProbeSnapshot { peer_asked: false, connect_failure: None, ..base() });
    assert_eq!(d.cause, Cause::AllGood);
    assert!(d.message.contains("Pick a computer"), "{}", d.message);
    assert!(!d.message.contains("answers"));
    let vpn = explain(&ProbeSnapshot { peer_asked: false, default_route_is_tunnel: true, ..base() });
    assert_eq!(vpn.cause, Cause::Vpn);
    let off = explain(&ProbeSnapshot { peer_asked: false, has_network: false, ..base() });
    assert_eq!(off.cause, Cause::NoNetwork);
}

#[test]
fn real_probe_runs_on_this_computer() {
    // A local port nothing listens on: the connection must fail and be recorded.
    let closed = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let snapshot = collect(Known {
        peer_asked: true,
        discovery_problem: None,
        sees_own_announcement: None,
        peer_reachable: false,
        peer_seen_on_this_network: false,
        peer_addr: Some(closed),
    });
    let expected = if cfg!(target_os = "macos") {
        Os::Mac
    } else if cfg!(windows) {
        Os::Windows
    } else {
        Os::Other
    };
    assert_eq!(snapshot.os, expected);
    assert_eq!(snapshot.connect_failure, Some(ConnectFailure::Refused));
    // No computer asked: no connection is tried.
    let none = collect(Known {
        peer_asked: false,
        discovery_problem: None,
        sees_own_announcement: None,
        peer_reachable: false,
        peer_seen_on_this_network: false,
        peer_addr: Some(closed),
    });
    assert_eq!(none.connect_failure, None);
    let _ = diagnose::explain(&snapshot);
}
