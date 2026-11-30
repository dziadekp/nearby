//! Task 13: the commands reach a real engine. Two real engines on real sockets pair and send
//! through the command functions only.

use std::fs;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use nearby_core::{Cause, Engine, EngineConfig, Event, SecretBackend, SystemClock};
use nearby_windows::commands::{self, Arrivals, JsonSink};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

struct Node {
    engine: Arc<Engine>,
    events: mpsc::Receiver<serde_json::Value>,
    dir: TempDir,
}

fn start(name: &str) -> Node {
    let dir = TempDir::new().unwrap();
    let inbox = dir.path().join("inbox");
    fs::create_dir_all(&inbox).unwrap();
    let (tx, events) = mpsc::channel();
    let tx = std::sync::Mutex::new(tx);
    let sink = JsonSink(move |v| {
        let _ = tx.lock().unwrap().send(v);
    });
    let engine = Engine::start(
        EngineConfig {
            data_dir: dir.path().join("data"),
            device_name: name.into(),
            secrets: SecretBackend::FileForTests(dir.path().join("secrets")),
            listen_port: 0,
            discovery: false,
            receive_folder: Some(inbox),
            clock: Arc::new(SystemClock),
            same_machine_for_tests: false,
        },
        Arc::new(sink),
    )
    .unwrap();
    Node { engine: Arc::new(engine), events, dir }
}

fn wait_for(node: &Node, kind: &str) -> serde_json::Value {
    loop {
        let v = node.events.recv_timeout(WAIT).unwrap_or_else(|_| panic!("no {kind} event"));
        if v["kind"] == kind {
            return v;
        }
    }
}

#[test]
fn commands_reach_the_real_engine() {
    let a = start("Alpha");
    let b = start("Beta");
    assert!(commands::peers(&a.engine).is_empty());

    let code = commands::begin_pairing(&b.engine).unwrap();
    // Called from inside an async runtime, as Tauri does.
    let target = format!("addr:{}", b.engine.listen_addr());
    let b_id = tauri::async_runtime::block_on(commands::complete_pairing(a.engine.clone(), target, code)).unwrap();
    assert_eq!(b_id, b.engine.device_id().to_string());
    wait_for(&a, "pairing_finished");

    let seen = commands::peers(&a.engine);
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].id, b_id);
    assert_eq!(seen[0].name, "Beta");

    let file = a.dir.path().join("hello.txt");
    fs::write(&file, b"dummy contents").unwrap();
    let send_id = commands::send_paths(&a.engine, &b_id, vec![file.display().to_string()]).unwrap();
    let sent = wait_for(&a, "sent");
    assert_eq!(sent["send_id"], send_id);
    assert_eq!(sent["peer"], b_id);
    let got = wait_for(&b, "items_received");
    assert_eq!(got["names"][0], "hello.txt");
    assert_eq!(fs::read(b.dir.path().join("inbox").join("hello.txt")).unwrap(), b"dummy contents");

    // Bad input is refused before it reaches the engine's queue.
    assert!(commands::send_paths(&a.engine, &b_id, vec![]).is_err());
    assert!(commands::send_paths(&a.engine, "not-an-id", vec!["x".into()]).is_err());
    let _ = Event::PeersChanged;
}

fn pair(a: &Node, b: &Node) -> String {
    let code = commands::begin_pairing(&b.engine).unwrap();
    let target = format!("addr:{}", b.engine.listen_addr());
    let id = tauri::async_runtime::block_on(commands::complete_pairing(a.engine.clone(), target, code)).unwrap();
    wait_for(a, "pairing_finished");
    id
}

#[test]
fn send_text_command_reaches_the_other_engine() {
    let a = start("Alpha");
    let b = start("Beta");
    let b_id = pair(&a, &b);
    assert!(commands::send_text(&a.engine, &b_id, String::new()).is_err());
    let send_id = commands::send_text(&a.engine, &b_id, "dummy words".into()).unwrap();
    assert_eq!(wait_for(&a, "sent")["send_id"], send_id);
    wait_for(&b, "text_received");
}

#[test]
fn text_event_for_the_window_holds_no_text() {
    let a = start("Alpha");
    let b = start("Beta");
    let b_id = pair(&a, &b);
    commands::send_text(&a.engine, &b_id, "secret-dummy-words".into()).unwrap();
    let got = wait_for(&b, "text_received");
    assert!(got.get("text").is_none());
    assert!(!serde_json::to_string(&got).unwrap().contains("secret-dummy-words"));
}

#[test]
fn arrival_keeps_paths_behind_an_id() {
    let a = start("Alpha");
    let b = start("Beta");
    let b_id = pair(&a, &b);
    let file = a.dir.path().join("report.txt");
    fs::write(&file, b"dummy").unwrap();
    commands::send_paths(&a.engine, &b_id, vec![file.display().to_string()]).unwrap();
    wait_for(&b, "items_received");
    let received = b.dir.path().join("inbox").join("report.txt");
    assert!(received.exists());

    let arrivals = Arrivals::new();
    let id = arrivals.add("Alpha", "report.txt", vec![received.clone()]);
    let text_id = arrivals.add("Alpha", "Text copied to your clipboard", vec![]);
    let views = arrivals.views();
    assert_eq!(views.len(), 2);
    assert_eq!(views[0].id, text_id);
    assert!(!views[0].can_show && views[1].can_show);
    let json = serde_json::to_string(&views).unwrap();
    assert!(!json.contains("inbox") && !json.contains("report.txt\\") && !json.contains(&b.dir.path().display().to_string()));
    assert_eq!(arrivals.reveal_target(&id), Some(received));
    assert_eq!(arrivals.reveal_target(&text_id), None);
    assert_eq!(arrivals.reveal_target("999"), None);

    for n in 0..12 {
        arrivals.add("Alpha", &format!("n{n}"), vec![]);
    }
    assert_eq!(arrivals.views().len(), 10);
}

#[test]
fn arrival_notice_words() {
    let names = |n: &[&str]| n.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(commands::arrival_notice("Alpha", &names(&["a.pdf"])), ("From Alpha".into(), "a.pdf".into()));
    assert_eq!(commands::arrival_notice("Alpha", &names(&["a.pdf", "b"])).1, "a.pdf and 1 more");
    assert_eq!(commands::arrival_notice("Alpha", &names(&["a.pdf", "b", "c"])).1, "a.pdf and 2 more");
    assert_eq!(commands::arrival_notice("Alpha", &[]).1, "Text copied to your clipboard");
}

#[test]
fn ui_never_builds_html_from_data() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../ui");
    let banned = ["innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval("];
    let mut seen = 0;
    for entry in fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        let Ok(text) = fs::read_to_string(&path) else { continue };
        seen += 1;
        for word in banned {
            assert!(!text.contains(word), "{} contains {word}", path.display());
        }
        if path.file_name().is_some_and(|n| n == "index.html") {
            assert!(!text.contains("onclick="), "index.html has an onclick attribute");
            assert!(!text.contains("style="), "index.html has a style attribute");
            let mut rest = text.as_str();
            while let Some(at) = rest.find("<script") {
                let tag_end = rest[at..].find('>').expect("script tag closes") + at;
                let after = &rest[tag_end + 1..];
                let close = after.find("</script>").expect("script closes");
                assert!(after[..close].trim().is_empty(), "index.html has an inline script");
                rest = &after[close..];
            }
        }
    }
    assert!(seen >= 4, "expected the window files, found {seen}");
}

#[test]
fn settings_change_where_files_land() {
    let a = start("Alpha");
    let b = start("Beta");
    let b_id = pair(&a, &b);
    let elsewhere = b.dir.path().join("elsewhere");
    fs::create_dir_all(&elsewhere).unwrap();
    commands::set_settings(&b.engine, elsewhere.display().to_string(), 30).unwrap();
    let now = commands::settings(&b.engine);
    assert_eq!(now.receive_folder, elsewhere.display().to_string());
    assert_eq!(now.log_retention_days, 30);
    assert!(commands::set_settings(&b.engine, "  ".into(), 30).is_err());
    assert!(commands::set_settings(&b.engine, elsewhere.display().to_string(), 0).is_err());

    let file = a.dir.path().join("moved.txt");
    fs::write(&file, b"dummy").unwrap();
    commands::send_paths(&a.engine, &b_id, vec![file.display().to_string()]).unwrap();
    wait_for(&b, "items_received");
    assert!(elsewhere.join("moved.txt").exists());
    assert!(!b.dir.path().join("inbox").join("moved.txt").exists());
}

#[test]
fn activity_lists_a_send_and_never_the_text() {
    let a = start("Alpha");
    let b = start("Beta");
    let b_id = pair(&a, &b);
    commands::send_text(&a.engine, &b_id, "secret-dummy-words".into()).unwrap();
    wait_for(&a, "sent");
    let file = a.dir.path().join("note.txt");
    fs::write(&file, b"dummy").unwrap();
    commands::send_paths(&a.engine, &b_id, vec![file.display().to_string()]).unwrap();
    wait_for(&a, "sent");

    let rows = commands::activity(&a.engine, 100);
    assert!(rows.iter().any(|r| r.direction == "sent" && r.items == vec!["Text".to_string()] && r.result == "done"));
    assert!(rows.iter().any(|r| r.items == vec!["note.txt".to_string()] && r.computer == "Beta"));
    assert!(!serde_json::to_string(&rows).unwrap().contains("secret-dummy-words"));
    assert_eq!(commands::activity(&a.engine, 1).len(), 1);
}

#[test]
fn every_cause_has_a_sentence() {
    for cause in [
        Cause::Firewall,
        Cause::MacPermissionDenied,
        Cause::Vpn,
        Cause::RouterBlocking,
        Cause::OtherComputerOff,
        Cause::NoNetwork,
        Cause::AllGood,
    ] {
        assert!(!commands::cause_sentence(cause).trim().is_empty(), "{cause:?}");
    }
    // The real engine's finding carries its sentence through the command.
    let a = start("Alpha");
    let finding = commands::diagnose(&a.engine, None).unwrap();
    assert!(!finding.headline.is_empty() && !finding.message.is_empty());
    assert!(commands::diagnose(&a.engine, Some("not-an-id")).is_err());
}

#[test]
fn saved_address_does_not_claim_found() {
    let a = start("Alpha");
    let b = start("Beta");
    let b_id = pair(&a, &b);
    let said = commands::set_manual_address(&a.engine, &b_id, "192.168.1.20:47820").unwrap();
    assert_eq!(said, "Saved. Nearby will try that address.");
    assert!(!said.to_lowercase().contains("found"));
    assert!(commands::set_manual_address(&a.engine, &b_id, "not an address").is_err());
    assert!(commands::set_manual_address(&a.engine, &"0".repeat(64), "192.168.1.20:47820").is_err());
}

#[test]
fn listen_address_is_real_or_hidden() {
    use std::net::{Ipv4Addr, SocketAddr};
    let real = Some(Ipv4Addr::new(192, 168, 1, 5));
    assert_eq!(commands::listen_text(SocketAddr::from(([0, 0, 0, 0], 47820)), real), Some("192.168.1.5:47820".into()));
    assert_eq!(commands::listen_text(SocketAddr::from(([127, 0, 0, 1], 47820)), real), Some("192.168.1.5:47820".into()));
    assert_eq!(commands::listen_text(SocketAddr::from(([0, 0, 0, 0], 47820)), None), None);
    assert_eq!(commands::listen_text(SocketAddr::from(([10, 0, 0, 9], 1)), None), Some("10.0.0.9:1".into()));
}

#[test]
fn a_typed_address_may_leave_out_the_port() {
    assert_eq!(commands::parse_address("192.168.1.20").unwrap(), "192.168.1.20:47820".parse().unwrap());
    assert_eq!(commands::parse_address(" 192.168.1.20:5000 ").unwrap(), "192.168.1.20:5000".parse().unwrap());
    assert!(commands::parse_address("not an address").is_err());
    assert!(commands::parse_address("").is_err());
}

#[test]
fn start_at_login_comes_back_after_an_upgrade_unless_turned_off() {
    // The upgrade removed Windows' entry and the person never said off: put it back.
    assert!(commands::should_restore_autostart(None, Some(false)));
    assert!(commands::should_restore_autostart(Some("on\n"), Some(false)));
    // They turned it off: leave it off.
    assert!(!commands::should_restore_autostart(Some("off"), Some(false)));
    // Already on, or Windows can't say: nothing to do.
    assert!(!commands::should_restore_autostart(None, Some(true)));
    assert!(!commands::should_restore_autostart(None, None));
}

#[test]
fn texts_stay_readable_in_both_directions_and_only_the_latest_are_kept() {
    let texts = commands::Texts::new();
    let got = texts.add(false, "Studio Mac", "a received sentence");
    let sent = texts.add(true, "Studio Mac", "a sent sentence");
    let views = texts.views();
    assert_eq!(views.len(), 2);
    // Newest first, with direction and the words themselves.
    assert!(views[0].sent && views[0].text == "a sent sentence");
    assert!(!views[1].sent && views[1].computer == "Studio Mac");
    // The words can be fetched again for Copy, whatever the clipboard holds now.
    assert_eq!(texts.text_of(&got).as_deref(), Some("a received sentence"));
    texts.remove(&sent);
    assert_eq!(texts.views().len(), 1);
    assert_eq!(texts.text_of(&sent), None);
    for n in 0..30 {
        texts.add(false, "Studio Mac", &format!("text {n}"));
    }
    assert_eq!(texts.views().len(), 20);
    assert_eq!(texts.views()[0].text, "text 29");
}
