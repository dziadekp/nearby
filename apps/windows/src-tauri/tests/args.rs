//! Task 14A: Send To paths become one send. Two real engines pair and the arguments go through
//! the same code `send_pending` runs.

use std::fs;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use nearby_core::{Engine, EngineConfig, SecretBackend, SystemClock};
use nearby_windows::commands::{self, JsonSink, PendingSend};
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

fn pair(a: &Node, b: &Node) -> String {
    let code = commands::begin_pairing(&b.engine).unwrap();
    let target = format!("addr:{}", b.engine.listen_addr());
    let id = tauri::async_runtime::block_on(commands::complete_pairing(a.engine.clone(), target, code)).unwrap();
    wait_for(a, "pairing_finished");
    id
}

fn args(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

#[test]
fn send_to_paths_become_one_send() {
    let a = start("Alpha");
    let b = start("Beta");
    let b_id = pair(&a, &b);
    let one = a.dir.path().join("one.txt");
    let two = a.dir.path().join("two.txt");
    fs::write(&one, b"dummy one").unwrap();
    fs::write(&two, b"dummy two").unwrap();

    let launch = args(&["nearby-windows.exe", one.to_str().unwrap(), two.to_str().unwrap(), one.to_str().unwrap()]);
    let paths = commands::paths_from_args(&launch, Path::new("C:\\nowhere"));
    assert_eq!(paths.len(), 2, "the repeated path is listed once");

    let pending = PendingSend::new();
    pending.set(paths);
    let view = pending.view().unwrap();
    assert_eq!(view.count, 2);
    assert_eq!(view.names, vec!["one.txt".to_string(), "two.txt".to_string()]);
    assert!(commands::pending_event(&view).to_string().contains("pending_send"));

    let send_id = commands::send_pending(&a.engine, &pending, &b_id).unwrap();
    assert!(pending.view().is_none(), "the pending paths are used up");
    assert_eq!(wait_for(&a, "sent")["send_id"], send_id);
    let got = wait_for(&b, "items_received");
    let mut names: Vec<String> = got["names"].as_array().unwrap().iter().map(|n| n.as_str().unwrap().to_string()).collect();
    names.sort();
    assert_eq!(names, vec!["one.txt", "two.txt"]);
    assert_eq!(fs::read(b.dir.path().join("inbox").join("two.txt")).unwrap(), b"dummy two");
    // Nothing else arrived: one send, one arrival, and nothing left to send.
    assert!(commands::send_pending(&a.engine, &pending, &b_id).is_err());
    assert!(a.events.recv_timeout(Duration::from_millis(500)).map_or(true, |v| v["kind"] != "sent"));
}

#[test]
fn odd_arguments_are_ignored() {
    let dir = TempDir::new().unwrap();
    let real = dir.path().join("real.txt");
    fs::write(&real, b"x").unwrap();
    let odd = args(&["nearby-windows.exe", "--flag", "-x", "/q", "/nope/at/all", "missing.txt", ""]);
    assert!(commands::paths_from_args(&odd, dir.path()).is_empty());
    assert!(commands::paths_from_args(&[], dir.path()).is_empty());
    // The program name is never a path, even when it exists.
    assert!(commands::paths_from_args(&args(&[real.to_str().unwrap()]), dir.path()).is_empty());

    let a = start("Alpha");
    let pending = PendingSend::new();
    pending.set(commands::paths_from_args(&odd, dir.path()));
    assert!(pending.view().is_none());
    assert!(commands::send_pending(&a.engine, &pending, "00").is_err());
    assert!(a.engine.waiting().is_empty(), "no send started");
}

#[test]
fn relative_paths_use_the_callers_folder() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("note.txt"), b"x").unwrap();
    let found = commands::paths_from_args(&args(&["nearby-windows.exe", "note.txt"]), dir.path());
    assert_eq!(found, vec![dir.path().join("note.txt")]);
    let other = TempDir::new().unwrap();
    assert!(commands::paths_from_args(&args(&["nearby-windows.exe", "note.txt"]), other.path()).is_empty());
}

/// Task 14C: the installer script adds and removes both extras, and never deletes a person's data.
#[test]
fn installer_hooks_add_and_remove_both() {
    let text = fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("nsis/hooks.nsh")).unwrap();
    let (install, uninstall) = {
        let i = text.find("NSIS_HOOK_POSTINSTALL").expect("post-install hook");
        let u = text.find("NSIS_HOOK_POSTUNINSTALL").expect("post-uninstall hook");
        assert!(i < u);
        (&text[i..u], &text[u..])
    };
    assert!(install.contains("firewall add rule name=\"Nearby\""), "install adds the firewall rule");
    assert!(install.contains("profile=any"));
    assert!(install.contains("program=\""), "rule is for the program, not a port");
    assert!(!install.contains("localport"));
    assert!(install.contains("CreateShortCut \"$SENDTO\\Nearby.lnk\""), "install makes the Send To shortcut");
    assert!(uninstall.contains("firewall delete rule name=\"Nearby\""), "uninstall deletes the rule");
    assert!(uninstall.contains("Delete \"$SENDTO\\Nearby.lnk\""), "uninstall deletes the shortcut");
    for part in [install, uninstall] {
        assert!(part.contains("SetShellVarContext current") && part.contains("SetShellVarContext all"));
    }
    for banned in ["$APPDATA", "$DOCUMENTS", "RMDir /r"] {
        assert!(!text.contains(banned), "hooks must not contain {banned}");
    }
}

#[test]
fn login_launch_is_explicitly_background_only() {
    use nearby_windows::commands::is_background_launch;
    assert!(is_background_launch(&["nearby.exe".into(), "--background".into()]));
    assert!(!is_background_launch(&["nearby.exe".into()]));
    assert!(!is_background_launch(&["nearby.exe".into(), "document.txt".into()]));
}
