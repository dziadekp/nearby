#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::sync::{Arc, Mutex, OnceLock, Weak};

use nearby_core::{Engine, EngineConfig, Event, EventSink, SecretBackend, SystemClock};
use nearby_windows::commands::{
    self, ActivityRow, ArrivalView, Arrivals, CandidateView, FindingView, SettingsView, PeerView, PendingSend, PendingView, WaitingView, EVENT_NAME,
};
use tauri::menu::{Menu, MenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Emitter, Manager, State, WindowEvent};
use tauri_plugin_autostart::ManagerExt;
use tauri_plugin_clipboard_manager::ClipboardExt;
use tauri_plugin_notification::NotificationExt;
use tauri_plugin_opener::OpenerExt;

struct App {
    /// Taken out on quit so the engine can be stopped.
    engine: Mutex<Option<Arc<Engine>>>,
    start_error: Option<String>,
    startup_notice: Option<String>,
    arrivals: Arc<Arrivals>,
    texts: Arc<commands::Texts>,
    pending: Arc<PendingSend>,
}

type Reply<T> = Result<T, String>;

fn text<T>(r: anyhow::Result<T>) -> Reply<T> {
    r.map_err(|e| format!("{e:#}"))
}

fn engine(app: &App) -> Reply<Arc<Engine>> {
    if let Some(engine) = app.engine.lock().unwrap_or_else(|e| e.into_inner()).clone() {
        return Ok(engine);
    }
    Err(format!("Nearby couldn't start: {}", app.start_error.as_deref().unwrap_or("it is closing")))
}

/// Runs a call that blocks off the thread the window uses.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> anyhow::Result<T> + Send + 'static) -> Reply<T> {
    text(tauri::async_runtime::spawn_blocking(f).await.map_err(|e| e.to_string())?)
}

#[tauri::command]
fn start_error(app: State<App>) -> Option<String> {
    app.start_error.as_ref().map(|e| format!("Nearby couldn't start: {e}"))
}
#[tauri::command]
fn app_version(handle: AppHandle) -> String { handle.package_info().version.to_string() }
#[tauri::command]
fn startup_notice(app: State<App>) -> Option<String> { app.startup_notice.clone() }
#[tauri::command]
fn this_computer() -> String {
    commands::this_computer()
}
#[tauri::command]
fn peers(app: State<App>) -> Reply<Vec<PeerView>> {
    Ok(commands::peers(&*engine(&app)?))
}
#[tauri::command]
async fn refresh_now(app: State<'_, App>) -> Reply<()> {
    let engine = engine(&app)?;
    blocking(move || Ok(commands::refresh_now(&engine))).await
}
#[tauri::command]
async fn begin_pairing(app: State<'_, App>) -> Reply<String> {
    let engine = engine(&app)?;
    blocking(move || commands::begin_pairing(&engine)).await
}
#[tauri::command]
fn cancel_pairing(app: State<App>) -> Reply<()> {
    Ok(commands::cancel_pairing(&*engine(&app)?))
}
#[tauri::command]
fn pairing_candidates(app: State<App>) -> Reply<Vec<CandidateView>> {
    Ok(commands::pairing_candidates(&*engine(&app)?))
}
#[tauri::command]
async fn complete_pairing(app: State<'_, App>, target: String, code: String) -> Reply<String> {
    text(commands::complete_pairing(engine(&app)?, target, code).await)
}
#[tauri::command]
async fn forget(app: State<'_, App>, id: String) -> Reply<()> {
    let engine = engine(&app)?;
    blocking(move || commands::forget(&engine, &id)).await
}
#[tauri::command]
async fn send_paths(app: State<'_, App>, to: String, paths: Vec<String>) -> Reply<String> {
    let engine = engine(&app)?;
    blocking(move || commands::send_paths(&engine, &to, paths)).await
}
#[tauri::command]
async fn send_text(app: State<'_, App>, to: String, text: String) -> Reply<String> {
    let engine = engine(&app)?;
    let texts = app.texts.clone();
    blocking(move || {
        let id = commands::send_text(&engine, &to, text.clone())?;
        texts.add(true, &commands::peer_name(&engine, &to), &text);
        Ok(id)
    }).await
}
#[tauri::command]
async fn send_clipboard(handle: AppHandle, app: State<'_, App>, to: String) -> Reply<String> {
    let engine = engine(&app)?;
    let copied = handle.clipboard().read_text().unwrap_or_default();
    if copied.trim().is_empty() {
        return Err("Nothing to send. Copy some text first.".into());
    }
    let texts = app.texts.clone();
    blocking(move || {
        let id = commands::send_text(&engine, &to, copied.clone())?;
        texts.add(true, &commands::peer_name(&engine, &to), &copied);
        Ok(id)
    }).await
}
/// The latest texts in both directions, for the window to show.
#[tauri::command]
fn texts(app: State<App>) -> Vec<commands::TextView> {
    app.texts.views()
}
#[tauri::command]
fn copy_text(handle: AppHandle, app: State<App>, text_id: String) -> Reply<()> {
    let text = app.texts.text_of(&text_id).ok_or("That text is no longer in the list.")?;
    handle.clipboard().write_text(text).map_err(|_| "Nearby couldn't copy that text.".to_string())
}
#[tauri::command]
fn remove_text(app: State<App>, text_id: String) {
    app.texts.remove(&text_id);
}
#[tauri::command]
fn waiting(app: State<App>) -> Reply<Vec<WaitingView>> {
    Ok(commands::waiting(&*engine(&app)?))
}
#[tauri::command]
async fn cancel(app: State<'_, App>, send_id: String) -> Reply<()> {
    let engine = engine(&app)?;
    blocking(move || commands::cancel(&engine, &send_id)).await
}
#[tauri::command]
async fn resend_latest(app: State<'_, App>, send_id: String) -> Reply<String> {
    let engine = engine(&app)?;
    blocking(move || commands::resend_latest(&engine, &send_id)).await
}
#[tauri::command]
fn arrivals(app: State<App>) -> Vec<ArrivalView> {
    app.arrivals.views()
}
#[tauri::command]
fn show_in_folder(handle: AppHandle, app: State<App>, arrival_id: String) -> Reply<()> {
    let path = app.arrivals.reveal_target(&arrival_id).ok_or("That item is no longer in the list.")?;
    handle.opener().reveal_item_in_dir(path).map_err(|_| "Nearby couldn't show that file.".to_string())
}

#[tauri::command]
fn pending_send(app: State<App>) -> Option<PendingView> {
    app.pending.view()
}
#[tauri::command]
async fn send_pending(app: State<'_, App>, to: String) -> Reply<String> {
    let engine = engine(&app)?;
    let handle = app.pending.clone();
    blocking(move || commands::send_pending(&engine, &handle, &to)).await
}
#[tauri::command]
fn clear_pending(app: State<App>) {
    app.pending.clear();
}

#[tauri::command]
fn activity(app: State<App>, limit: usize) -> Reply<Vec<ActivityRow>> {
    Ok(commands::activity(&*engine(&app)?, limit.min(100)))
}
#[tauri::command]
fn settings(app: State<App>) -> Reply<SettingsView> {
    Ok(commands::settings(&*engine(&app)?))
}
#[tauri::command]
async fn set_settings(app: State<'_, App>, receive_folder: String, log_retention_days: u32) -> Reply<()> {
    let engine = engine(&app)?;
    blocking(move || commands::set_settings(&engine, receive_folder, log_retention_days)).await
}
#[tauri::command]
async fn diagnose(app: State<'_, App>, id: Option<String>) -> Reply<FindingView> {
    let engine = engine(&app)?;
    blocking(move || commands::diagnose(&engine, id.as_deref())).await
}
#[tauri::command]
async fn disk_encryption(app: State<'_, App>) -> Reply<String> {
    let engine = engine(&app)?;
    blocking(move || Ok(commands::disk_encryption(&engine).to_string())).await
}
#[tauri::command]
async fn set_manual_address(app: State<'_, App>, id: String, addr: String) -> Reply<String> {
    let engine = engine(&app)?;
    blocking(move || commands::set_manual_address(&engine, &id, &addr)).await
}
#[tauri::command]
async fn listen_addr(app: State<'_, App>) -> Reply<Option<String>> {
    let engine = engine(&app)?;
    blocking(move || Ok(commands::listen_addr(&engine))).await
}
#[tauri::command]
fn autostart_get(handle: AppHandle) -> Reply<bool> {
    handle.autolaunch().is_enabled().map_err(|_| "Nearby couldn't check the start-at-login setting.".to_string())
}
#[tauri::command]
fn autostart_set(handle: AppHandle, on: bool) -> Reply<()> {
    let launch = handle.autolaunch();
    let done = if on { launch.enable() } else { launch.disable() };
    done.map_err(|_| "Nearby couldn't change the start-at-login setting.".to_string())?;
    // Remembered apart from Windows' own entry, which an upgrade's uninstall step removes.
    if let Ok(dir) = handle.path().app_local_data_dir() {
        let _ = std::fs::create_dir_all(&dir);
        let _ = std::fs::write(dir.join(commands::AUTOSTART_CHOICE_FILE), if on { "on" } else { "off" });
    }
    Ok(())
}

/// Handles what arrived in Rust, then tells the window. The window never gets a path or text.
struct AppSink {
    handle: AppHandle,
    arrivals: Arc<Arrivals>,
    texts: Arc<commands::Texts>,
    /// Weak, so quitting can still take the only strong hold on the engine.
    engine: Arc<OnceLock<Weak<Engine>>>,
}

impl AppSink {
    fn computer(&self, from: &nearby_core::PeerId) -> String {
        self.engine
            .get()
            .and_then(Weak::upgrade)
            .and_then(|e| e.peers().into_iter().find(|p| p.id == *from))
            .map_or_else(|| "another computer".to_string(), |p| p.name)
    }

    fn notify(&self, title: &str, body: &str) {
        // A notification that fails never stops the arrival being listed.
        let _ = self.handle.notification().builder().title(title).body(body).show();
    }
}

impl EventSink for AppSink {
    fn on_event(&self, event: Event) {
        match &event {
            Event::ItemsReceived { from, paths } => {
                let computer = self.computer(from);
                let names: Vec<String> =
                    paths.iter().filter_map(|p| p.file_name()).map(|n| n.to_string_lossy().into_owned()).collect();
                let (title, body) = commands::arrival_notice(&computer, &names);
                self.arrivals.add(&computer, &body, paths.clone());
                self.notify(&title, &body);
            }
            Event::TextReceived { from, text } => {
                let computer = self.computer(from);
                let (title, mut body) = commands::arrival_notice(&computer, &[]);
                // Listed in the window as well, so it can be read after the clipboard moves on.
                self.texts.add(false, &computer, text);
                if self.handle.clipboard().write_text(text.clone()).is_err() {
                    // Nothing else keeps the text, so say so plainly rather than claim a copy.
                    body = "Text arrived but couldn't be copied. Open Nearby to read it.".to_string();
                }
                self.arrivals.add(&computer, &body, Vec::new());
                self.notify(&title, &body);
            }
            _ => {}
        }
        let _ = self.handle.emit(EVENT_NAME, commands::event_json(&event));
    }
}

fn toggle_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        // A minimized window still counts as visible: bring it back instead of hiding it.
        let minimized = window.is_minimized().unwrap_or(false);
        if window.is_visible().unwrap_or(false) && !minimized {
            let _ = window.hide();
        } else {
            if !minimized { let _ = window.set_size(tauri::LogicalSize::new(440.0, 720.0)); }
            let _ = window.unminimize();
            let _ = window.show();
            let _ = window.set_focus();
        }
    }
}

fn open_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.unminimize();
        let _ = window.show();
        let _ = window.set_focus();
    }
}

/// Stops the engine on a blocking thread, then exits. If another hold on the engine remains, the
/// computer closes its sockets when the program ends, and the engine survives being killed.
fn quit(app: &AppHandle) {
    let app = app.clone();
    std::thread::spawn(move || {
        let taken = app.state::<App>().engine.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(engine) = taken {
            if let Ok(engine) = Arc::try_unwrap(engine) {
                engine.stop();
            }
        }
        app.exit(0);
    });
}

/// Both a first launch and a second one (handed over by the single-instance plugin) come here.
/// Real paths are held in Rust, the window is brought forward, and it is told only the names.
fn handle_launch(app: &AppHandle, args: &[String], cwd: &std::path::Path) {
    if commands::is_background_launch(args) { return; }
    let paths = commands::paths_from_args(args, cwd);
    if paths.is_empty() {
        // A plain second launch (the icon double-clicked again) brings the window forward.
        open_window(app);
        return;
    }
    let Some(state) = app.try_state::<App>() else { return };
    state.pending.set(paths);
    if let Some(view) = state.pending.view() {
        open_window(app);
        let _ = app.emit(EVENT_NAME, commands::pending_event(&view));
    }
}

#[tauri::command]
fn open_main_window(window: tauri::WebviewWindow) -> Result<(), String> {
    window.set_size(tauri::LogicalSize::new(960.0, 760.0)).map_err(|e| e.to_string())?;
    let _ = window.unminimize();
    window.show().map_err(|e| e.to_string())?;
    window.set_focus().map_err(|e| e.to_string())
}

fn main() {
    tauri::Builder::default()
        // Registered first, as its docs require.
        .plugin(tauri_plugin_single_instance::init(|app, args, cwd| {
            handle_launch(app, &args, std::path::Path::new(&cwd));
        }))
        .plugin(tauri_plugin_autostart::init(tauri_plugin_autostart::MacosLauncher::LaunchAgent, Some(vec!["--background"])))
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let _ = window.hide();
            }
        })
        .setup(|app| {
            let arrivals = Arc::new(Arrivals::new());
            let slot: Arc<OnceLock<Weak<Engine>>> = Arc::new(OnceLock::new());
            let texts = Arc::new(commands::Texts::new());
            let sink = AppSink { handle: app.handle().clone(), arrivals: arrivals.clone(), texts: texts.clone(), engine: slot.clone() };
            let started = app.path().app_local_data_dir().map_err(anyhow::Error::from).and_then(|data_dir| {
                Engine::start(
                    EngineConfig {
                        secrets: SecretBackend::Os { service: "com.nalepalabs.nearby".to_string() },
                        data_dir,
                        device_name: commands::this_computer(),
                        listen_port: 47820,
                        discovery: true,
                        receive_folder: None,
                        clock: Arc::new(SystemClock),
                        same_machine_for_tests: false,
                    },
                    Arc::new(sink),
                )
            });
            let (engine, start_error) = match started {
                Ok(engine) => {
                    let engine = Arc::new(engine);
                    let _ = slot.set(Arc::downgrade(&engine));
                    (Some(engine), None)
                }
                Err(error) => (None, Some(format!("{error:#}"))),
            };
            // Preserve the existing preference while updating old login entries to --background.
            // Something else holding Nearby's port means the other computer's saved address is wrong.
            let port_notice = engine.as_ref().map(|e| e.listen_addr().port()).filter(|port| *port != 47820).map(|port| {
                format!("Another program is using Nearby's usual port, so this computer is listening on port {port} instead. If the other computer can't find this one, close the other program and restart Nearby.")
            });
            let failed_to_start = start_error.is_some();
            // An upgrade that uninstalls the old version first deletes Windows' start-at-login
            // entry. Unless the person turned it off, put it back.
            let choice = app.path().app_local_data_dir().ok()
                .and_then(|dir| std::fs::read_to_string(dir.join(commands::AUTOSTART_CHOICE_FILE)).ok());
            if commands::should_restore_autostart(choice.as_deref(), app.autolaunch().is_enabled().ok()) {
                let _ = app.autolaunch().enable();
            }
            let startup_notice = match app.autolaunch().is_enabled() {
                Ok(true) => app.autolaunch().enable().err().map(|_| "Nearby couldn't update quiet startup. Turn automatic startup off and on again in Settings.".to_string()),
                Ok(false) => None,
                Err(_) => Some("Nearby couldn't verify automatic startup. Check Settings.".to_string()),
            };
            let startup_notice = startup_notice.or(port_notice);
            app.manage(App { startup_notice, engine: Mutex::new(engine), start_error, arrivals, texts, pending: Arc::new(PendingSend::new()) });
            // A first launch from Send To carries its paths in the program's own arguments.
            let args: Vec<String> = std::env::args().collect();
            if let Ok(cwd) = std::env::current_dir() {
                handle_launch(app.handle(), &args, &cwd);
            }
            // A quiet start at login must not hide the fact that Nearby isn't working.
            if failed_to_start { open_window(app.handle()); }

            let open = MenuItem::with_id(app, "open", "Open Nearby", true, None::<&str>)?;
            let quit_item = MenuItem::with_id(app, "quit", "Quit", true, None::<&str>)?;
            let menu = Menu::with_items(app, &[&open, &quit_item])?;
            let mut tray = TrayIconBuilder::new()
                .tooltip(format!("Nearby {}", app.package_info().version))
                .menu(&menu)
                .show_menu_on_left_click(false)
                .on_menu_event(|app, event| match event.id.as_ref() {
                    "open" => open_window(app),
                    "quit" => quit(app),
                    _ => {}
                })
                .on_tray_icon_event(|tray, event| {
                    if let TrayIconEvent::Click { button: MouseButton::Left, button_state: MouseButtonState::Up, .. } = event {
                        toggle_window(tray.app_handle());
                    }
                });
            if let Some(icon) = app.default_window_icon() {
                tray = tray.icon(icon.clone());
            }
            tray.build(app)?;
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            open_main_window, app_version, startup_notice, start_error, this_computer, peers, refresh_now, begin_pairing, cancel_pairing,
            pairing_candidates, complete_pairing, forget, send_paths, send_text, send_clipboard,
            waiting, cancel, resend_latest, arrivals, texts, copy_text, remove_text, show_in_folder, pending_send, send_pending, clear_pending,
            activity, settings, set_settings, diagnose, disk_encryption, set_manual_address, listen_addr,
            autostart_get, autostart_set
        ])
        .run(tauri::generate_context!())
        .expect("the app could not start");
}
