import SwiftUI
import AppKit

@MainActor
final class AppDelegate: NSObject, NSApplicationDelegate {
    static var isTestHost: Bool { ProcessInfo.processInfo.environment["NEARBY_TEST_HOST"] == "1" || ProcessInfo.processInfo.environment["XCTestConfigurationFilePath"] != nil || ProcessInfo.processInfo.environment["XCTestBundlePath"] != nil }
    let model: EngineModel = {
        if AppDelegate.isTestHost {
            let root = FileManager.default.temporaryDirectory.appendingPathComponent("nearby-test-host-\(UUID().uuidString)")
            return EngineModel(config: EngineConfig(dataDir: root.appendingPathComponent("data").path,
                deviceName: "Test host", testSecretsDir: root.appendingPathComponent("secrets").path,
                listenPort: 0, discovery: false, receiveFolder: root.appendingPathComponent("inbox").path),
                poster: { _, _, _ in }, firstRunDefaults: UserDefaults(suiteName: "nearby-isolated-test-host-\(UUID().uuidString)"))
        }
        return EngineModel()
    }()
    private let chooser = ShareChooserController()

    func applicationDidFinishLaunching(_ notification: Notification) {
        if !Self.isTestHost { LaunchAtLogin.keepRegistered(); drain() }
    }

    /// Clicking Nearby in the Dock, or opening it again from Applications, shows its main window.
    /// The menu bar icon can be hidden behind the notch on a full menu bar, so the Dock icon is
    /// the way in that is always there.
    func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
        if !Self.isTestHost { Self.showMainWindow() }
        return false
    }

    static let showURL = URL(string: "nearby://show")!

    /// Brings the main window forward, opening it if it is closed. A URL the app sends itself is
    /// what makes SwiftUI open the window when no view is alive to ask for it.
    static func showMainWindow() {
        NSApp.activate(ignoringOtherApps: true)
        if let window = NSApp.windows.first(where: { $0.identifier?.rawValue.hasPrefix("main") == true }) {
            window.makeKeyAndOrderFront(nil)
        } else {
            NSWorkspace.shared.open(showURL)
        }
    }

    /// Only the exact URL nearby://drain does anything, and it takes no parameters.
    func application(_ application: NSApplication, open urls: [URL]) {
        if urls.contains(where: { $0.absoluteString == "nearby://drain" }) { drain() }
    }

    private func drain() {
        model.drainShares()
        chooser.show(model: model)
    }
}

@main
struct NearbyApp: App {
    @NSApplicationDelegateAdaptor(AppDelegate.self) private var delegate
    private let notificationDelegate = NotificationDelegate()

    init() {
        if !AppDelegate.isTestHost { Notifications.setUp(delegate: notificationDelegate) }
    }

    var body: some Scene {
        MenuBarExtra("Nearby", systemImage: "arrow.left.arrow.right") {
            MainWindow(model: delegate.model)
        }
        .menuBarExtraStyle(.window)
        Window("Nearby", id: "main") {
            MainWindow(model: delegate.model, compact: false)
        }
        .defaultSize(width: 760, height: 740)
        .defaultLaunchBehavior(.suppressed)
        .restorationBehavior(.disabled)
    }
}
