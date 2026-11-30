import SwiftUI
import ServiceManagement

/// Wraps SMAppService.mainApp. A failure is reported in words, never thrown at the caller.
@MainActor @Observable
final class LaunchAtLogin {
    private(set) var status: SMAppService.Status = SMAppService.mainApp.status
    private(set) var message: String?

    var isOn: Bool { status == .enabled || status == .requiresApproval }
    var needsApproval: Bool { status == .requiresApproval }

    func reload() { status = SMAppService.mainApp.status }

    /// Where the person's own choice is remembered. Absent means they were never asked to turn
    /// it off, and Nearby is meant to start with the Mac.
    static let wantedKey = "startAtLoginWanted"

    /// True when Nearby should put itself back in Login Items: the person wants it there and the
    /// Mac no longer has it. That happens after the app is replaced by a new build or moved, and
    /// is why Nearby once stayed closed after a restart.
    nonisolated static func shouldRegister(wanted: Bool?, status: SMAppService.Status) -> Bool {
        guard wanted ?? true else { return false }
        return status == .notRegistered || status == .notFound
    }

    /// The truth about starting at login, in words, read from the Mac each time it is shown.
    static var statusWords: String {
        switch SMAppService.mainApp.status {
        case .enabled: return "Starts when you log in"
        case .requiresApproval: return "Won't start at login until you allow it in System Settings, Login Items"
        default: return "Does not start at login (turn it on in Settings)"
        }
    }

    /// Says which copy of the app this is: where it lives and when it was built.
    static let stampKey = "loginItemStamp"
    static var currentStamp: String {
        let built = (try? Bundle.main.executableURL?.resourceValues(forKeys: [.contentModificationDateKey]).contentModificationDate)?
            .map { String(Int($0.timeIntervalSince1970)) } ?? "?"
        return Bundle.main.bundlePath + "|" + built
    }

    /// True when the Mac's entry should be made again from scratch: the person wants Nearby at
    /// login, and this copy of the app is not the one the entry was last made for. The Mac can
    /// keep saying "enabled" for an entry that points at a copy that no longer exists.
    nonisolated static func shouldRefresh(wanted: Bool?, status: SMAppService.Status, lastStamp: String?, stamp: String) -> Bool {
        guard wanted ?? true, status != .requiresApproval else { return false }
        return lastStamp != stamp
    }

    /// Only the installed copy may claim the login entry. A test build or a backup copy that
    /// happens to run once must not point the Mac at a folder that will be deleted.
    nonisolated static func isInstalledCopy(_ bundlePath: String) -> Bool {
        bundlePath.hasPrefix("/Applications/") || bundlePath.hasPrefix(NSHomeDirectory() + "/Applications/")
    }

    /// Run at every launch. Never throws and never asks anything: the result shows in the panel.
    static func keepRegistered(defaults: UserDefaults = .standard) {
        guard isInstalledCopy(Bundle.main.bundlePath) else { return }
        let wanted = defaults.object(forKey: wantedKey) as? Bool
        let before = SMAppService.mainApp.status
        let stamp = currentStamp
        if shouldRefresh(wanted: wanted, status: before, lastStamp: defaults.string(forKey: stampKey), stamp: stamp) {
            try? SMAppService.mainApp.unregister()
            if (try? SMAppService.mainApp.register()) != nil { defaults.set(stamp, forKey: stampKey) }
        } else if shouldRegister(wanted: wanted, status: before) {
            try? SMAppService.mainApp.register()
        }
        NSLog("Nearby login item: was %ld, now %ld", before.rawValue, SMAppService.mainApp.status.rawValue)
    }

    func set(_ on: Bool) {
        UserDefaults.standard.set(on, forKey: Self.wantedKey)
        reload()
        if on == isOn { message = nil; return }
        do {
            if on { try register() } else { try unregister() }
            message = nil
        } catch {
            message = "Nearby couldn't change this setting: \(error.localizedDescription)"
        }
        reload()
    }

    func register() throws { try SMAppService.mainApp.register() }
    func unregister() throws { try SMAppService.mainApp.unregister() }
    func openLoginItems() { SMAppService.openSystemSettingsLoginItems() }
}

/// The toggle, with its approval note and any error. Used in Settings and in first run.
struct LaunchAtLoginControl: View {
    @State private var login = LaunchAtLogin()

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            Toggle("Start Nearby when you log in", isOn: Binding(get: { login.isOn }, set: { login.set($0) }))
            LaunchAtLoginNotes(login: login)
        }
        .onAppear { login.reload() }
    }
}

struct LaunchAtLoginNotes: View {
    var login: LaunchAtLogin
    var body: some View {
        if login.needsApproval {
            Text("Allow Nearby in System Settings, General, Login Items")
                .font(.callout).foregroundStyle(.orange).fixedSize(horizontal: false, vertical: true)
            Button("Open Login Items") { login.openLoginItems() }
        }
        if let message = login.message {
            Text(verbatim: message).font(.callout).foregroundStyle(.red).fixedSize(horizontal: false, vertical: true)
        }
    }
}
