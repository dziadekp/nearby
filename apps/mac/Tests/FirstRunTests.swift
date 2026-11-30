import Foundation
import Testing
import ServiceManagement
@testable import Nearby

@MainActor
struct FirstRunTests {
    private func config(_ root: URL) -> EngineConfig {
        EngineConfig(
            dataDir: root.appendingPathComponent("data").path, deviceName: "FR",
            testSecretsDir: root.appendingPathComponent("secrets").path,
            listenPort: 0, discovery: false, receiveFolder: root.appendingPathComponent("inbox").path)
    }

    private func suite() -> UserDefaults {
        let name = "nearby-firstrun-\(UUID().uuidString)"
        let d = UserDefaults(suiteName: name)!
        d.removePersistentDomain(forName: name)
        return d
    }

    @Test func first_run_doesnt_start_the_engine_until_continue() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("nearby-fr-\(UUID().uuidString)")
        let model = EngineModel(config: config(root), firstRunDefaults: suite())
        #expect(model.needsFirstRun)
        #expect(model.peers.isEmpty)
        #expect(model.rawListenAddressForTests() == nil)
        model.startEngine()
        #expect(model.rawListenAddressForTests() != nil)
        model.stopForTests()
    }

    @Test func later_runs_start_at_once() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("nearby-fr-\(UUID().uuidString)")
        let d = suite()
        d.set(true, forKey: EngineModel.firstRunKey)
        let model = EngineModel(config: config(root), firstRunDefaults: d)
        #expect(!model.needsFirstRun)
        #expect(model.rawListenAddressForTests() != nil)
        model.stopForTests()
    }

    @Test func nearby_puts_itself_back_in_login_items_unless_turned_off() {
        // Never asked, and the Mac lost the entry (a new build replaced the app): register again.
        #expect(LaunchAtLogin.shouldRegister(wanted: nil, status: .notRegistered))
        #expect(LaunchAtLogin.shouldRegister(wanted: true, status: .notFound))
        // The person turned it off: leave it off.
        #expect(!LaunchAtLogin.shouldRegister(wanted: false, status: .notRegistered))
        // Already there, or waiting for the person's approval in System Settings: nothing to do.
        #expect(!LaunchAtLogin.shouldRegister(wanted: true, status: .enabled))
        #expect(!LaunchAtLogin.shouldRegister(wanted: nil, status: .requiresApproval))
        // A new build replaced the app: make the entry again, even if the Mac says "enabled".
        #expect(LaunchAtLogin.shouldRefresh(wanted: nil, status: .enabled, lastStamp: "/old|1", stamp: "/new|2"))
        #expect(LaunchAtLogin.shouldRefresh(wanted: true, status: .enabled, lastStamp: nil, stamp: "/new|2"))
        #expect(!LaunchAtLogin.shouldRefresh(wanted: true, status: .enabled, lastStamp: "/new|2", stamp: "/new|2"))
        #expect(!LaunchAtLogin.shouldRefresh(wanted: false, status: .enabled, lastStamp: nil, stamp: "/new|2"))
        #expect(!LaunchAtLogin.shouldRefresh(wanted: nil, status: .requiresApproval, lastStamp: nil, stamp: "/new|2"))
        // Only the installed copy claims the login entry, never a build folder or a backup.
        #expect(LaunchAtLogin.isInstalledCopy("/Applications/Nearby.app"))
        #expect(LaunchAtLogin.isInstalledCopy(NSHomeDirectory() + "/Applications/Nearby.app"))
        #expect(!LaunchAtLogin.isInstalledCopy("/private/tmp/build/Nearby.app"))
        #expect(!LaunchAtLogin.isInstalledCopy(NSHomeDirectory() + "/nearby-test/dist/backups/Nearby.app"))
    }
}
