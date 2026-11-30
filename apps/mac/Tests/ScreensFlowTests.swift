@testable import Nearby
import Foundation
import Testing

@MainActor
struct ScreensFlowTests {
    private func tempRoot() -> URL {
        FileManager.default.temporaryDirectory.appendingPathComponent("nearby-screens-\(UUID().uuidString)")
    }

    private func config(_ root: URL, _ name: String) -> EngineConfig {
        EngineConfig(dataDir: root.appendingPathComponent("\(name)/data").path, deviceName: name,
                     testSecretsDir: root.appendingPathComponent("\(name)/secrets").path,
                     listenPort: 0, discovery: false, receiveFolder: root.appendingPathComponent("\(name)/inbox").path)
    }

    /// A model (A) paired by address with a plain engine (B).
    private func pairWithEngine(_ root: URL) async throws -> (EngineModel, Engine, String) {
        let model = EngineModel(config: config(root, "A"))
        let receiver = try Engine.start(config: config(root, "B"), sink: Collector())
        let code = try receiver.beginPairing()
        await model.typeCode(code, target: .address(addr: try receiver.listenAddr()))
        #expect(model.pairingMessage == nil)
        return (model, receiver, try #require(model.peers.first?.id))
    }

    private func wait(_ seconds: Double = 30, _ done: () -> Bool) async throws {
        let end = Date().addingTimeInterval(seconds)
        while !done() && Date() < end { try await Task.sleep(for: .milliseconds(100)) }
    }

    @Test func settings_round_trip_changes_where_files_land() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        // The receiving side is a model, so its settings go through the model.
        let receiver = EngineModel(config: config(root, "R"), poster: { _, _, _ in })
        let sender = EngineModel(config: config(root, "S"))
        defer { receiver.stopForTests(); sender.stopForTests() }
        let newFolder = root.appendingPathComponent("elsewhere")
        try FileManager.default.createDirectory(at: newFolder, withIntermediateDirectories: true)

        #expect(await receiver.saveSettings(receiveFolder: "relative/path", keepLogDays: 30) != nil)
        #expect(await receiver.saveSettings(receiveFolder: root.appendingPathComponent("nope").path, keepLogDays: 30) != nil)
        #expect(await receiver.saveSettings(receiveFolder: newFolder.path, keepLogDays: 30) == nil)
        let read = try #require(await receiver.loadSettings())
        #expect(read.receiveFolder == newFolder.path)
        #expect(read.logRetentionDays == 30)

        await receiver.showCode()
        let code = try #require(receiver.pairingCode)
        await sender.typeCode(code, target: .address(addr: try #require(receiver.rawListenAddressForTests())))
        let peer = try #require(sender.peers.first?.id)

        let source = root.appendingPathComponent("landing.bin")
        let bytes = Data((0..<20_000).map { UInt8(truncatingIfNeeded: $0 &* 7 &+ 1) })
        try bytes.write(to: source)
        #expect(await sender.send(paths: [source.path], to: peer))
        let landed = newFolder.appendingPathComponent("landing.bin")
        try await wait { FileManager.default.fileExists(atPath: landed.path) && sender.transfers.first?.state == .sent }
        #expect((try? Data(contentsOf: landed)) == bytes)
        #expect(!FileManager.default.fileExists(atPath: root.appendingPathComponent("R/inbox/landing.bin").path))
    }

    @Test func activity_shows_a_send_and_never_the_text() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, peer) = try await pairWithEngine(root)
        defer { model.stopForTests(); receiver.stop() }

        let source = root.appendingPathComponent("ledger-notes.txt")
        try Data("dummy file body".utf8).write(to: source)
        let secret = "dummy-secret-sentence-xyz"
        #expect(await model.send(paths: [source.path], to: peer))
        #expect(await model.sendText(secret, to: peer))
        try await wait {
            model.transfers.count == 2 && model.transfers.allSatisfy { $0.state == .sent }
        }
        let end = Date().addingTimeInterval(15)
        repeat {
            await model.loadActivity()
            if model.activityRows.count >= 2 { break }
            try await Task.sleep(for: .milliseconds(300))
        } while Date() < end
        let all = model.activityRows
        #expect(all.contains { $0.items.contains("ledger-notes.txt") })
        #expect(all.contains { $0.items == ["Text"] })
        #expect(!String(describing: all).contains(secret))
    }

    @Test func waiting_cancel_and_resend_latest() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, peer) = try await pairWithEngine(root)
        defer { model.stopForTests() }
        receiver.stop()

        let source = root.appendingPathComponent("changing.txt")
        try Data("first version".utf8).write(to: source)
        #expect(await model.send(paths: [source.path], to: peer))
        try Data("a second, longer version".utf8).write(to: source)

        func blocked() -> WaitingItem? {
            model.waitingRows.first { if case .blocked = $0.state { return true } else { return false } }
        }
        let end = Date().addingTimeInterval(45)
        while blocked() == nil && Date() < end {
            await model.loadWaiting()
            try await Task.sleep(for: .milliseconds(500))
        }
        let item = try #require(blocked())
        #expect(item.names == ["changing.txt"])
        #expect(item.totalBytes == UInt64(Data("first version".utf8).count))
        #expect(item.expires - item.created == 7 * 86400)

        let newId = try #require(await model.resendLatest(item.id))
        #expect(newId != item.id)
        #expect(model.waitingRows.map(\.id) == [newId])

        await model.cancelWaiting(newId)
        #expect(model.waitingRows.isEmpty)
        #expect(model.waitingIds().isEmpty)
    }

    @Test func diagnose_returns_a_finding_for_a_paired_computer() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, peer) = try await pairWithEngine(root)
        defer { model.stopForTests() }
        receiver.stop()

        let finding = try #require(await model.diagnose(peer))
        #expect(!finding.message.isEmpty)
        let alone = try #require(await model.diagnose(nil))
        #expect(!alone.message.isEmpty)
    }

    @Test func forget_removes_the_peer() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, peer) = try await pairWithEngine(root)
        defer { model.stopForTests(); receiver.stop() }
        #expect(model.peers.count == 1)
        await model.forget(peer)
        #expect(model.peers.isEmpty)
        #expect(model.selectedPeerId == nil)
    }

    @Test func failed_cancellation_keeps_row_and_future_events_visible() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let model = EngineModel(config: config(root, "Cancel"), poster: { _, _, _ in })
        defer { model.stopForTests() }
        model.handle(.progress(sendId: "invalid-id", done: 1, total: 10))
        await model.cancelWaiting("invalid-id")
        #expect(model.engineError != nil)
        #expect(model.transfers.first?.state == .sending(1, 10))
        #expect(model.cancellingIds.isEmpty)
        model.handle(.progress(sendId: "invalid-id", done: 5, total: 10))
        #expect(model.transfers.first?.state == .sending(5, 10))
        model.handle(.sent(sendId: "invalid-id", peer: "peer"))
        #expect(model.transfers.first?.state == .sent)
        model.handle(.failed(sendId: "invalid-id", reason: "late failure"))
        #expect(model.transfers.first?.state == .sent)
    }
}
