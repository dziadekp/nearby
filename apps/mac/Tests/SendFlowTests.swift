@testable import Nearby
import Foundation
import Testing

@MainActor
struct SendFlowTests {
    private func tempRoot() -> URL {
        FileManager.default.temporaryDirectory.appendingPathComponent("nearby-send-\(UUID().uuidString)")
    }

    /// A model (sender) paired by address with a plain engine (receiver) whose events we can read.
    private func pair(_ root: URL) async throws -> (EngineModel, Engine, Collector, String) {
        let sender = EngineModel(config: EngineConfig(
            dataDir: root.appendingPathComponent("A/data").path, deviceName: "A",
            testSecretsDir: root.appendingPathComponent("A/secrets").path,
            listenPort: 0, discovery: false, receiveFolder: root.appendingPathComponent("A/inbox").path))
        let sink = Collector()
        let receiver = try Engine.start(config: EngineConfig(
            dataDir: root.appendingPathComponent("B/data").path, deviceName: "B",
            testSecretsDir: root.appendingPathComponent("B/secrets").path,
            listenPort: 0, discovery: false, receiveFolder: root.appendingPathComponent("B/inbox").path), sink: sink)
        let code = try receiver.beginPairing()
        await sender.typeCode(code, target: .address(addr: try receiver.listenAddr()))
        #expect(sender.pairingMessage == nil)
        let peer = try #require(sender.peers.first?.id)
        return (sender, receiver, sink, peer)
    }

    private func wait(_ seconds: Double = 30, _ done: () -> Bool) async throws {
        let end = Date().addingTimeInterval(seconds)
        while !done() && Date() < end { try await Task.sleep(for: .milliseconds(100)) }
    }

    @Test func model_sends_a_file_and_row_reaches_sent() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, sink, peer) = try await pair(root)
        defer { model.stopForTests(); receiver.stop() }

        let source = root.appendingPathComponent("hello.bin")
        let bytes = Data((0..<150_000).map { UInt8(truncatingIfNeeded: $0 &* 13 &+ 5) })
        try bytes.write(to: source)
        #expect(await model.send(paths: [source.path], to: peer))
        #expect(model.transfers.first?.label == "hello.bin")

        try await wait { model.transfers.first?.state == .sent }
        #expect(model.transfers.first?.state == .sent)
        var received: [String] = []
        for case .itemsReceived(_, let paths) in sink.snapshot() { received = paths }
        #expect(received.count == 1)
        #expect((try Data(contentsOf: URL(fileURLWithPath: received[0]))) == bytes)
    }

    @Test func hundred_percent_progress_is_not_sent() throws {
        let model = EngineModel(config: EngineConfig(
            dataDir: tempRoot().appendingPathComponent("data").path, deviceName: "P",
            testSecretsDir: tempRoot().appendingPathComponent("s").path,
            listenPort: 0, discovery: false, receiveFolder: nil))
        defer { model.stopForTests() }
        model.handle(.progress(sendId: "x1", done: 500, total: 500))
        let row = try #require(model.transfers.first)
        #expect(row.state == .sending(500, 500))
        #expect(row.state != .sent)
        #expect(row.statusWords == "Finishing...")
        model.handle(.sent(sendId: "x1", peer: "nobody"))
        #expect(model.transfers.first?.state == .sent)
    }

    @Test func model_sends_text_and_row_label_hides_it() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, sink, peer) = try await pair(root)
        defer { model.stopForTests(); receiver.stop() }

        let secret = "dummy sentence for the test"
        #expect(await model.sendText(secret, to: peer))
        try await wait { sink.snapshot().contains { if case .textReceived = $0 { return true } else { return false } } }
        var got: String?
        for case .textReceived(_, let text) in sink.snapshot() { got = text }
        #expect(got == secret)
        #expect(model.transfers.first?.label == "Text")
        #expect(model.transfers.allSatisfy { !$0.label.contains("dummy") && !$0.peerName.contains("dummy") })
    }

    @Test func send_to_a_stopped_peer_waits() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, _, peer) = try await pair(root)
        defer { model.stopForTests() }
        receiver.stop()

        #expect(await model.sendText("later", to: peer))
        try await Task.sleep(for: .seconds(2))
        let row = try #require(model.transfers.first)
        #expect(row.state == .waiting)
        #expect(model.waitingIds() == [row.sendId])

        model.cancelTransfer(row.sendId)
        #expect(!model.transfers.isEmpty, "Keep the row until the engine acknowledges cancellation")
        try await wait { model.waitingIds().isEmpty && model.transfers.isEmpty }
        #expect(model.transfers.isEmpty)
        #expect(model.waitingIds().isEmpty)
    }
}
