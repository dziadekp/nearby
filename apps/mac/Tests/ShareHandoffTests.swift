@testable import Nearby
import Foundation
import Testing

@MainActor
struct ShareHandoffTests {
    private func tempRoot() -> URL {
        FileManager.default.temporaryDirectory.appendingPathComponent("nearby-share-\(UUID().uuidString)")
    }

    private func pair(_ root: URL, inbox: URL) async throws -> (EngineModel, Engine, Collector, String) {
        try FileManager.default.createDirectory(at: inbox, withIntermediateDirectories: true)
        let sender = EngineModel(config: EngineConfig(
            dataDir: root.appendingPathComponent("A/data").path, deviceName: "A",
            testSecretsDir: root.appendingPathComponent("A/secrets").path,
            listenPort: 0, discovery: false, receiveFolder: root.appendingPathComponent("A/inbox").path),
            poster: { _, _, _ in }, shareFolder: inbox)
        let sink = Collector()
        let receiver = try Engine.start(config: EngineConfig(
            dataDir: root.appendingPathComponent("B/data").path, deviceName: "B",
            testSecretsDir: root.appendingPathComponent("B/secrets").path,
            listenPort: 0, discovery: false, receiveFolder: root.appendingPathComponent("B/inbox").path), sink: sink)
        let code = try receiver.beginPairing()
        await sender.typeCode(code, target: .address(addr: try receiver.listenAddr()))
        let peer = try #require(sender.peers.first?.id)
        return (sender, receiver, sink, peer)
    }

    private func wait(_ seconds: Double = 30, _ done: () -> Bool) async throws {
        let end = Date().addingTimeInterval(seconds)
        while !done() && Date() < end { try await Task.sleep(for: .milliseconds(100)) }
    }

    private func received(_ sink: Collector) -> [String] {
        var out: [String] = []
        for case .itemsReceived(_, let paths) in sink.snapshot() { out += paths }
        return out
    }

    private func jsonFiles(_ folder: URL) -> [String] {
        ((try? FileManager.default.contentsOfDirectory(atPath: folder.path)) ?? []).filter { $0.hasSuffix(".json") }
    }

    @Test func share_request_is_sent_and_removed() async throws {
        let root = tempRoot(); let inbox = root.appendingPathComponent("inbox")
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, sink, peer) = try await pair(root, inbox: inbox)
        defer { model.stopForTests(); receiver.stop() }

        let file = root.appendingPathComponent("shared.bin")
        let bytes = Data((0..<90_000).map { UInt8(truncatingIfNeeded: $0 &* 7 &+ 3) })
        try bytes.write(to: file)
        try ShareRequest(version: 1, created: Date(), items: [ShareItem(path: file.path, bookmark: try file.bookmarkData())]).write(to: inbox)
        #expect(jsonFiles(inbox).count == 1)

        model.drainShares()
        #expect(model.pendingShare?.paths.map { URL(fileURLWithPath: $0).resolvingSymlinksInPath().path } == [file.resolvingSymlinksInPath().path])
        #expect(await model.chooseShare(peerId: peer))
        try await wait { !received(sink).isEmpty }
        let got = received(sink)
        #expect(got.count == 1)
        #expect((try Data(contentsOf: URL(fileURLWithPath: got[0]))) == bytes)
        #expect(jsonFiles(inbox).isEmpty)
        #expect(model.pendingShare == nil)
    }

    @Test func malformed_share_request_is_ignored_and_reported() async throws {
        let root = tempRoot(); let inbox = root.appendingPathComponent("inbox")
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, sink, _) = try await pair(root, inbox: inbox)
        defer { model.stopForTests(); receiver.stop() }

        try Data("{ not json".utf8).write(to: inbox.appendingPathComponent("junk.json"))
        model.drainShares()
        #expect(model.pendingShare == nil)
        #expect(model.shareNotices.contains { $0.contains("junk.json") })
        #expect(jsonFiles(inbox).isEmpty)
        try await Task.sleep(for: .seconds(1))
        #expect(received(sink).isEmpty)
        #expect(model.transfers.isEmpty)
    }

    @Test func no_send_without_a_pick() async throws {
        let root = tempRoot(); let inbox = root.appendingPathComponent("inbox")
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, sink, _) = try await pair(root, inbox: inbox)
        defer { model.stopForTests(); receiver.stop() }

        let file = root.appendingPathComponent("held.txt")
        try Data("dummy".utf8).write(to: file)
        try ShareRequest(version: 1, created: Date(), items: [ShareItem(path: file.path, bookmark: nil)]).write(to: inbox)
        model.drainShares()
        try await Task.sleep(for: .seconds(2))
        #expect(model.pendingShare != nil)
        #expect(model.transfers.isEmpty)
        #expect(received(sink).isEmpty)
        #expect(jsonFiles(inbox).count == 1)

        model.declineShare()
        #expect(model.pendingShare == nil)
        #expect(jsonFiles(inbox).isEmpty)
        try await Task.sleep(for: .seconds(1))
        #expect(model.transfers.isEmpty)
        #expect(received(sink).isEmpty)
    }

    @Test func missing_file_is_named_and_the_rest_sends() async throws {
        let root = tempRoot(); let inbox = root.appendingPathComponent("inbox")
        defer { try? FileManager.default.removeItem(at: root) }
        let (model, receiver, sink, peer) = try await pair(root, inbox: inbox)
        defer { model.stopForTests(); receiver.stop() }

        let here = root.appendingPathComponent("here.txt")
        try Data("dummy here".utf8).write(to: here)
        let gone = root.appendingPathComponent("gone.txt")
        try ShareRequest(version: 1, created: Date(), items: [
            ShareItem(path: gone.path, bookmark: nil), ShareItem(path: here.path, bookmark: nil)]).write(to: inbox)
        model.drainShares()
        #expect(model.pendingShare?.missing == ["gone.txt"])
        #expect(model.shareNotices.contains { $0.contains("gone.txt") })
        #expect(await model.chooseShare(peerId: peer))
        try await wait { !received(sink).isEmpty }
        let got = received(sink)
        #expect(got.count == 1)
        #expect((got.first as NSString?)?.lastPathComponent == "here.txt")
        #expect(jsonFiles(inbox).isEmpty)
    }
}
