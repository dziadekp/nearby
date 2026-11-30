@testable import Nearby
import Foundation
import AppKit
import Testing

final class NoticeBox: @unchecked Sendable {
    private let lock = NSLock()
    private var items: [(title: String, body: String, paths: [String])] = []
    func add(_ t: String, _ b: String, _ p: [String]) { lock.lock(); items.append((t, b, p)); lock.unlock() }
    func all() -> [(title: String, body: String, paths: [String])] { lock.lock(); defer { lock.unlock() }; return items }
}

@MainActor
struct ArrivalFlowTests {
    private func tempRoot() -> URL {
        FileManager.default.temporaryDirectory.appendingPathComponent("nearby-arrive-\(UUID().uuidString)")
    }

    /// A model (receiver) paired by address with a plain engine (sender).
    private func pair(_ root: URL, box: NoticeBox, pasteboard: NSPasteboard) async throws -> (EngineModel, Engine, String) {
        let model = EngineModel(config: EngineConfig(
            dataDir: root.appendingPathComponent("A/data").path, deviceName: "A",
            testSecretsDir: root.appendingPathComponent("A/secrets").path,
            listenPort: 0, discovery: false, receiveFolder: root.appendingPathComponent("A/inbox").path),
            poster: { box.add($0, $1, $2) }, pasteboard: pasteboard)
        let sender = try Engine.start(config: EngineConfig(
            dataDir: root.appendingPathComponent("B/data").path, deviceName: "B",
            testSecretsDir: root.appendingPathComponent("B/secrets").path,
            listenPort: 0, discovery: false, receiveFolder: root.appendingPathComponent("B/inbox").path), sink: Collector())
        await model.showCode()
        let code = try #require(model.pairingCode)
        let raw = try #require(model.rawListenAddressForTests())
        let peerId = try sender.completePairing(target: .address(addr: raw), code: code)
        try await wait { !model.peers.isEmpty }
        return (model, sender, peerId)
    }

    private func wait(_ seconds: Double = 30, _ done: () -> Bool) async throws {
        let end = Date().addingTimeInterval(seconds)
        while !done() && Date() < end { try await Task.sleep(for: .milliseconds(100)) }
    }

    @Test func received_file_makes_a_notice_with_the_file_name() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let box = NoticeBox()
        let pb = NSPasteboard(name: .init("nearby-tests-\(UUID())"))
        let (model, sender, peerId) = try await pair(root, box: box, pasteboard: pb)
        defer { model.stopForTests(); sender.stop() }

        let source = root.appendingPathComponent("report-dummy.txt")
        try Data("dummy bytes".utf8).write(to: source)
        _ = try sender.sendPaths(to: peerId, paths: [source.path])
        try await wait { !model.arrivals.isEmpty && !box.all().isEmpty }

        let notice = try #require(box.all().first)
        #expect(notice.title == "From B")
        #expect(notice.body == "report-dummy.txt")
        #expect(!notice.body.contains("/"))
        let arrival = try #require(model.arrivals.first)
        #expect(arrival.computer == "B")
        #expect(arrival.paths.count == 1)
        #expect((try Data(contentsOf: URL(fileURLWithPath: arrival.paths[0]))) == Data("dummy bytes".utf8))
    }

    @Test func received_text_goes_to_the_clipboard_and_not_the_notice() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let box = NoticeBox()
        let pb = NSPasteboard(name: .init("nearby-tests-\(UUID())"))
        let (model, sender, peerId) = try await pair(root, box: box, pasteboard: pb)
        defer { model.stopForTests(); sender.stop() }

        let secret = "dummy sentence for the arrival test"
        _ = try sender.sendText(to: peerId, text: secret)
        try await wait { !box.all().isEmpty }

        #expect(pb.string(forType: .string) == secret)
        let notice = try #require(box.all().first)
        #expect(notice.body == "Text copied to your clipboard")
        #expect(!notice.title.contains(secret) && !notice.body.contains(secret))
        let arrival = try #require(model.arrivals.first)
        #expect(arrival.body == "Text copied to the clipboard")
        #expect(arrival.paths.isEmpty)
        #expect(!arrival.summary.contains(secret))
    }

    @Test func received_text_can_be_read_and_copied_again_after_the_clipboard_moves_on() async throws {
        let root = tempRoot()
        defer { try? FileManager.default.removeItem(at: root) }
        let box = NoticeBox()
        let pb = NSPasteboard(name: .init("nearby-tests-\(UUID())"))
        let (model, sender, peerId) = try await pair(root, box: box, pasteboard: pb)
        defer { model.stopForTests(); sender.stop() }

        let said = "dummy sentence that must stay readable"
        _ = try sender.sendText(to: peerId, text: said)
        try await wait { !model.texts.isEmpty }

        let note = try #require(model.texts.first)
        #expect(note.text == said)
        #expect(!note.sent)
        #expect(note.computer == "B")
        // Something else is copied afterwards: the text is still listed and can be copied back.
        pb.clearContents()
        pb.setString("something else", forType: .string)
        #expect(model.texts.first?.text == said)
        #expect(model.copyText(note.id))
        #expect(pb.string(forType: .string) == said)
        model.removeText(note.id)
        #expect(model.texts.isEmpty)
    }

    @Test func arrival_from_unknown_peer_says_another_computer() async throws {
        let model = EngineModel(config: EngineConfig(
            dataDir: tempRoot().appendingPathComponent("data").path, deviceName: "P",
            testSecretsDir: tempRoot().appendingPathComponent("s").path,
            listenPort: 0, discovery: false, receiveFolder: nil),
            poster: { _, _, _ in }, pasteboard: NSPasteboard(name: .init("nearby-tests-\(UUID())")))
        defer { model.stopForTests() }
        model.handle(.itemsReceived(from: "nobody", paths: ["/x/y/a.txt", "/x/y/b.txt"]))
        #expect(model.arrivals.first?.computer == "another computer")
        #expect(model.arrivals.first?.body == "a.txt and 1 more")
        let n = arrivalNotice(from: "another computer", paths: ["/x/y/a.txt"])
        #expect(n.title == "From another computer")
        #expect(n.body == "a.txt")
    }

    @Test func unspecified_address_becomes_the_real_one() {
        #expect(friendlyAddress("0.0.0.0:47820", localIPv4: "192.168.1.5") == "192.168.1.5:47820")
        #expect(friendlyAddress("[::]:47820", localIPv4: "192.168.1.5") == "192.168.1.5:47820")
        #expect(friendlyAddress("0.0.0.0:47820", localIPv4: nil) == nil)
        #expect(friendlyAddress("127.0.0.1:47820", localIPv4: "192.168.1.5") == "192.168.1.5:47820")
        #expect(friendlyAddress("10.0.0.2:1", localIPv4: "192.168.1.5") == "10.0.0.2:1")
    }
}
