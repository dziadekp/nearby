@testable import Nearby
import Foundation
import Testing

final class Collector: EventSink, @unchecked Sendable {
    private let lock = NSLock()
    private var events: [Event] = []
    func onEvent(event: Event) { lock.lock(); events.append(event); lock.unlock() }
    func snapshot() -> [Event] { lock.lock(); defer { lock.unlock() }; return events }
}

struct BridgeTests {
    private func waitFor<T>(_ what: String, seconds: Double = 30, _ probe: () -> T?) throws -> T {
        let end = Date().addingTimeInterval(seconds)
        while Date() < end {
            if let found = probe() { return found }
            Thread.sleep(forTimeInterval: 0.1)
        }
        throw NSError(domain: "BridgeTests", code: 1, userInfo: [NSLocalizedDescriptionKey: "Timed out waiting for \(what)"])
    }

    private func node(_ root: URL, _ name: String, _ sink: Collector) throws -> Engine {
        let dir = root.appendingPathComponent(name)
        let config = EngineConfig(
            dataDir: dir.appendingPathComponent("data").path,
            deviceName: name,
            testSecretsDir: dir.appendingPathComponent("secrets").path,
            listenPort: 0, discovery: false,
            receiveFolder: dir.appendingPathComponent("inbox").path)
        return try Engine.start(config: config, sink: sink)
    }

    @Test func pair_and_send_through_real_bindings() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("nearby-bridge-\(UUID().uuidString)")
        defer { try? FileManager.default.removeItem(at: root) }
        let sinkA = Collector(), sinkB = Collector()
        let a = try node(root, "A", sinkA)
        let b = try node(root, "B", sinkB)
        defer { a.stop(); b.stop() }

        // B pairs with A using the code A shows. complete_pairing blocks, so it runs off the main thread.
        let code = try a.beginPairing()
        let target = PairTarget.address(addr: try a.listenAddr())
        var joined: Result<String, Error>?
        DispatchQueue.global().async {
            joined = Result { try b.completePairing(target: target, code: code) }
        }
        let peerOfB = try waitFor("pairing") { joined }.get()
        #expect(peerOfB == (try a.deviceId()))
        #expect((try b.peers().count) == 1)

        // B sends a file to A; A's copy must match byte for byte.
        let source = root.appendingPathComponent("hello.bin")
        let bytes = Data((0..<200_000).map { UInt8(truncatingIfNeeded: $0 &* 31 &+ 7) })
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        try bytes.write(to: source)
        let sendId = try b.sendPaths(to: peerOfB, paths: [source.path])

        let sent = try waitFor("Sent") {
            sinkB.snapshot().contains { if case .sent(let id, _) = $0 { return id == sendId } else { return false } } ? true : nil
        }
        #expect(sent)
        let received = try waitFor("ItemsReceived") { () -> [String]? in
            for case .itemsReceived(_, let paths) in sinkA.snapshot() { return paths }
            return nil
        }
        #expect(received.count == 1)
        #expect((try Data(contentsOf: URL(fileURLWithPath: received[0]))) == bytes)
    }

    /// A listener that takes connections into its queue and never answers, so a pairing aimed at
    /// it keeps waiting. Returns the socket and its address.
    private func silentListener() throws -> (Int32, String) {
        let fd = socket(AF_INET, SOCK_STREAM, 0)
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        address.sin_port = 0
        let bound = withUnsafePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { bind(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size)) }
        }
        guard bound == 0, listen(fd, 4) == 0 else { throw NSError(domain: "BridgeTests", code: 2) }
        var actual = sockaddr_in()
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        _ = withUnsafeMutablePointer(to: &actual) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { getsockname(fd, $0, &length) }
        }
        return (fd, "127.0.0.1:\(UInt16(bigEndian: actual.sin_port))")
    }

    @Test func peers_answers_during_a_blocked_pairing() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("nearby-bridge-\(UUID().uuidString)")
        defer { try? FileManager.default.removeItem(at: root) }
        let engine = try node(root, "C", Collector())
        defer { engine.stop() }
        let (fd, address) = try silentListener()
        defer { close(fd) }

        var finished = false
        let lock = NSLock()
        DispatchQueue.global().async {
            _ = try? engine.completePairing(target: .address(addr: address), code: "000000")
            lock.lock(); finished = true; lock.unlock()
        }
        Thread.sleep(forTimeInterval: 0.5) // let the pairing start and wait
        lock.lock(); let stillRunning = !finished; lock.unlock()
        #expect(stillRunning)

        let started = Date()
        _ = try engine.peers()
        #expect(Date().timeIntervalSince(started) < 2)
        try engine.cancelPairing()
    }
}
