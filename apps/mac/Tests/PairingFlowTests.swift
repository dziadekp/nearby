@testable import Nearby
import Foundation
import Testing

@MainActor
struct PairingFlowTests {
    private func config(_ root: URL, _ name: String, dataDir: String? = nil) -> EngineConfig {
        let dir = root.appendingPathComponent(name)
        return EngineConfig(
            dataDir: dataDir ?? dir.appendingPathComponent("data").path,
            deviceName: name,
            testSecretsDir: dir.appendingPathComponent("secrets").path,
            listenPort: 0, discovery: false,
            receiveFolder: dir.appendingPathComponent("inbox").path)
    }

    @Test func model_pairs_through_real_engines() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("nearby-flow-\(UUID().uuidString)")
        defer { try? FileManager.default.removeItem(at: root) }
        let a = EngineModel(config: config(root, "A"))
        let b = EngineModel(config: config(root, "B"))
        defer { a.stopForTests(); b.stopForTests() }
        #expect(a.engineError == nil && b.engineError == nil)

        await a.showCode()
        let code = try #require(a.pairingCode)
        // listenAddress() shows the real network address, and the Mac firewall may stop a test
        // program from taking connections on it. Both engines are on this computer anyway.
        let port = try #require(a.listenAddress()?.split(separator: ":").last)
        await b.typeCode(code, target: .address(addr: "127.0.0.1:\(port)"))
        #expect(b.pairingMessage == nil)

        let end = Date().addingTimeInterval(20)
        while a.peers.count < 1 && Date() < end { try await Task.sleep(for: .milliseconds(100)) }
        #expect(a.peers.count == 1)
        #expect(b.peers.count == 1)
        #expect(b.selectedPeerId == b.peers.first?.id)
    }

    @Test func start_failure_shows_a_message() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("nearby-flow-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        let file = root.appendingPathComponent("plainfile")
        try Data("x".utf8).write(to: file)
        let model = EngineModel(config: config(root, "F", dataDir: file.appendingPathComponent("data").path))
        #expect(model.engineError?.hasPrefix("Nearby couldn't start:") == true)
    }
}
