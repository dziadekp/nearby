import Foundation
import Observation
import AppKit
import Darwin

/// Receives engine events on the engine's own threads and hands them to the main actor.
final class ModelSink: EventSink, @unchecked Sendable {
    var handler: (@Sendable (Event) -> Void)?
    func onEvent(event: Event) { handler?(event) }
}

enum TransferState: Equatable {
    case sending(UInt64, UInt64)
    case waiting
    case sent
    case failed(String)
    case blocked(String)
    case expired
}

struct TransferRow: Identifiable, Equatable {
    var sendId: String
    var peerName: String
    var label: String
    var state: TransferState
    var note: String?
    var id: String { sendId }

    var statusWords: String {
        switch state {
        case .sending(let done, let total):
            if total == 0 { return "Sending..." }
            if done >= total { return "Finishing..." }
            return "Sending \(Int(Double(done) / Double(total) * 100))%"
        case .waiting: return "Waiting for \(peerName)"
        case .sent: return "Sent"
        case .failed(let reason): return "Failed: \(reason)"
        case .blocked(let reason): return "Stopped: \(reason)"
        case .expired: return "Expired after 7 days. Your files are untouched."
        }
    }
}

/// One text that went out or came in. Kept in memory only, so it can be read and copied again
/// after the clipboard has moved on; it is gone when Nearby quits and is never written to disk.
struct TextNote: Identifiable, Equatable {
    var id = UUID()
    var sent: Bool
    var computer: String
    var text: String
    var when = Date()
    var heading: String { sent ? "Sent to \(computer)" : "From \(computer)" }
}

struct Arrival: Identifiable, Equatable {
    var id = UUID()
    var computer: String
    var body: String
    var paths: [String]
    var summary: String { "From \(computer): \(body)" }
}

/// A listen address that other computers can't use (0.0.0.0, [::]) becomes this Mac's real
/// IPv4 address, keeping the port. Returns nil when there is nothing useful to show.
func friendlyAddress(_ addr: String, localIPv4: String?) -> String? {
    guard let colon = addr.lastIndex(of: ":") else { return addr }
    let host = String(addr[..<colon]).trimmingCharacters(in: CharacterSet(charactersIn: "[]"))
    let port = String(addr[addr.index(after: colon)...])
    // The engine reports 127.0.0.1, which is useless to another computer.
    if host == "0.0.0.0" || host == "::" || host == "127.0.0.1" || host.isEmpty {
        guard let ip = localIPv4 else { return nil }
        return "\(ip):\(port)"
    }
    return addr
}

/// First non-loopback IPv4 address of this Mac that is up.
func localIPv4Address() -> String? {
    var head: UnsafeMutablePointer<ifaddrs>?
    guard getifaddrs(&head) == 0, let first = head else { return nil }
    defer { freeifaddrs(head) }
    var cursor: UnsafeMutablePointer<ifaddrs>? = first
    while let entry = cursor {
        let flags = Int32(entry.pointee.ifa_flags)
        if let sa = entry.pointee.ifa_addr, sa.pointee.sa_family == UInt8(AF_INET),
           flags & IFF_UP != 0, flags & IFF_LOOPBACK == 0 {
            var host = [CChar](repeating: 0, count: Int(NI_MAXHOST))
            if getnameinfo(sa, socklen_t(sa.pointee.sa_len), &host, socklen_t(host.count), nil, 0, NI_NUMERICHOST) == 0 {
                return String(cString: host)
            }
        }
        cursor = entry.pointee.ifa_next
    }
    return nil
}

@MainActor @Observable
final class EngineModel {
    /// Things that arrived, newest first, at most 10. Never holds text content.
    private(set) var arrivals: [Arrival] = []
    static let arrivalLimit = 10
    /// The latest texts, newest first, both directions.
    private(set) var texts: [TextNote] = []
    static let textLimit = 20

    private func addText(_ note: TextNote) {
        texts.insert(note, at: 0)
        if texts.count > Self.textLimit { texts.removeLast(texts.count - Self.textLimit) }
    }

    /// Puts a listed text back on the clipboard. False if the Mac refused.
    @discardableResult
    func copyText(_ id: UUID) -> Bool {
        guard let note = texts.first(where: { $0.id == id }) else { return false }
        pasteboard.clearContents()
        return pasteboard.setString(note.text, forType: .string)
    }

    func removeText(_ id: UUID) { texts.removeAll { $0.id == id } }
    /// Shown under the transfers when a drop couldn't be sent.
    private(set) var dropHint: String?
    @ObservationIgnored private let poster: ArrivalPoster
    @ObservationIgnored private let pasteboard: NSPasteboard

    /// Sends shown in the window, newest first, at most 20. Kept in memory only.
    private(set) var transfers: [TransferRow] = []
    /// Ids the user cancelled, so late events from the engine don't bring the row back.
    private var cancelledIds: Set<String> = []
    static let transferLimit = 20

    private(set) var peers: [PeerStatus] = []
    private(set) var lastPairingEnd: String?
    private(set) var skipped: [String] = []
    private(set) var engineError: String?
    private(set) var thisComputerName: String = "This Mac"

    /// The peer the next chunk will send to. Defaults to the only peer when there is exactly one.
    var selectedPeerId: String?
    var stagedPaths: [String] = []
    var textDraft = ""
    private(set) var isSubmitting = false
    private(set) var cancellingIds: Set<String> = []
    @ObservationIgnored private var waitingRefreshTask: Task<Void, Never>?
    private var waitingRevision = 0
    func stage(_ paths: [String]) {
        guard !isSubmitting else { return }
        closePair()
        for path in paths where !stagedPaths.contains(path) { stagedPaths.append(path) }
        screen = .main
    }
    func sendStaged() async {
        guard let peer = selectedPeerId else { return }
        let paths = stagedPaths
        if await send(paths: paths, to: peer) { stagedPaths.removeAll { paths.contains($0) } }
    }


    // Pairing state shown by PairView.
    var showingPair = false
    private(set) var pairingCode: String?
    private(set) var pairingMessage: String?
    private(set) var pairedWithName: String?
    private(set) var isPairingBusy = false
    private(set) var candidates: [PairingCandidate] = []

    /// Which screen the window shows besides the main one.
    enum Screen: Equatable { case main, devices, settings, activity, waiting, diagnose }
    var screen: Screen = .main
    /// The computer Connection help should start on, set by a computer's own "Check connection".
    var diagnosePeerId: String?

    func checkConnection(_ peerId: String?) {
        diagnosePeerId = peerId
        closePair()
        screen = .diagnose
    }

    /// An error stays until it is read, not until Quit.
    func dismissError() { if engine != nil { engineError = nil } }
    private(set) var activityRows: [ActivityItem] = []
    private(set) var waitingRows: [WaitingItem] = []
    private(set) var diskState: DiskState = .unknown
    var showFileVaultWarning: Bool { diskState == .off }

    // Finder Share requests waiting for a person to pick a computer.
    private(set) var pendingShares: [PendingShare] = []
    /// Plain-words notes about requests that were unreadable or had missing files.
    private(set) var shareNotices: [String] = []
    var pendingShare: PendingShare? { pendingShares.first }
    @ObservationIgnored private let shareFolder: URL?
    @ObservationIgnored private var shareInbox: ShareInbox?

    private var engine: Engine?
    private let sink = ModelSink()

    static let firstRunKey = "firstRunDone"
    /// True until the user presses Continue on the first-run screen.
    private(set) var needsFirstRun = false
    @ObservationIgnored private let defaults: UserDefaults
    @ObservationIgnored private let resolvedConfig: EngineConfig
    @ObservationIgnored private var retryGeneration = 0
    private var stopped = false

    /// `firstRunDefaults` is where "first run done" is remembered. The real app (no config) uses the
    /// standard defaults; a caller that passes a config starts at once unless it passes a suite too.
    init(config: EngineConfig? = nil, poster: @escaping ArrivalPoster = Notifications.realPoster,
         pasteboard: NSPasteboard = .general, firstRunDefaults: UserDefaults? = nil,
         shareFolder: URL? = nil) {
        self.shareFolder = shareFolder
        self.poster = poster
        self.pasteboard = pasteboard
        let resolved = config ?? Self.defaultConfig()
        resolvedConfig = resolved
        let store = firstRunDefaults ?? (config == nil ? UserDefaults.standard : nil)
        defaults = store ?? UserDefaults.standard
        thisComputerName = resolved.deviceName
        sink.handler = { [weak self] event in
            Task { @MainActor in self?.handle(event) }
        }
        if let store, !store.bool(forKey: Self.firstRunKey) {
            needsFirstRun = true
        } else {
            startEngine()
        }
    }

    /// Starts the engine (and with it any local network use). Safe to call twice.
    func startEngine() {
        guard engine == nil else { return }
        do {
            engine = try Engine.start(config: resolvedConfig, sink: sink)
        } catch {
            engineError = "Nearby couldn't start: \(Self.describe(error))"
            // Also in the Mac's log, so a start that fails at login can be found afterwards.
            NSLog("Nearby engine did not start: %@", Self.describe(error))
        }
        loadPeersFromMemory()
        loadWaitingFromMemory()
    }

    /// First-run Continue: start the engine, then keep looking for 60 seconds while the Mac's
    /// local network question is answered.
    func continueFirstRun() {
        startEngine()
        retryGeneration += 1
        let generation = retryGeneration
        guard let engine else { return }
        Task.detached {
            for _ in 0..<12 {
                try? engine.refreshNow()
                let reachable = (try? engine.peers())?.contains(where: { $0.reachable }) ?? false
                let done: Bool = await MainActor.run {
                    self.loadPeersFromMemory()
                    return reachable || self.stopped || self.retryGeneration != generation
                }
                if done { return }
                try? await Task.sleep(nanoseconds: 5_000_000_000)
            }
        }
    }

    /// First-run Done: remember it so this screen never shows again.
    func finishFirstRun() {
        defaults.set(true, forKey: Self.firstRunKey)
        needsFirstRun = false
    }

    private static func defaultConfig() -> EngineConfig {
        let base = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0]
            .appendingPathComponent("Nearby", isDirectory: true)
        return EngineConfig(
            dataDir: base.appendingPathComponent("data").path,
            deviceName: Host.current().localizedName ?? "This Mac",
            testSecretsDir: nil,
            listenPort: 47820, discovery: true, receiveFolder: nil)
    }

    nonisolated static func describe(_ error: Error) -> String {
        if case NearbyError.Failed(let message) = error { return message }
        return error.localizedDescription
    }

    // MARK: Peers

    private func loadPeersFromMemory() {
        guard let engine else { return }
        do { setPeers(try engine.peers()) } catch { engineError = "Nearby couldn't read your computers: \(Self.describe(error))" }
    }

    private func setPeers(_ list: [PeerStatus]) {
        peers = list
        if let id = selectedPeerId, !list.contains(where: { $0.id == id }) { selectedPeerId = nil }
        if selectedPeerId == nil, list.count == 1 { selectedPeerId = list[0].id }
    }

    /// Called when the window opens: show what we remember, then look around off the main thread.
    func refresh() {
        loadPeersFromMemory()
        guard let engine else { return }
        Task { await loadDiskState() }
        Task.detached {
            let failure: String? = {
                do { try engine.refreshNow(); return nil } catch { return Self.describe(error) }
            }()
            await MainActor.run {
                if let failure { self.engineError = "Nearby couldn't look for computers: \(failure)" }
                else if self.engineError?.hasPrefix("Nearby couldn't look") == true { self.engineError = nil }
                self.loadPeersFromMemory()
            }
        }
    }

    // MARK: Pairing

    func openPair() {
        resetPairingMessages()
        showingPair = true
    }

    func closePair() {
        showingPair = false
        if pairingCode != nil { cancelShowingCode() }
        resetPairingMessages()
    }

    private func resetPairingMessages() {
        pairingMessage = nil
        pairedWithName = nil
    }

    /// Show a code on this computer. A pairing begun right after a cancel can briefly fail, so retry.
    func showCode() async {
        guard let engine else { return }
        resetPairingMessages()
        var lastError = ""
        for attempt in 0..<3 {
            let outcome: Result<String, Error> = await Task.detached { Result { try engine.beginPairing() } }.value
            switch outcome {
            case .success(let code):
                pairingCode = code
                return
            case .failure(let error):
                lastError = Self.describe(error)
                if attempt < 2 { try? await Task.sleep(for: .milliseconds(500)) }
            }
        }
        pairingMessage = "Couldn't show a code: \(lastError)"
    }

    func cancelShowingCode() {
        pairingCode = nil
        guard let engine else { return }
        Task.detached { try? engine.cancelPairing() }
    }

    /// This computer's own address, for pairing by typed address.
    func listenAddress() -> String? {
        guard let raw = try? engine?.listenAddr() else { return nil }
        return friendlyAddress(raw, localIPv4: localIPv4Address())
    }

    /// The engine's own listen address, unchanged. Used by tests.
    func rawListenAddressForTests() -> String? { try? engine?.listenAddr() }

    func pollCandidates() {
        guard let engine else { return }
        Task.detached {
            let found = (try? engine.pairingCandidates()) ?? []
            await MainActor.run { self.candidates = found }
        }
    }

    /// Type a code from the other computer. Runs off the main thread; the window stays usable.
    func typeCode(_ code: String, target: PairTarget) async {
        guard let engine, !isPairingBusy else { return }
        isPairingBusy = true
        resetPairingMessages()
        let outcome: Result<String, Error> = await Task.detached {
            Result { try engine.completePairing(target: target, code: code) }
        }.value
        isPairingBusy = false
        switch outcome {
        case .success(let id):
            finishPairing(peerId: id)
        case .failure(let error):
            pairingMessage = "Pairing didn't work: \(Self.describe(error)). You can try again."
        }
    }

    private func finishPairing(peerId: String) {
        loadPeersFromMemory()
        pairedWithName = peers.first(where: { $0.id == peerId })?.name ?? "the other computer"
        pairingCode = nil
        showingPair = false
    }

    // MARK: Settings, activity, waiting, diagnosis

    /// The current settings, or nil with `engineError` set.
    func loadSettings() async -> SettingsValues? {
        guard let engine else { return nil }
        let outcome: Result<SettingsValues, Error> = await Task.detached { Result { try engine.settings() } }.value
        switch outcome {
        case .success(let values): return values
        case .failure(let error):
            engineError = "Nearby couldn't read your settings: \(Self.describe(error))"
            return nil
        }
    }

    /// Saves the settings. Returns nil on success, or the sentence to show next to the Save button.
    func saveSettings(receiveFolder: String, keepLogDays: Int) async -> String? {
        guard let engine else { return "Nearby isn't running." }
        var isFolder: ObjCBool = false
        guard receiveFolder.hasPrefix("/"),
              FileManager.default.fileExists(atPath: receiveFolder, isDirectory: &isFolder), isFolder.boolValue else {
            return "Choose a folder that exists."
        }
        guard keepLogDays >= 1, keepLogDays <= 36_500 else { return "Keep the log for at least 1 day." }
        let values = SettingsValues(receiveFolder: receiveFolder, logRetentionDays: UInt32(keepLogDays))
        let outcome: Result<Void, Error> = await Task.detached { Result { try engine.setSettings(s: values) } }.value
        if case .failure(let error) = outcome { return Self.describe(error) }
        return nil
    }

    func loadActivity() async {
        guard let engine else { return }
        let outcome: Result<[ActivityItem], Error> = await Task.detached { Result { try engine.activity(limit: 100) } }.value
        switch outcome {
        case .success(let rows): activityRows = rows
        case .failure(let error): engineError = "Nearby couldn't read the activity: \(Self.describe(error))"
        }
    }

    func loadWaiting() async {
        guard let engine else { return }
        // A command caller awaits a fresh snapshot; events can invalidate in-flight reads.
        for _ in 0..<3 {
            let revision = waitingRevision
            let outcome: Result<[WaitingItem], Error> = await Task.detached { Result { try engine.waiting() } }.value
            if revision != waitingRevision { continue }
            switch outcome {
            case .success(let rows): waitingRows = rows.filter { !cancelledIds.contains($0.id) }
            case .failure(let error): engineError = "Nearby couldn't read your waiting items: \(Self.describe(error))"
            }
            return
        }
        scheduleWaitingRefresh()
    }

    private func scheduleWaitingRefresh() {
        guard !stopped, waitingRefreshTask == nil else { return }
        waitingRefreshTask = Task { [weak self] in
            try? await Task.sleep(for: .milliseconds(150))
            guard let self, !Task.isCancelled else { return }
            self.waitingRefreshTask = nil
            await self.loadWaiting()
        }
    }

    /// Keep the row visible until cancellation is acknowledged; failures remain actionable.
    func cancelWaiting(_ sendId: String) async {
        guard let engine, !cancellingIds.contains(sendId) else { return }
        cancellingIds.insert(sendId)
        if engineError?.hasPrefix("Couldn't cancel:") == true { engineError = nil }
        defer { cancellingIds.remove(sendId) }
        let outcome: Result<Void, Error> = await Task.detached { Result { try engine.cancel(sendIdText: sendId) } }.value
        switch outcome {
        case .success:
            cancelledIds.insert(sendId)
            transfers.removeAll { $0.sendId == sendId && $0.state != .sent }
            waitingRows.removeAll { $0.id == sendId }
        case .failure(let error): engineError = "Couldn't cancel: \(Self.describe(error))"
        }
        waitingRevision += 1
        await loadWaiting()
    }

    /// Sends what is there now for a blocked item. Returns the new send id, or nil with `engineError` set.
    @discardableResult
    func resendLatest(_ sendId: String) async -> String? {
        guard let engine, !isSubmitting else { return nil }
        isSubmitting = true
        defer { isSubmitting = false }
        let outcome: Result<String, Error> = await Task.detached { Result { try engine.resendLatest(sendIdText: sendId) } }.value
        var newId: String?
        switch outcome {
        case .success(let id):
            newId = id
            let previous = transfers.first { $0.sendId == sendId }
            let queued = waitingRows.first { $0.id == sendId }
            cancelledIds.insert(sendId)
            transfers.removeAll { $0.sendId == sendId }
            let label = previous?.label ?? queued?.names.joined(separator: ", ") ?? "Earlier send"
            let name = previous?.peerName ?? queued.map { peerName($0.to) } ?? "a computer you paired"
            if let i = transfers.firstIndex(where: { $0.sendId == id }) {
                transfers[i].label = label
                transfers[i].peerName = name
            } else {
                insertRow(TransferRow(sendId: id, peerName: name, label: label, state: .waiting))
            }
            waitingRevision += 1
        case .failure(let error):
            engineError = "Couldn't send the latest version: \(Self.describe(error))"
        }
        await loadWaiting()
        return newId
    }

    /// Runs the check off the main thread; it can take a few seconds. Nil id checks the network alone.
    func diagnose(_ peerId: String?) async -> Finding? {
        guard let engine else { return nil }
        let outcome: Result<Finding, Error> = await Task.detached { Result { try engine.diagnose(id: peerId) } }.value
        switch outcome {
        case .success(let finding): return finding
        case .failure(let error):
            engineError = "Nearby couldn't run the check: \(Self.describe(error))"
            return nil
        }
    }

    /// Returns nil on success, or the sentence to show.
    func setManualAddress(_ peerId: String, _ address: String) async -> String? {
        guard let engine else { return "Nearby isn't running." }
        let outcome: Result<Void, Error> = await Task.detached {
            Result { try engine.setManualAddress(id: peerId, addrText: address) }
        }.value
        if case .failure(let error) = outcome { return Self.describe(error) }
        loadPeersFromMemory()
        return nil
    }

    func forget(_ peerId: String) async {
        guard let engine else { return }
        let outcome: Result<Void, Error> = await Task.detached { Result { try engine.forget(id: peerId) } }.value
        if case .failure(let error) = outcome { engineError = "Couldn't forget that computer: \(Self.describe(error))" }
        loadPeersFromMemory()
    }

    func loadDiskState() async {
        guard let engine else { return }
        let state: DiskState? = await Task.detached { try? engine.diskEncryption() }.value
        diskState = state ?? .unknown
    }

    // MARK: Finder Share

    var shareLabel: String { pendingShare.map { label(for: $0.paths) } ?? "" }

    /// Reads the Share inbox. Never sends: a person has to pick a computer in the chooser.
    func drainShares() {
        if shareInbox == nil, let folder = shareFolder ?? ShareGroup.folder() { shareInbox = ShareInbox(folder: folder) }
        guard let inbox = shareInbox else { return }
        let found = inbox.pending()
        var notes = inbox.problems
        for share in found where !pendingShares.contains(where: { $0.id == share.id }) {
            pendingShares.append(share)
            notes += share.missing.map { "\($0) wasn't found, so it won't be sent." }
        }
        for note in notes where !shareNotices.contains(note) { shareNotices.append(note) }
    }

    /// True when the chooser has something to show.
    var shareNeedsAttention: Bool { pendingShare != nil || !shareNotices.isEmpty }

    /// Sends the first waiting request to the chosen computer. The request file is removed only
    /// once the engine accepted the send.
    @discardableResult
    func chooseShare(peerId: String) async -> Bool {
        guard let share = pendingShare else { return false }
        guard await send(paths: share.paths, to: peerId) else { return false }
        shareInbox?.complete(share)
        pendingShares.removeAll { $0.id == share.id }
        if pendingShares.isEmpty { shareNotices = [] }
        return true
    }

    /// "Don't send": deletes the request.
    func declineShare() {
        guard let share = pendingShare else { return }
        shareInbox?.complete(share)
        pendingShares.removeAll { $0.id == share.id }
        if pendingShares.isEmpty { shareNotices = [] }
    }

    func dismissShareNotices() { shareNotices = [] }

    // MARK: Quit

    func quit() {
        stopped = true
        let engine = self.engine
        Task.detached {
            engine?.stop()
            await MainActor.run { NSApplication.shared.terminate(nil) }
        }
    }

    func stopForTests() { stopped = true; waitingRefreshTask?.cancel(); waitingRefreshTask = nil; engine?.stop() }

    // MARK: Sending

    nonisolated static func blockWords(_ reason: BlockReason) -> String {
        switch reason {
        case .changed: return "the file changed"
        case .missing: return "the file is gone"
        }
    }

    private func peerName(_ id: String) -> String {
        peers.first(where: { $0.id == id })?.name ?? "a computer you paired"
    }

    private func insertRow(_ row: TransferRow) {
        transfers.insert(row, at: 0)
        if transfers.count > Self.transferLimit { transfers.removeLast(transfers.count - Self.transferLimit) }
    }

    private func loadWaitingFromMemory() {
        guard let engine else { return }
        do {
            for item in try engine.waiting() where !transfers.contains(where: { $0.sendId == item.id }) {
                let state: TransferState
                switch item.state {
                case .waiting: state = .waiting
                case .blocked(let reason): state = .blocked(Self.blockWords(reason))
                case .sending: state = .sending(0, 0)
                }
                insertRow(TransferRow(sendId: item.id, peerName: peerName(item.to), label: item.names.isEmpty ? "Earlier send" : item.names.joined(separator: ", "), state: state))
            }
        } catch {
            engineError = "Nearby couldn't read your waiting items: \(Self.describe(error))"
        }
    }

    /// Ids of sends the engine is still holding. Used by tests.
    func waitingIds() -> [String] { ((try? engine?.waiting()) ?? []).map(\.id) }

    private func label(for paths: [String]) -> String {
        let names = paths.map { ($0 as NSString).lastPathComponent }
        guard let first = names.first else { return "Files" }
        return names.count > 1 ? "\(first) and \(names.count - 1) more" : first
    }

    /// Adds the row for a send the engine accepted, or fills in the row an early event already made.
    private func registerSend(id: String, peerId: String, label: String) {
        waitingRevision += 1
        scheduleWaitingRefresh()
        let name = peerName(peerId)
        if let i = transfers.firstIndex(where: { $0.sendId == id }) {
            transfers[i].label = label
            transfers[i].peerName = name
        } else {
            let reachable = peers.first(where: { $0.id == peerId })?.reachable ?? false
            insertRow(TransferRow(sendId: id, peerName: name, label: label, state: reachable ? .sending(0, 0) : .waiting))
        }
    }

    /// Sends files or folders. Returns false (and shows a message) if the engine refused.
    @discardableResult
    func send(paths: [String], to peerId: String) async -> Bool {
        guard let engine, !paths.isEmpty, !isSubmitting else { return false }
        isSubmitting = true
        defer { isSubmitting = false }
        dropHint = nil
        let outcome: Result<String, Error> = await Task.detached { Result { try engine.sendPaths(to: peerId, paths: paths) } }.value
        switch outcome {
        case .success(let id):
            registerSend(id: id, peerId: peerId, label: label(for: paths))
            return true
        case .failure(let error):
            engineError = "Couldn't send: \(Self.describe(error))"
            return false
        }
    }

    /// Sends text. Returns true only when the engine accepted it. The row never shows the text.
    @discardableResult
    func sendText(_ text: String, to peerId: String) async -> Bool {
        guard let engine, !text.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty, !isSubmitting else { return false }
        isSubmitting = true
        defer { isSubmitting = false }
        let outcome: Result<String, Error> = await Task.detached { Result { try engine.sendText(to: peerId, text: text) } }.value
        switch outcome {
        case .success(let id):
            registerSend(id: id, peerId: peerId, label: "Text")
            addText(TextNote(sent: true, computer: computerName(peerId), text: text))
            return true
        case .failure(let error):
            engineError = "Couldn't send: \(Self.describe(error))"
            return false
        }
    }

    /// Sends whatever text is on the clipboard. Only ever runs from the button.
    @discardableResult
    func sendClipboard(to peerId: String) async -> Bool {
        guard let text = pasteboard.string(forType: .string), !text.isEmpty else {
            engineError = "Nothing to send. Copy some text first."
            return false
        }
        return await sendText(text, to: peerId)
    }

    /// A drop arrived but no computer is chosen: send nothing and say why.
    func dropWithoutComputer() { dropHint = "Choose a computer first" }

    func cancelTransfer(_ sendId: String) {
        Task { await cancelWaiting(sendId) }
    }

    /// Updates the row for an id, making an "Earlier send" row if this run doesn't know it.
    private func update(_ sendId: String, peerId: String? = nil, _ change: (inout TransferRow) -> Void) {
        guard !cancelledIds.contains(sendId) else { return }
        if let i = transfers.firstIndex(where: { $0.sendId == sendId }) {
            change(&transfers[i])
        } else {
            var row = TransferRow(sendId: sendId, peerName: peerId.map(peerName) ?? "a computer you paired",
                                  label: "Earlier send", state: .waiting)
            change(&row)
            insertRow(row)
        }
    }

    func handle(_ event: Event) {
        waitingRevision += 1
        scheduleWaitingRefresh()
        switch event {
        case .peersChanged: loadPeersFromMemory()
        case .pairingFinished(let peer):
            if pairingCode != nil || showingPair { finishPairing(peerId: peer) } else { loadPeersFromMemory() }
        case .pairingEnded(let reason):
            lastPairingEnd = reason
            if pairingCode != nil {
                pairingCode = nil
                pairingMessage = "The code stopped working: \(reason)"
            }
        case .progress(let id, let done, let total):
            // A late progress event never reopens a finished row.
            update(id) { row in
                switch row.state {
                case .sending, .waiting: row.state = .sending(done, total)
                default: break
                }
            }
        case .sent(let id, let peer):
            cancelledIds.remove(id)
            waitingRows.removeAll { $0.id == id }
            update(id, peerId: peer) { $0.state = .sent }
        case .failed(let id, let reason): update(id) { if $0.state != .sent { $0.state = .failed(reason) } }
        case .blocked(let id, let reason): update(id) { if $0.state != .sent { $0.state = .blocked(Self.blockWords(reason)) } }
        case .expired(let id): update(id) { if $0.state != .sent { $0.state = .expired } }
        case .skipped(let id, let paths):
            skipped = paths
            let names = paths.map { ($0 as NSString).lastPathComponent }.joined(separator: ", ")
            update(id) { $0.note = "Left out: \(names)" }
        case .itemsReceived(let from, let paths):
            let name = computerName(from)
            let notice = arrivalNotice(from: name, paths: paths)
            addArrival(Arrival(computer: name, body: notice.body, paths: paths))
            poster(notice.title, notice.body, paths)
        case .textReceived(let from, let text):
            let name = computerName(from)
            pasteboard.clearContents()
            // Nothing else keeps the text, so say so plainly rather than claim a copy.
            let copied = pasteboard.setString(text, forType: .string)
            addText(TextNote(sent: false, computer: name, text: text))
            let failure = "Text arrived but couldn't be copied. Open Nearby to read it."
            addArrival(Arrival(computer: name, body: copied ? "Text copied to the clipboard" : failure, paths: []))
            poster("From \(name)", copied ? "Text copied to your clipboard" : failure, [])
        default: break
        }
    }

    private func computerName(_ id: String) -> String {
        peers.first(where: { $0.id == id })?.name ?? "another computer"
    }

    private func addArrival(_ arrival: Arrival) {
        arrivals.insert(arrival, at: 0)
        if arrivals.count > Self.arrivalLimit { arrivals.removeLast(arrivals.count - Self.arrivalLimit) }
    }
}
