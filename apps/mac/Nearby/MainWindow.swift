import SwiftUI
import AppKit

struct MainWindow: View {
    @Bindable var model: EngineModel
    var compact = true
    @Environment(\.dismiss) private var dismiss
    @Environment(\.openWindow) private var openWindow
    @State private var dropHover = false
    @State private var forgetting: PeerStatus?

    var body: some View {
        VStack(alignment: .leading, spacing: 12) {
            HStack {
                Label { Text("nearby").font(.title2.bold()) } icon: { Image(systemName: "arrow.left.arrow.right").foregroundStyle(Theme.accent) }
                Spacer()
                if compact { Button("Open main window") { dismiss(); openWindow(id: "main") } }
                Menu {
                    Button("Connection help") { model.screen = .diagnose }
                    Button("Quit Nearby") { model.quit() }
                } label: { Image(systemName: "ellipsis.circle") }.accessibilityLabel("App actions")
            }
            if !model.needsFirstRun {
                HStack(spacing: 4) {
                    nav("Send", .main)
                    nav("Transfers", .waiting)
                    nav("Devices", .devices)
                    nav("Settings", .settings)
                }
            }
            if let error = model.engineError {
                HStack(alignment: .top) {
                    Text(verbatim: error).font(.callout).foregroundStyle(.red)
                        .textSelection(.enabled).fixedSize(horizontal: false, vertical: true)
                        .accessibilityLabel("Error: \(error)")
                    Spacer()
                    Button { model.dismissError() } label: { Image(systemName: "xmark") }
                        .buttonStyle(.plain).accessibilityLabel("Dismiss error")
                }.card()
            }
            ScrollView {
                VStack(alignment: .leading, spacing: 14) {
                    if model.needsFirstRun {
                        FirstRunView(model: model)
                    } else if model.showingPair {
                        PairView(model: model)
                    } else {
                        switch model.screen {
                        case .settings: SettingsView(model: model)
                        case .activity: ActivityView(model: model)
                        case .waiting: WaitingView(model: model)
                        case .diagnose: DiagnoseView(model: model)
                        case .devices: devices
                        case .main: sendView
                        }
                    }
                }.frame(maxWidth: .infinity, alignment: .leading).padding(.trailing, 4)
            }
            .frame(minHeight: compact ? 420 : 350, maxHeight: compact ? 550 : .infinity)
            Text(verbatim: "\(model.thisComputerName) · Nearby \(Bundle.main.infoDictionary?["CFBundleShortVersionString"] as? String ?? "") · \(LaunchAtLogin.statusWords). Keeps running when you close this; click it in the Dock to come back.")
                .font(.caption2).foregroundStyle(.secondary).lineLimit(2)
        }
        .padding(18)
        .frame(minWidth: compact ? 400 : 500, idealWidth: compact ? 400 : 760, maxWidth: compact ? 400 : .infinity)
        .frame(maxHeight: compact ? min(700, NSScreen.main?.visibleFrame.height ?? 700) : .infinity)
        .background(Theme.paper)
        .tint(Theme.accent)
        .overlay {
            if dropHover {
                RoundedRectangle(cornerRadius: 10).strokeBorder(Color.accentColor, style: StrokeStyle(lineWidth: 3, dash: [6]))
                    .allowsHitTesting(false)
            }
        }
        .dropDestination(for: URL.self) { urls, _ in
            let paths = urls.filter(\.isFileURL).map(\.path)
            guard !paths.isEmpty, !model.isSubmitting else { return false }
            model.stage(paths)
            return true
        } isTargeted: { dropHover = $0 }
        .onAppear { model.refresh() }
        .confirmationDialog(forgetting.map { "Forget \($0.name)? You'll need to pair again." } ?? "",
            isPresented: Binding(get: { forgetting != nil }, set: { if !$0 { forgetting = nil } }), titleVisibility: .visible) {
            Button("Forget", role: .destructive) {
                if let peer = forgetting { Task { await model.forget(peer.id) } }
                forgetting = nil
            }
            Button("Cancel", role: .cancel) { forgetting = nil }
        }
    }

    private func nav(_ title: String, _ screen: EngineModel.Screen) -> some View {
        Button { model.closePair(); model.screen = screen } label: {
            Text(title).font(.callout.weight(.semibold)).frame(maxWidth: .infinity).padding(.vertical, 6)
                .foregroundStyle(model.screen == screen ? Theme.accent : Color.secondary)
                .background(model.screen == screen ? Theme.selected : Color.clear, in: RoundedRectangle(cornerRadius: 8))
                .contentShape(Rectangle())
        }
            .buttonStyle(.plain)
            .accessibilityAddTraits(model.screen == screen ? .isSelected : [])
    }

    private var devices: some View {
        VStack(alignment: .leading, spacing: 12) {
            ScreenTitle("Your computers")
            if model.peers.isEmpty { Text("Open Nearby on both computers, then pair them once.") }
            ForEach(model.peers, id: \.id) { peer in
                VStack(alignment: .leading, spacing: 8) {
                    Label { Text(verbatim: peer.name).font(.headline).lineLimit(1).truncationMode(.middle) } icon: { Image(systemName: "desktopcomputer").foregroundStyle(Theme.accent) }
                    StatusLine(reachable: peer.reachable)
                    if !peer.reachable {
                        Text("Sends wait for up to 7 days and start when it is back.").font(.caption).foregroundStyle(.secondary)
                    }
                    HStack {
                        Button("Send here") { model.selectedPeerId = peer.id; model.screen = .main }
                        Button("Check connection") { model.checkConnection(peer.id) }
                        Spacer()
                        Button("Forget…", role: .destructive) { forgetting = peer }
                    }.controlSize(.small)
                }.card()
            }
            Button("Pair a computer") { model.openPair() }
            if let own = model.listenAddress() {
                Text(verbatim: "This Mac's address: \(own)").font(.caption).foregroundStyle(.secondary).textSelection(.enabled)
            }
            if model.showFileVaultWarning {
                Text("FileVault looks to be off. Files on this Mac aren't encrypted at rest.").font(.callout).foregroundStyle(.orange)
            }
        }
    }

    private var sendView: some View {
        VStack(alignment: .leading, spacing: 14) {
            VStack(alignment: .leading, spacing: 2) {
                Text("A LITTLE CLOSER").font(.caption2.weight(.bold)).kerning(2).foregroundStyle(Theme.accent)
                ScreenTitle("Send something over.")
                Text("Files, folders, or a quick thought.").font(.callout).foregroundStyle(.secondary)
            }
            if let name = model.pairedWithName {
                Label("Paired with \(name)", systemImage: "checkmark.circle.fill").font(.callout).foregroundStyle(Theme.accent)
            }
            if model.peers.isEmpty {
                Text("Pair a computer to start sending. You can choose files now and send them after pairing.")
                Button("Pair a computer") { model.openPair() }
            } else {
                VStack(alignment: .leading, spacing: 6) {
                Picker("Send to", selection: Binding(get: { model.selectedPeerId ?? "" }, set: { model.selectedPeerId = $0.isEmpty ? nil : $0 })) {
                    Text("Choose a computer").tag("")
                    ForEach(model.peers, id: \.id) { Text(verbatim: $0.name).tag($0.id) }
                }
                if let peer = model.peers.first(where: { $0.id == model.selectedPeerId }) {
                    StatusLine(reachable: peer.reachable)
                    if !peer.reachable {
                        HStack(alignment: .top) {
                            Text("Sends wait here, start when it is back, and expire after 7 days.")
                                .font(.caption).foregroundStyle(Theme.warn).fixedSize(horizontal: false, vertical: true)
                            Spacer()
                            Button("Check connection") { model.checkConnection(peer.id) }.controlSize(.small)
                        }.padding(8).background(Theme.warnFill, in: RoundedRectangle(cornerRadius: 8))
                    }
                }
                }.card()
            }
            VStack(alignment: .leading, spacing: 10) {
                Text("Files & folders").font(.headline)
                Button("Choose files or folders…") { chooseFiles() }.disabled(model.isSubmitting)
                Text(compact ? "To drag files in, open the main window. Review your selection before sending." : "Or drop them anywhere in this window. Review your selection before sending.")
                    .font(.caption).foregroundStyle(.secondary).fixedSize(horizontal: false, vertical: true)
                ForEach(model.stagedPaths, id: \.self) { path in
                    HStack {
                        Text(verbatim: (path as NSString).lastPathComponent).lineLimit(2).truncationMode(.middle)
                        Spacer()
                        Button { model.stagedPaths.removeAll { $0 == path } } label: { Image(systemName: "xmark.circle") }
                            .accessibilityLabel("Remove \((path as NSString).lastPathComponent)").disabled(model.isSubmitting)
                    }
                }
                Button(sendTitle) { Task { await model.sendStaged() } }
                    .buttonStyle(.borderedProminent).controlSize(.large)
                    .disabled(model.selectedPeerId == nil || model.stagedPaths.isEmpty || model.isSubmitting)
                if model.selectedPeerId == nil { Text("Choose a computer before sending.").font(.caption) }
            }.card()
            DisclosureGroup("Text & clipboard") {
                TextEditor(text: $model.textDraft).frame(height: 80).accessibilityLabel("Text to send")
                HStack {
                    Button("Send text") {
                        guard let peer = model.selectedPeerId else { return }
                        let submitted = model.textDraft
                        Task { if await model.sendText(submitted, to: peer), model.textDraft == submitted { model.textDraft = "" } }
                    }.disabled(model.selectedPeerId == nil || model.textDraft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty || model.isSubmitting)
                    Button("Send copied text") {
                        guard let peer = model.selectedPeerId else { return }
                        Task { await model.sendClipboard(to: peer) }
                    }.disabled(model.selectedPeerId == nil || model.isSubmitting)
                }
                Text("Received text goes to the other computer's clipboard and is also listed in Nearby there.").font(.caption).foregroundStyle(.secondary)
            }.card()
            if !model.texts.isEmpty { textList }
            if !model.transfers.isEmpty { Divider(); transferList }
            if !model.arrivals.isEmpty { Divider(); arrivalList }
        }
    }

    private var sendTitle: String {
        if model.isSubmitting { return "Submitting…" }
        guard let peer = model.peers.first(where: { $0.id == model.selectedPeerId }) else { return "Send files" }
        return "\(peer.reachable ? "Send to" : "Queue for") \(peer.name)"
    }

    private func chooseFiles() {
        if compact { dismiss() }
        FilePicker.shared.choose { [model] paths in
            model.stage(paths)
            openWindow(id: "main")
        }
    }

    private var transferList: some View {
        VStack(alignment: .leading, spacing: 10) {
            HStack { Text("Recent transfers").font(.headline); Spacer(); Button("View all") { model.screen = .waiting } }
            ForEach(model.transfers) { row in
                VStack(alignment: .leading, spacing: 4) {
                    Text(verbatim: row.label).font(.callout.bold()).lineLimit(2).truncationMode(.middle)
                    Text(verbatim: row.peerName).font(.caption).foregroundStyle(.secondary)
                    if case .sending(let done, let total) = row.state, total > 0 {
                        ProgressView(value: Double(min(done, total)), total: Double(total)).accessibilityLabel("Transfer progress")
                    }
                    HStack {
                        Text(verbatim: row.statusWords).font(.caption)
                        if row.canCancel {
                            Button(model.cancellingIds.contains(row.sendId) ? "Cancelling…" : "Cancel") { model.cancelTransfer(row.sendId) }
                                .disabled(model.cancellingIds.contains(row.sendId)).controlSize(.small)
                        }
                        if case .blocked = row.state {
                            Button("Review in Transfers") { model.screen = .waiting }.controlSize(.small)
                        }
                    }
                    if let note = row.note { Text(verbatim: note).font(.caption).foregroundStyle(.secondary) }
                }
            }
        }
    }

    /// Every text that went out or came in, readable and copyable after the clipboard moved on.
    private var textList: some View {
        VStack(alignment: .leading, spacing: 10) {
            Text("Text messages").font(.headline)
            ForEach(model.texts) { note in
                VStack(alignment: .leading, spacing: 6) {
                    HStack {
                        Text(verbatim: note.heading).font(.caption.weight(.semibold)).foregroundStyle(note.sent ? Color.secondary : Theme.accent)
                        Spacer()
                        Text(note.when, style: .time).font(.caption).foregroundStyle(.secondary)
                    }
                    ScrollView {
                        Text(verbatim: note.text).font(.callout).textSelection(.enabled)
                            .frame(maxWidth: .infinity, alignment: .leading)
                    }.frame(maxHeight: 120)
                    HStack {
                        Button("Copy") { model.copyText(note.id) }.controlSize(.small)
                            .accessibilityLabel("Copy text \(note.heading)")
                        Button("Remove") { model.removeText(note.id) }.controlSize(.small)
                    }
                }.card()
            }
            Text("Kept only while Nearby is running. Never saved to disk.").font(.caption).foregroundStyle(.secondary)
        }
    }

    private var arrivalList: some View {
        VStack(alignment: .leading, spacing: 8) {
            Text("Received").font(.headline)
            ForEach(model.arrivals) { arrival in
                HStack {
                    Text(verbatim: arrival.summary).font(.callout).lineLimit(2).truncationMode(.middle)
                    Spacer()
                    if !arrival.paths.isEmpty {
                        Button("Show in Folder") { Notifications.revealInFinder(arrival.paths) }.controlSize(.small)
                    }
                }
            }
        }
    }
}

extension TransferRow {
    var canCancel: Bool {
        switch state { case .waiting, .sending, .blocked: true; default: false }
    }
}
