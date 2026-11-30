import SwiftUI
import AppKit

/// "Send <files> to which computer?" Shown in a small window because the menu bar panel
/// can't be opened from code.
struct ShareChooserView: View {
    let model: EngineModel
    let close: () -> Void

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            if model.pendingShare != nil {
                Text("Send \(model.shareLabel) to which computer?").font(.headline)
                if model.peers.isEmpty {
                    Text("You haven't paired any computers yet. Open Nearby from the Dock to add one.")
                        .foregroundStyle(.secondary)
                }
                ForEach(model.peers, id: \.id) { peer in
                    Button(peer.reachable ? peer.name : "\(peer.name) (not reachable, will wait)") {
                        Task { await model.chooseShare(peerId: peer.id); refresh() }
                    }.disabled(model.isSubmitting)
                }
                Button("Don't send") { model.declineShare(); refresh() }
                if let error = model.engineError {
                    Text(verbatim: error).font(.callout).foregroundStyle(.red).fixedSize(horizontal: false, vertical: true)
                }
            }
            ForEach(model.shareNotices, id: \.self) { Text($0).font(.callout).foregroundStyle(.secondary) }
            if model.pendingShare == nil {
                Button("OK") { model.dismissShareNotices(); close() }
            }
        }
        .padding(16)
        .frame(width: 340)
    }

    private func refresh() {
        if !model.shareNeedsAttention { close() }
    }
}

@MainActor
final class ShareChooserController {
    private var panel: NSPanel?

    func show(model: EngineModel) {
        guard model.shareNeedsAttention else { return }
        if panel == nil {
            let p = NSPanel(contentRect: NSRect(x: 0, y: 0, width: 360, height: 200),
                            styleMask: [.titled, .closable, .utilityWindow], backing: .buffered, defer: false)
            p.title = "Nearby"
            p.isReleasedWhenClosed = false
            p.level = .floating
            p.contentView = NSHostingView(rootView: ShareChooserView(model: model, close: { [weak self] in self?.panel?.close() }))
            panel = p
        }
        panel?.center()
        panel?.makeKeyAndOrderFront(nil)
        NSApp.activate(ignoringOtherApps: true)
    }
}
