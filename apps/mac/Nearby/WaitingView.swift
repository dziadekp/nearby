import SwiftUI

struct WaitingView: View {
    @Bindable var model: EngineModel

    private func computer(_ id: String) -> String {
        model.peers.first(where: { $0.id == id })?.name ?? "a computer you paired"
    }

    private func age(_ created: UInt64) -> String {
        let date = Date(timeIntervalSince1970: TimeInterval(created))
        return "since " + date.formatted(.relative(presentation: .named))
    }

    private func words(_ item: WaitingItem) -> String {
        switch item.state {
        case .waiting: return "Waiting for \(computer(item.to))"
        case .sending: return model.transfers.first(where: { $0.sendId == item.id })?.statusWords ?? "Sending..."
        case .blocked(let reason): return "Stopped: \(EngineModel.blockWords(reason))"
        }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            ScreenTitle("Transfers")
            Button("View history") { model.screen = .activity }
            Text("Waiting sends expire after 7 days.").font(.caption).foregroundStyle(.secondary)
            if model.waitingRows.isEmpty {
                Text("Nothing is waiting.").foregroundStyle(.secondary)
            }
            ForEach(model.waitingRows, id: \.id) { item in
                VStack(alignment: .leading, spacing: 2) {
                    Text(verbatim: item.names.joined(separator: ", ")).font(.callout.bold())
                    Text("\(ActivityWords.size(item.totalBytes)) · \(item.names.count == 1 ? "1 item" : "\(item.names.count) items")").font(.caption)
                    Text("Expires \(Date(timeIntervalSince1970: TimeInterval(item.expires)).formatted())").font(.caption).foregroundStyle(.secondary)
                    HStack {
                        Text(verbatim: computer(item.to)).lineLimit(1).truncationMode(.tail)
                        Spacer()
                        Text(verbatim: age(item.created)).font(.caption).foregroundStyle(.secondary)
                    }
                    Text(verbatim: words(item)).font(.caption)
                    if let row = model.transfers.first(where: { $0.sendId == item.id }),
                       case .sending(let done, let total) = row.state, total > 0 {
                        ProgressView(value: Double(min(done, total)), total: Double(total)).accessibilityLabel("Transfer progress")
                    }
                    HStack {
                        if case .blocked = item.state {
                            Button(model.isSubmitting ? "Preparing…" : "Send latest version") { Task { await model.resendLatest(item.id) } }.controlSize(.small).disabled(model.isSubmitting)
                        }
                        Button(model.cancellingIds.contains(item.id) ? "Cancelling…" : "Cancel") { Task { await model.cancelWaiting(item.id) } }.controlSize(.small).disabled(model.cancellingIds.contains(item.id))
                    }
                }.card()
            }
            Button("Back") { model.screen = .main }
        }
        .task { await model.loadWaiting() }
    }
}
