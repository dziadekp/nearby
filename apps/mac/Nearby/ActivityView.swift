import SwiftUI

/// Words for one activity line. Kept apart from the view so they are easy to read.
enum ActivityWords {
    static func direction(_ d: ActivityDirection) -> String {
        switch d {
        case .sent: return "Sent to"
        case .received: return "Received from"
        case .problem: return "Problem"
        }
    }

    static func result(_ r: ActivityOutcome) -> String {
        switch r {
        case .succeeded: return "Done"
        case .failed: return "Failed"
        case .blocked: return "Stopped"
        }
    }

    static func size(_ bytes: UInt64) -> String {
        ByteCountFormatter.string(fromByteCount: Int64(min(bytes, UInt64(Int64.max))), countStyle: .file)
    }

    static func when(_ seconds: UInt64) -> String {
        Date(timeIntervalSince1970: TimeInterval(seconds)).formatted(date: .abbreviated, time: .shortened)
    }

    static func names(_ items: [String]) -> String {
        items.isEmpty ? "" : items.joined(separator: ", ")
    }
}

struct ActivityView: View {
    @Bindable var model: EngineModel

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            ScreenTitle("Activity")
            Text("The latest 100. Names and sizes only, never what was inside.").font(.caption).foregroundStyle(.secondary)
            if model.activityRows.isEmpty {
                Text("Nothing yet.").foregroundStyle(.secondary)
            } else {
                ScrollView {
                    VStack(alignment: .leading, spacing: 8) {
                        ForEach(Array(model.activityRows.enumerated()), id: \.offset) { _, row in
                            VStack(alignment: .leading, spacing: 1) {
                                Text(verbatim: ActivityWords.when(row.when)).font(.caption).foregroundStyle(.secondary)
                                Text(verbatim: "\(ActivityWords.direction(row.direction)) \(row.peerName)").font(.callout)
                                if !row.items.isEmpty {
                                    Text(verbatim: ActivityWords.names(row.items)).font(.callout).lineLimit(3).truncationMode(.middle)
                                }
                                HStack {
                                    if row.direction != .problem {
                                        Text(verbatim: ActivityWords.size(row.totalBytes)).font(.caption)
                                    }
                                    Text(verbatim: ActivityWords.result(row.result)).font(.caption)
                                        .foregroundStyle(row.result == .succeeded ? Color.green : Color.orange)
                                }
                                if !row.detail.isEmpty {
                                    Text(verbatim: row.detail).font(.caption).foregroundStyle(.secondary)
                                }
                            }
                        }
                    }
                }.frame(maxHeight: 360)
            }
            Button("Back") { model.screen = .main }
        }
        .task { await model.loadActivity() }
    }
}
