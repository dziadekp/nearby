import SwiftUI
import AppKit

struct SettingsView: View {
    @Bindable var model: EngineModel
    @State private var folder = ""
    @State private var days = 365
    @State private var loaded = false
    @State private var message: String?
    @State private var saved = false

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            ScreenTitle("Settings")
            Text("Receive folder").font(.subheadline)
            HStack {
                Text(verbatim: folder).lineLimit(2).truncationMode(.middle).font(.callout)
                Spacer()
                Button("Change...") { chooseFolder() }
            }
            Text("Files already received stay where they are.").font(.caption).foregroundStyle(.secondary)
            Stepper(value: $days, in: 1...3650) { Text("Keep the log for \(days) days") }
            LaunchAtLoginControl()
            if let message {
                Text(verbatim: message).font(.callout).foregroundStyle(.red).fixedSize(horizontal: false, vertical: true)
            }
            if saved { Text("Saved.").font(.callout).foregroundStyle(.green) }
            HStack {
                Button("Save") { Task { await save() } }.disabled(!loaded)
                Button("Back") { model.screen = .main }
            }
        }
        .task {
            if let values = await model.loadSettings() {
                folder = values.receiveFolder
                days = Int(values.logRetentionDays)
                loaded = true
            }
        }
    }

    private func chooseFolder() {
        NSApp.activate()
        let panel = NSOpenPanel()
        panel.canChooseFiles = false
        panel.canChooseDirectories = true
        panel.canCreateDirectories = true
        panel.allowsMultipleSelection = false
        panel.begin { response in
            guard response == .OK, let url = panel.url else { return }
            Task { @MainActor in folder = url.path; saved = false }
        }
    }

    private func save() async {
        saved = false
        message = await model.saveSettings(receiveFolder: folder, keepLogDays: days)
        saved = message == nil
    }
}
