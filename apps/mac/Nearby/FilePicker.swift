import AppKit

/// Owns file selection independently of the temporary MenuBarExtra window.
@MainActor
final class FilePicker {
    static let shared = FilePicker()
    private var isPresenting = false
    private var panel: NSOpenPanel?

    func choose(onSelection: @escaping @MainActor ([String]) -> Void) {
        guard !isPresenting else {
            panel?.makeKeyAndOrderFront(nil)
            NSApp.activate(ignoringOtherApps: true)
            return
        }
        isPresenting = true
        // Let the menu close before starting the panel's modal event loop.
        DispatchQueue.main.async { [self] in
            let picker = NSOpenPanel()
            panel = picker
            picker.title = "Choose files to send with Nearby"
            picker.prompt = "Add"
            picker.allowsMultipleSelection = true
            picker.canChooseFiles = true
            picker.canChooseDirectories = true
            picker.isReleasedWhenClosed = false
            defer {
                panel = nil
                isPresenting = false
            }
            NSApp.activate(ignoringOtherApps: true)
            picker.makeKeyAndOrderFront(nil)
            guard picker.runModal() == .OK else { return }
            let paths = picker.urls.filter(\.isFileURL).map(\.path)
            if !paths.isEmpty { onSelection(paths) }
        }
    }
}
