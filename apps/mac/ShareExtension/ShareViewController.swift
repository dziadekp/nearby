import Cocoa
import UniformTypeIdentifiers

/// Receives files from Finder's Share menu, leaves a request for the Nearby app, and finishes at once.
final class ShareViewController: NSViewController {
    override func loadView() { view = NSView(frame: NSRect(x: 0, y: 0, width: 1, height: 1)) }

    override func viewDidLoad() {
        super.viewDidLoad()
        let providers = (extensionContext?.inputItems as? [NSExtensionItem] ?? [])
            .flatMap { $0.attachments ?? [] }
            .filter { $0.hasItemConformingToTypeIdentifier(UTType.fileURL.identifier) }
        collect(providers) { [weak self] urls in
            self?.finish(urls)
        }
    }

    private func collect(_ providers: [NSItemProvider], done: @escaping ([URL]) -> Void) {
        let lock = NSLock()
        var urls: [URL] = []
        let group = DispatchGroup()
        for provider in providers {
            group.enter()
            provider.loadItem(forTypeIdentifier: UTType.fileURL.identifier, options: nil) { item, _ in
                var url: URL?
                if let u = item as? URL { url = u }
                else if let data = item as? Data { url = URL(dataRepresentation: data, relativeTo: nil) }
                if let url, url.isFileURL { lock.lock(); urls.append(url); lock.unlock() }
                group.leave()
            }
        }
        group.notify(queue: .main) { done(urls) }
    }

    private func finish(_ urls: [URL]) {
        if !urls.isEmpty, let folder = ShareGroup.folder() {
            let items = urls.map { ShareItem(path: $0.path, bookmark: try? $0.bookmarkData()) }
            let request = ShareRequest(version: 1, created: Date(), items: items)
            if (try? request.write(to: folder)) != nil, let open = URL(string: "nearby://drain") {
                NSWorkspace.shared.open(open)
            }
        }
        extensionContext?.completeRequest(returningItems: nil, completionHandler: nil)
    }
}
