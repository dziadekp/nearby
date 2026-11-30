import Foundation

struct PendingShare: Identifiable, Equatable {
    /// The request file's name.
    var id: String
    var fileURL: URL
    var paths: [String]
    /// File names that were in the request but are gone now.
    var missing: [String]
}

/// Reads the requests the Share menu left in the App Group folder.
final class ShareInbox {
    static let maxRequestBytes = 1_000_000
    let folder: URL
    /// Plain-words notes from the last `pending()`: requests that were unreadable or empty (by file name only).
    private(set) var problems: [String] = []
    /// File names, from the last `pending()`, that could not be found.
    private(set) var missing: [String] = []

    init(folder: URL) { self.folder = folder }

    func pending() -> [PendingShare] {
        problems = []
        missing = []
        let fm = FileManager.default
        let files = ((try? fm.contentsOfDirectory(at: folder, includingPropertiesForKeys: nil)) ?? [])
            .filter { $0.pathExtension == "json" }
            .sorted { $0.lastPathComponent < $1.lastPathComponent }
        var result: [PendingShare] = []
        for file in files {
            let name = file.lastPathComponent
            let values = try? file.resourceValues(forKeys: [.isSymbolicLinkKey, .fileSizeKey])
            if values?.isSymbolicLink == true || (values?.fileSize ?? 0) > Self.maxRequestBytes {
                problems.append("A request (\(name)) was ignored because it wasn't a normal file.")
                try? fm.removeItem(at: file)
                continue
            }
            guard let data = try? Data(contentsOf: file),
                  let request = try? ShareRequest.decoder().decode(ShareRequest.self, from: data) else {
                problems.append("A request (\(name)) couldn't be read and was thrown away.")
                try? fm.removeItem(at: file)
                continue
            }
            var paths: [String] = []
            var gone: [String] = []
            for item in request.items {
                if let path = Self.resolve(item) { paths.append(path) }
                else { gone.append((item.path as NSString).lastPathComponent) }
            }
            if paths.isEmpty {
                problems.append("A request (\(name)) had nothing left to send, so it was cleared.")
                missing += gone
                try? fm.removeItem(at: file)
                continue
            }
            missing += gone
            result.append(PendingShare(id: name, fileURL: file, paths: paths, missing: gone))
        }
        return result
    }

    /// The bookmark follows a file that was renamed in between; the plain path is the fallback.
    private static func resolve(_ item: ShareItem) -> String? {
        let fm = FileManager.default
        if let data = item.bookmark {
            var stale = false
            if let url = try? URL(resolvingBookmarkData: data, options: [], relativeTo: nil, bookmarkDataIsStale: &stale),
               fm.fileExists(atPath: url.path) { return url.path }
        }
        return fm.fileExists(atPath: item.path) ? item.path : nil
    }

    /// Removes the request. Call only after the engine accepted the send (or the person said don't send).
    func complete(_ share: PendingShare) {
        try? FileManager.default.removeItem(at: share.fileURL)
    }
}
