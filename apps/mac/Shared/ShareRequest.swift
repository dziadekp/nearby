import Foundation

/// The one place the team id and App Group name live. The extension entitlement resolves
/// `$(TeamIdentifierPrefix)com.nalepalabs.nearby` to the same string.
enum ShareGroup {
    static let teamID = "FAV2N7R5TW"
    static let identifier = "\(teamID).com.nalepalabs.nearby"

    /// The folder the Share menu drops requests into. Created if it is missing.
    static func folder() -> URL? {
        let fm = FileManager.default
        let url = fm.containerURL(forSecurityApplicationGroupIdentifier: identifier)
            ?? fm.homeDirectoryForCurrentUser.appendingPathComponent("Library/Group Containers/\(identifier)", isDirectory: true)
        do {
            try fm.createDirectory(at: url, withIntermediateDirectories: true)
            return url
        } catch {
            return nil
        }
    }
}

struct ShareItem: Codable, Equatable {
    var path: String
    var bookmark: Data?
}

struct ShareRequest: Codable, Equatable {
    var version: Int
    var created: Date
    var items: [ShareItem]

    static func encoder() -> JSONEncoder {
        let e = JSONEncoder()
        e.dateEncodingStrategy = .iso8601
        return e
    }

    static func decoder() -> JSONDecoder {
        let d = JSONDecoder()
        d.dateDecodingStrategy = .iso8601
        return d
    }

    /// Writes `<folder>/<uuid>.json` in one atomic step, so a half-written file is never read.
    @discardableResult
    func write(to folder: URL) throws -> URL {
        let url = folder.appendingPathComponent("\(UUID().uuidString).json")
        try Self.encoder().encode(self).write(to: url, options: .atomic)
        return url
    }
}
