import Foundation
import AppKit
import UserNotifications

/// Title and body for something that arrived. Names only, never folder paths.
func arrivalNotice(from: String, paths: [String]) -> (title: String, body: String) {
    let names = paths.map { ($0 as NSString).lastPathComponent }
    let body: String
    if let first = names.first {
        body = names.count > 1 ? "\(first) and \(names.count - 1) more" : first
    } else {
        body = "Something arrived"
    }
    return ("From \(from)", body)
}

/// Shows a notice: title, body, and the paths the "Show in Folder" action reveals.
typealias ArrivalPoster = @Sendable (_ title: String, _ body: String, _ paths: [String]) -> Void

enum Notifications {
    static let showCategory = "arrival-with-files"
    static let showAction = "show-in-folder"
    static let pathsKey = "paths"

    static func revealInFinder(_ paths: [String]) {
        let urls = paths.map { URL(fileURLWithPath: $0) }
        guard !urls.isEmpty else { return }
        NSWorkspace.shared.activateFileViewerSelecting(urls)
    }

    /// Ask permission and register the action. Denial is fine: the window still shows arrivals.
    static func setUp(delegate: UNUserNotificationCenterDelegate) {
        let center = UNUserNotificationCenter.current()
        center.delegate = delegate
        let show = UNNotificationAction(identifier: showAction, title: "Show in Folder", options: [.foreground])
        center.setNotificationCategories([
            UNNotificationCategory(identifier: showCategory, actions: [show], intentIdentifiers: [], options: [])
        ])
        center.requestAuthorization(options: [.alert, .sound]) { _, _ in }
    }

    /// The real poster. Only the running app uses it; tests pass their own.
    static let realPoster: ArrivalPoster = { title, body, paths in
        let content = UNMutableNotificationContent()
        content.title = title
        content.body = body
        if !paths.isEmpty {
            content.categoryIdentifier = showCategory
            content.userInfo = [pathsKey: paths]
        }
        let request = UNNotificationRequest(identifier: UUID().uuidString, content: content, trigger: nil)
        UNUserNotificationCenter.current().add(request) { _ in }
    }
}

final class NotificationDelegate: NSObject, UNUserNotificationCenterDelegate, @unchecked Sendable {
    func userNotificationCenter(_ center: UNUserNotificationCenter, didReceive response: UNNotificationResponse,
                                withCompletionHandler completionHandler: @escaping () -> Void) {
        // The action and a click on the notice itself both reveal; nothing is opened.
        let id = response.actionIdentifier
        if id == Notifications.showAction || id == UNNotificationDefaultActionIdentifier,
           let paths = response.notification.request.content.userInfo[Notifications.pathsKey] as? [String] {
            Notifications.revealInFinder(paths)
        }
        completionHandler()
    }

    func userNotificationCenter(_ center: UNUserNotificationCenter, willPresent notification: UNNotification,
                                withCompletionHandler completionHandler: @escaping (UNNotificationPresentationOptions) -> Void) {
        completionHandler([.banner])
    }
}
