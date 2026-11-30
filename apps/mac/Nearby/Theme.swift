import SwiftUI
import AppKit

/// The look approved in docs/design/nearby-ui: warm paper, white cards, deep green actions, a
/// serif heading. Every color has a dark-mode partner, and status is always said in words too.
enum Theme {
    private static func dynamic(_ light: NSColor, _ dark: NSColor) -> Color {
        Color(nsColor: NSColor(name: nil) { $0.bestMatch(from: [.aqua, .darkAqua]) == .darkAqua ? dark : light })
    }
    private static func rgb(_ r: Int, _ g: Int, _ b: Int) -> NSColor {
        NSColor(srgbRed: CGFloat(r) / 255, green: CGFloat(g) / 255, blue: CGFloat(b) / 255, alpha: 1)
    }

    static let paper = dynamic(rgb(246, 247, 241), rgb(23, 33, 28))
    static let surface = dynamic(rgb(255, 255, 255), rgb(31, 44, 37))
    static let line = dynamic(rgb(217, 224, 214), rgb(61, 80, 68))
    static let accent = dynamic(rgb(35, 92, 70), rgb(159, 214, 180))
    static let selected = dynamic(rgb(228, 238, 225), rgb(44, 70, 54))
    static let warn = dynamic(rgb(138, 90, 0), rgb(240, 198, 116))
    static let warnFill = dynamic(rgb(251, 241, 217), rgb(61, 51, 25))

    static let title = Font.system(size: 26, weight: .semibold, design: .serif)
}

extension View {
    /// A white, bordered box that groups one job on the screen.
    func card() -> some View {
        padding(12)
            .frame(maxWidth: .infinity, alignment: .leading)
            .background(Theme.surface, in: RoundedRectangle(cornerRadius: 12))
            .overlay(RoundedRectangle(cornerRadius: 12).strokeBorder(Theme.line))
    }
}

/// "● Ready" or "○ Offline": a dot with its meaning beside it, never the color alone.
struct StatusLine: View {
    let reachable: Bool
    var body: some View {
        Label {
            Text(reachable ? "Ready · On your network" : "Offline")
        } icon: {
            Image(systemName: reachable ? "circle.fill" : "circle").font(.system(size: 8))
        }
        .font(.callout.weight(.medium))
        .foregroundStyle(reachable ? Theme.accent : Color.secondary)
    }
}

/// A screen's heading, the same on every screen.
struct ScreenTitle: View {
    let text: String
    init(_ text: String) { self.text = text }
    var body: some View {
        Text(verbatim: text).font(Theme.title).fixedSize(horizontal: false, vertical: true)
            .accessibilityAddTraits(.isHeader)
    }
}
