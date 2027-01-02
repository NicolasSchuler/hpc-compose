import AppKit
import HpcComposeBarCore
import SwiftUI

/// In the macOS 27 SDK `@State` names an attached macro whose implementation
/// ships only with Xcode, so Command Line Tools builds cannot expand it. This
/// alias selects SwiftUI's `State` property wrapper directly, which behaves
/// the same on every SDK.
typealias ViewState<Value> = SwiftUI.State<Value>

enum PopoverLayout {
    static let width: CGFloat = 380
    /// The tallest popover of an offscreen render, which has no screen.
    static let offscreenMaxHeight: CGFloat = 640
    /// The tallest popover on the current screen: most of it, but no more
    /// than a list anyone would scan.
    @MainActor static var screenMaxHeight: CGFloat {
        min((NSScreen.main?.visibleFrame.height ?? 900) * 0.8, 900)
    }
    static let headerHeight: CGFloat = 52
    static let errorHeight: CGFloat = 26
    static let minListHeight: CGFloat = 120
    /// Header metrics shared by the header row and its buttons.
    static let headerPadding: CGFloat = 14
    static let headerSpacing: CGFloat = 8
    static let headerButtonWidth: CGFloat = 28
    static let petButtonWidth: CGFloat = 32
}

struct Hairline: View {
    let pal: DesignPalette

    var body: some View {
        Rectangle()
            .fill(pal.borderHairline)
            .frame(height: 1)
    }
}

func compactAge(_ seconds: Int) -> String {
    shortAge(UInt64(max(0, seconds)))
}

/// Local wall-clock time of a Unix timestamp in the user's locale
/// (`14:02:11`, or `2:02:11 PM` on 12-hour clocks).
func clockTime(_ unix: UInt64) -> String {
    Date(timeIntervalSince1970: TimeInterval(unix)).formatted(date: .omitted, time: .standard)
}

/// Conditionally attaches a named accessibility action without requiring
/// combinatoric `if/else if` view ladders.
struct OptionalAccessibilityAction: ViewModifier {
    let enabled: Bool
    let title: String
    let action: () -> Void

    func body(content: Content) -> some View {
        if enabled {
            content.accessibilityAction(named: Text(title), action)
        } else {
            content
        }
    }
}
