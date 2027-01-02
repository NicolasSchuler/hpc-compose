import CoreGraphics
import Foundation

/// Centralized typography scale for the macOS menu-bar companion so every
/// popover, card, and settings view shares consistent point sizes.
public enum DesignTypography {
    public static let microGlyph: CGFloat = 8.5
    public static let caption: CGFloat = 10
    public static let footnote: CGFloat = 10.5
    public static let callout: CGFloat = 11
    public static let subhead: CGFloat = 11.5
    public static let body: CGFloat = 12
    public static let emptyTitle: CGFloat = 12.5
    public static let cardTitle: CGFloat = 13
    public static let popoverTitle: CGFloat = 13.5
    public static let tallyValue: CGFloat = 14
    public static let emptySymbol: CGFloat = 18
}

/// Centralized corner radius scale for surfaces, rows, badges, and controls.
public enum DesignRadii {
    public static let nodeCell: CGFloat = 1.5
    public static let badge: CGFloat = 4
    public static let control: CGFloat = 6
    public static let searchField: CGFloat = 7
    public static let row: CGFloat = 8
    public static let insetSection: CGFloat = 10
    public static let card: CGFloat = 12
    public static let arrayGroup: CGFloat = 14
}

/// Centralized subprocess timeouts, polling floors, debounce windows, and UI
/// animation timings shared across the macOS menu-bar companion.
public enum BarTimings {
    /// Subprocess kill timeout for `hpc-compose-bar poll` (above Rust's 35 s poll budget).
    public static let pollTimeoutSeconds: TimeInterval = 45
    /// Subprocess timeout for interactive hand-offs, config reads, ack/snooze, and `osascript`.
    public static let actionTimeoutSeconds: TimeInterval = 10
    /// Subprocess timeout for loading example data via `poll --demo`.
    public static let exampleLoadTimeoutSeconds: TimeInterval = 15

    /// Minimum automatic background poll interval under normal power.
    public static let defaultPollIntervalSeconds: UInt64 = 30
    /// Minimum automatic background poll interval under macOS Low Power Mode.
    public static let lowPowerPollIntervalSeconds: UInt64 = 120
    /// Ignore banners older than 15 minutes so stale cached snapshots never replay on launch.
    public static let maxBannerAgeSeconds: UInt64 = 15 * 60
    /// Minimum snapshot age before opening the popover triggers a refresh poll.
    public static let popoverOpenPollStaleThresholdSeconds: UInt64 = 5
    /// Upper clamp for cancellable wakeup timers (`Task.sleep`).
    public static let maxTimerClampSeconds: UInt64 = 365 * 86_400

    /// Debounce delay for local project FSEvents before triggering a non-manual poll.
    public static let localWatchDebounceMilliseconds: Int = 750
    /// Auto-dismissal lifetime for non-urgent toasts while the popover is open.
    public static let toastAutoDismissSeconds: Int = 6
    /// Highlight duration for services that just became ready.
    public static let freshlyReadyGlowSeconds: Int = 2
    /// Fade-out duration for the freshly-ready highlight.
    public static let freshlyReadyFadeDuration: Double = 0.6

    /// Minimum interval between one-shot menu-bar pet blinks.
    public static let blinkCooldownSeconds: TimeInterval = 10
    /// Per-frame dwell during a one-shot menu-bar pet blink.
    public static let blinkFrameMilliseconds: Int = 30
    /// Frame cadence for multi-frame in-popover pet animations.
    public static let petFrameIntervalSeconds: Double = 0.6
    /// Rise dwell of the pet celebration hop.
    public static let petHopRiseMilliseconds: Int = 180
    /// Settle dwell of the pet celebration hop.
    public static let petHopSettleMilliseconds: Int = 420
    /// Live clock refresh interval for relative timestamps while the popover is open.
    public static let liveClockIntervalSeconds: Double = 1
    /// Opacity pulse cycle half-period for the live freshness dot.
    public static let pulseDurationSeconds: Double = 1
}
