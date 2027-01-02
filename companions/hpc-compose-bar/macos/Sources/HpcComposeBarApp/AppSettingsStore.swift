import Foundation
import HpcComposeBarCore
import Observation
import ServiceManagement

enum MenuBarIconStyle: String, CaseIterable, Identifiable {
    case chip
    case pet

    var id: String { rawValue }

    var title: String {
        switch self {
        case .chip: return "GPU waveform"
        case .pet: return "Batch the lynx"
        }
    }
}

enum BarDefaults {
    /// In-popover companion pet (on by default).
    static let petEnabled = "hpcComposeBar.petEnabled"
    /// Fleet summary strip under the header (on by default, independent of
    /// the pet).
    static let fleetSummary = "hpcComposeBar.fleetSummary"
    /// Project folder last seen for each cluster session
    /// (`ClusterSessionSnapshot.id`), so a sign-in started while no job is
    /// listed still runs where the project's settings profile resolves.
    static let knownProjectRoots = "hpcComposeBar.knownProjectRoots"
    /// Menu bar icon style, a `MenuBarIconStyle` raw value.
    static let menuBarIcon = "hpcComposeBar.menuBarIcon"
    /// Only urgent alerts play a sound (on by default).
    static let soundForUrgentOnly = "hpcComposeBar.soundForUrgentOnly"
    static let acknowledgedTransitions = "hpcComposeBar.acknowledgedTransitions"
    static let announcedTransitions = "hpcComposeBar.announcedTransitions"
    /// Keys remembered per list: the transitions whose toast was
    /// acknowledged, and the released alerts (or, for a snapshot without
    /// them, the transitions) whose banner was announced. snapshot.json
    /// keeps at most 8 job transitions, 8 session transitions, and 8
    /// released alerts for 10 minutes, so this comfortably covers every
    /// live one.
    static let rememberedKeys = 64
}

/// Focused `@Observable` store owning popover visibility, Reduce Motion / LPM
/// state, notification authorization, login-item status, CLI tool info, and
/// user preferences. Changes here (e.g. loading `toolInfo` in Settings) never
/// invalidate job cards or search fields.
@Observable
@MainActor
final class AppSettingsStore {
    var isPopoverShown = false
    var motionAllowed = true
    var notificationsDenied = false
    var launchAtLogin = LaunchAtLogin.unavailable
    /// What the Settings window shows about the tools behind the app.
    var toolInfo = ToolInfo()
    /// Why a settings file could not be opened.
    var settingsError: String?
    /// The line of GPU and power totals; on by default.
    var showFleetSummary: Bool {
        didSet {
            if persistFleetSummary, showFleetSummary != oldValue {
                defaults.set(showFleetSummary, forKey: BarDefaults.fleetSummary)
            }
        }
    }

    @ObservationIgnored
    private let defaults: UserDefaults
    @ObservationIgnored
    private let persistFleetSummary: Bool

    init(defaults: UserDefaults, persistFleetSummary: Bool, showFleetSummary: Bool, motionAllowed: Bool) {
        self.defaults = defaults
        self.persistFleetSummary = persistFleetSummary
        self.showFleetSummary = showFleetSummary
        self.motionAllowed = motionAllowed
    }
}

/// Whether macOS starts the app at login (`SMAppService`, macOS 13 and later;
/// the app itself needs macOS 14).
struct LaunchAtLogin: Equatable {
    var isEnabled = false
    /// Only a packaged app can be a login item, not a bare executable from
    /// `.build/`.
    var canChange = false
    /// Why the toggle is off or cannot be used.
    var note: String?

    static let unavailable = LaunchAtLogin(note: "Available in the packaged app (scripts/bundle-app.sh).")

    static var current: LaunchAtLogin {
        guard Bundle.main.bundleURL.pathExtension == "app", Bundle.main.bundleIdentifier != nil else {
            return .unavailable
        }
        switch SMAppService.mainApp.status {
        case .enabled: return LaunchAtLogin(isEnabled: true, canChange: true)
        case .requiresApproval:
            return LaunchAtLogin(
                isEnabled: true,
                canChange: true,
                note: "Waiting for your approval in System Settings › General › Login Items."
            )
        case .notRegistered, .notFound: return LaunchAtLogin(canChange: true)
        @unknown default: return LaunchAtLogin(canChange: true)
        }
    }
}

/// The two command line tools behind the app, and their settings.
struct ToolInfo: Equatable {
    var config: EffectiveConfig?
    var configError: String?
    var barPath: String?
    var barVersion: String?
    var hpcComposePath: String?
    var hpcComposeVersion: String?
}
