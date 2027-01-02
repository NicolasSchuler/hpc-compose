import AppKit
import Foundation
import SwiftUI

/// Visual urgency axis matching `companions/hpc-compose-bar/src/snapshot.rs`.
public enum VisualAttention: String, Codable, Sendable, CaseIterable {
    case none
    case completed
    case healthy
    case progressing
    case degraded
    case actionRequired = "action_required"

    public var glyph: String {
        switch self {
        case .actionRequired: return "✗"
        case .degraded: return "▲"
        case .progressing: return "◐"
        case .healthy: return "●"
        case .completed: return "✓"
        case .none: return "·"
        }
    }

    public var hollowGlyph: String {
        switch self {
        case .actionRequired: return "✗"
        case .degraded: return "△"
        case .progressing, .healthy: return "○"
        case .completed: return "✓"
        case .none: return "·"
        }
    }
}

/// Observer transport freshness axis (orthogonal to `VisualAttention`).
public enum Freshness: String, Codable, Sendable, CaseIterable {
    case live
    case stale
    case offline
    case authRequired = "auth_required"

    public var isHollow: Bool { self != .live }
}

/// Telemetry- and phase-reactive companion pet state (`PetState` in `snapshot.rs`).
public enum PetState: String, Codable, Sendable, CaseIterable {
    case sleeping
    case loading
    case working
    case sprinting
    case sweating
    case dozing
    case celebrating
    case alert

    /// Two-frame (or static single-frame) pose loop shown while motion is allowed.
    /// `celebrating` keeps its happy `^.^` static pose (`primaryPose == .celebrateHop`)
    /// so the one-shot `hop()` bounces once when a job completes instead of looping
    /// forever; `alert` stays still at `.alertBounce`.
    public var frames: [PetPose] {
        switch self {
        case .sleeping: return [.sleepingZ]
        case .loading: return [.loadingA, .loadingB]
        case .working: return [.workingA, .workingB]
        case .sprinting: return [.sprintingA, .sprintingB]
        case .sweating: return [.sweating, .rest]
        case .dozing: return [.dozing, .sleepingZ]
        case .celebrating: return [.celebrateHop]
        case .alert: return [.alertBounce]
        }
    }

    /// Primary static pose for menu bar / tray rendering (`PetPose::for_state` in `icons.rs`).
    public var primaryPose: PetPose {
        frames[0]
    }

    /// Short human-readable status note for tooltips and VoiceOver (`PetState::status_note`).
    public var statusNote: String {
        switch self {
        case .sleeping: return "sleeping (idle)"
        case .loading: return "loading (startup / model load)"
        case .working: return "working (running)"
        case .sprinting: return "sprinting (high GPU compute)"
        case .sweating: return "sweating (near power or VRAM limit)"
        case .dozing: return "dozing (idle GPU watchdog)"
        case .celebrating: return "celebrating (completed)"
        case .alert: return "alert (needs attention)"
        }
    }
}

/// Alert-worthy change of one job between two consecutive polls.
public enum TransitionKind: String, Codable, Sendable, CaseIterable {
    case failed
    case degraded
    case completed
    case ready
    /// A running job is back to normal after being degraded or needing action.
    case recovered
}

/// Cluster sign-in change between two polls (`SessionTransitionKind` in `snapshot.rs`).
public enum SessionTransitionKind: String, Codable, Sendable, CaseIterable {
    /// The cluster's SSH session ended, so its jobs stopped updating.
    case signInRequired = "sign_in_required"
    /// The session is back after a sign-in and updates resumed.
    case reconnected
}

/// What the snapshot as a whole can say about monitoring (`MonitoringState`
/// in `snapshot.rs`), so an empty job list is never mistaken for an empty
/// installation.
public enum MonitoringState: String, Codable, Sendable, CaseIterable {
    /// No poll has completed yet.
    case firstSync = "first_sync"
    /// `projects.toml` tracks no project.
    case noProjects = "no_projects"
    /// Every project was polled; at least one job is running or queued.
    case active
    /// Every project was polled and no job is running or queued.
    case connectedIdle = "connected_idle"
    /// Some projects were polled, others were skipped or failed.
    case partial
    /// No project was polled: the keepalive policy paused them all.
    case paused
    /// No project was polled: a cluster needs an interactive sign-in.
    case authRequired = "auth_required"
    /// No project was polled: `hpc-compose` failed or timed out.
    case unreachable
    /// No project was polled: `hpc-compose` output could not be read.
    case unreadable
    /// No project was polled: `projects.toml` entries are invalid.
    case misconfigured

    /// One line for a tooltip or a header, as `MonitoringState::summary`
    /// in `snapshot.rs` words it.
    public var summary: String {
        switch self {
        case .firstSync: return "waiting for the first poll"
        case .noProjects: return "no projects tracked (add one to projects.toml)"
        case .active: return "all projects updating"
        case .connectedIdle: return "connected · no running jobs"
        case .partial: return "some projects not updating"
        case .paused: return "paused · refresh manually to see new jobs"
        case .authRequired: return "sign-in needed"
        case .unreachable: return "cannot reach hpc-compose · retrying"
        case .unreadable: return "unreadable job records"
        case .misconfigured: return "invalid projects.toml entry"
        }
    }

    /// Every project was polled in the last poll.
    public var everyProjectPolled: Bool { self == .active || self == .connectedIdle }
}

/// How one tracked project fared in the poll that wrote the snapshot
/// (`ProjectPollState` in `snapshot.rs`).
public enum ProjectPollState: String, Codable, Sendable, CaseIterable {
    case live
    /// The keepalive policy skipped it; new jobs appear after a refresh.
    case paused
    case authRequired = "auth_required"
    case unreachable
    case unreadable
    case misconfigured

    /// `sign-in needed`, `cannot reach hpc-compose`: the state in words.
    public var words: String {
        switch self {
        case .live: return "updating"
        case .paused: return "paused"
        case .authRequired: return "sign-in needed"
        case .unreachable: return "cannot reach hpc-compose"
        case .unreadable: return "unreadable job records"
        case .misconfigured: return "invalid projects.toml entry"
        }
    }
}

extension KeyedDecodingContainer {
    /// The value of a field added after the first snapshot format: `nil`
    /// when the key is missing, null, or holds another type, so a value this
    /// version cannot read never hides the job it belongs to.
    func lenient<T: Decodable>(_ type: T.Type, forKey key: Key) -> T? {
        (try? decodeIfPresent(type, forKey: key)) ?? nil
    }
}

/// Decodes an array element by element, skipping elements that fail to decode
/// (for example a transition kind added by a newer `hpc-compose-bar`) instead
/// of failing the whole array.
struct LossyArray<Element: Decodable>: Decodable {
    let elements: [Element]

    /// Consumes one element of any shape without reading it.
    private struct SkippedElement: Decodable {
        init(from decoder: any Decoder) throws {}
    }

    init(from decoder: any Decoder) throws {
        var container = try decoder.unkeyedContainer()
        var elements: [Element] = []
        while !container.isAtEnd {
            if let element = try? container.decode(Element.self) {
                elements.append(element)
            } else if (try? container.decode(SkippedElement.self)) == nil {
                // The container could not move past this element.
                break
            }
        }
        self.elements = elements
    }
}

/// Match the Rust poller's job_cluster_key with a delimiter excluded from
/// both validated components. The same profile can target several hosts.
func clusterScope(profile: String?, remote: String?) -> String {
    "\(profile ?? "")|\(remote ?? "")"
}

/// Matches the key written to BannerAlert.jobCardKey by snapshot.rs.
func jobCardKey(profile: String?, remote: String? = nil, jobId: String) -> String {
    "\(clusterScope(profile: profile, remote: remote))/\(jobId)"
}

/// `summary` without a leading clause that is exactly `label`, the word the
/// alert's title already ends in (`sign-in needed · 3 jobs not updating`
/// becomes `3 jobs not updating`); empty when the summary is nothing but the
/// label. Mirrors `without_repeated_label` in `notify.rs`.
func withoutRepeatedLabel(_ summary: String, label: String) -> String {
    if summary == label { return "" }
    let repeated = "\(label) · "
    return summary.hasPrefix(repeated) ? String(summary.dropFirst(repeated.count)) : summary
}

/// Body of an alert: `detail` and `subject` (the job, or the login host)
/// joined with ` · `, or `subject` alone without a detail. Mirrors
/// `alert_body` in `notify.rs`.
func alertBody(detail: String, subject: String) -> String {
    detail.isEmpty ? subject : "\(detail) · \(subject)"
}

/// Hex values backing `DesignPalette`, verified against `schema/design-tokens.json`.
public struct DesignPaletteHex: Equatable, Sendable {
    public let surfaceBase: UInt32
    public let surfaceCard: UInt32
    public let surfaceInset: UInt32
    public let borderHairline: UInt32
    public let borderControl: UInt32
    public let textPrimary: UInt32
    public let textSecondary: UInt32
    public let textMuted: UInt32
    public let actionFill: UInt32
    public let actionLabel: UInt32
    public let actionTint: UInt32
    public let degradedFill: UInt32
    public let degradedLabel: UInt32
    public let degradedKeyline: UInt32?
    public let degradedTint: UInt32
    public let healthyFill: UInt32
    public let healthyLabel: UInt32
    public let healthyTint: UInt32
    public let authGlyph: UInt32
    public let authBannerLabel: UInt32
    public let authTint: UInt32

    public static let dark = DesignPaletteHex(
        surfaceBase: 0x1C1C1E,
        surfaceCard: 0x2A2A2D,
        surfaceInset: 0x141416,
        borderHairline: 0x3A3A3F,
        borderControl: 0x7C7C82,
        textPrimary: 0xF5F5F7,
        textSecondary: 0xC7C7CC,
        textMuted: 0x98989D,
        actionFill: 0xD55E00,
        actionLabel: 0xFF7A33,
        actionTint: 0x453226,
        degradedFill: 0xE69F00,
        degradedLabel: 0xE69F00,
        degradedKeyline: nil,
        degradedTint: 0x483D26,
        healthyFill: 0x2FC99F,
        healthyLabel: 0x2FC99F,
        healthyTint: 0x2B433F,
        authGlyph: 0x56B4E9,
        authBannerLabel: 0x56B4E9,
        authTint: 0x31404B
    )

    public static let light = DesignPaletteHex(
        surfaceBase: 0xF5F5F7,
        surfaceCard: 0xFFFFFF,
        surfaceInset: 0xEBEBF0,
        borderHairline: 0xE2E2E7,
        borderControl: 0x8A8A8F,
        textPrimary: 0x1D1D1F,
        textSecondary: 0x515154,
        textMuted: 0x6E6E73,
        actionFill: 0xD55E00,
        actionLabel: 0xB34E00,
        actionTint: 0xFAECE0,
        degradedFill: 0xE69F00,
        degradedLabel: 0x7A4B00,
        degradedKeyline: 0x7A4B00,
        degradedTint: 0xFCF3E0,
        healthyFill: 0x007A59,
        healthyLabel: 0x007A59,
        healthyTint: 0xE0EFEB,
        authGlyph: 0x0072B2,
        authBannerLabel: 0x00669E,
        authTint: 0xE0EEF6
    )

    public static func formatHex(_ value: UInt32) -> String {
        String(format: "#%06X", value)
    }

    /// Maps each `schema/design-tokens.json` dot-path inside `palettes.<scheme>`
    /// to its uppercase `#RRGGBB` string (or `nil` for `null` keylines).
    public var tokenMap: [String: String?] {
        [
            "neutrals.surface_base": Self.formatHex(surfaceBase),
            "neutrals.surface_card": Self.formatHex(surfaceCard),
            "neutrals.surface_inset": Self.formatHex(surfaceInset),
            "neutrals.border_hairline": Self.formatHex(borderHairline),
            "neutrals.border_control": Self.formatHex(borderControl),
            "neutrals.text_primary": Self.formatHex(textPrimary),
            "neutrals.text_secondary": Self.formatHex(textSecondary),
            "neutrals.text_muted": Self.formatHex(textMuted),
            "attention.action_required.fill": Self.formatHex(actionFill),
            "attention.action_required.label": Self.formatHex(actionLabel),
            "attention.action_required.banner_tint": Self.formatHex(actionTint),
            "attention.degraded.fill": Self.formatHex(degradedFill),
            "attention.degraded.label": Self.formatHex(degradedLabel),
            "attention.degraded.keyline": degradedKeyline.map(Self.formatHex),
            "attention.degraded.banner_tint": Self.formatHex(degradedTint),
            "attention.healthy.fill": Self.formatHex(healthyFill),
            "attention.healthy.label": Self.formatHex(healthyLabel),
            "attention.healthy.banner_tint": Self.formatHex(healthyTint),
            "freshness.auth_required.glyph_fill": Self.formatHex(authGlyph),
            "freshness.auth_required.banner_label": Self.formatHex(authBannerLabel),
            "freshness.auth_required.banner_tint": Self.formatHex(authTint),
        ]
    }
}

/// WCAG 2.1 AA / Machado-2009 verified design tokens matching `schema/design-tokens.json`.
public struct DesignPalette: Sendable {
    public let surfaceBase: Color
    public let surfaceCard: Color
    public let surfaceInset: Color
    public let borderHairline: Color
    public let borderControl: Color
    public let textPrimary: Color
    public let textSecondary: Color
    public let textMuted: Color
    public let actionFill: Color
    public let actionLabel: Color
    public let actionTint: Color
    public let degradedFill: Color
    public let degradedLabel: Color
    public let degradedKeyline: Color
    public let degradedTint: Color
    public let healthyFill: Color
    public let healthyLabel: Color
    public let healthyTint: Color
    public let authGlyph: Color
    public let authBannerLabel: Color
    public let authTint: Color

    public static func fromHex(_ hex: DesignPaletteHex) -> DesignPalette {
        DesignPalette(
            surfaceBase: Color(hex: hex.surfaceBase),
            surfaceCard: Color(hex: hex.surfaceCard),
            surfaceInset: Color(hex: hex.surfaceInset),
            borderHairline: Color(hex: hex.borderHairline),
            borderControl: Color(hex: hex.borderControl),
            textPrimary: Color(hex: hex.textPrimary),
            textSecondary: Color(hex: hex.textSecondary),
            textMuted: Color(hex: hex.textMuted),
            actionFill: Color(hex: hex.actionFill),
            actionLabel: Color(hex: hex.actionLabel),
            actionTint: Color(hex: hex.actionTint),
            degradedFill: Color(hex: hex.degradedFill),
            degradedLabel: Color(hex: hex.degradedLabel),
            degradedKeyline: hex.degradedKeyline.map(Color.init(hex:)) ?? .clear,
            degradedTint: Color(hex: hex.degradedTint),
            healthyFill: Color(hex: hex.healthyFill),
            healthyLabel: Color(hex: hex.healthyLabel),
            healthyTint: Color(hex: hex.healthyTint),
            authGlyph: Color(hex: hex.authGlyph),
            authBannerLabel: Color(hex: hex.authBannerLabel),
            authTint: Color(hex: hex.authTint)
        )
    }

    public static func forScheme(_ scheme: ColorScheme) -> DesignPalette {
        fromHex(scheme == .dark ? .dark : .light)
    }
}

public extension Color {
    init(hex: UInt32) {
        let r = Double((hex >> 16) & 0xFF) / 255.0
        let g = Double((hex >> 8) & 0xFF) / 255.0
        let b = Double(hex & 0xFF) / 255.0
        self.init(red: r, green: g, blue: b)
    }
}

/// Watches the parent directory of `snapshot.json` via `DispatchSource` so atomic
/// `rename()` inode swaps trigger immediate reloads with zero idle polling timers.
public final class SnapshotDirectoryWatcher: @unchecked Sendable {
    private let lock = NSLock()
    private var source: DispatchSourceFileSystemObject?

    public init(directory: URL, onChange: @escaping @Sendable () -> Void) {
        let fd = open(directory.path, O_EVTONLY)
        if fd >= 0 {
            let src = DispatchSource.makeFileSystemObjectSource(
                fileDescriptor: fd,
                eventMask: [.write, .rename, .attrib],
                queue: DispatchQueue.main
            )
            src.setEventHandler(handler: onChange)
            src.setCancelHandler { close(fd) }
            src.resume()
            self.source = src
        } else {
            self.source = nil
        }
    }

    /// Cancels the underlying filesystem dispatch source idempotently.
    public func cancel() {
        lock.lock()
        let active = source
        source = nil
        lock.unlock()
        active?.cancel()
    }

    deinit {
        cancel()
    }
}
