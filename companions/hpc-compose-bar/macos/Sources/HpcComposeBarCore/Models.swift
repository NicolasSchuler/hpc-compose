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

public struct PostMortemEventRow: Codable, Sendable, Identifiable, Equatable {
    public var id: UInt64 { seq }
    public let seq: UInt64
    public let tsUnix: UInt64
    public let service: String
    public let exitCode: Int?
    public let stopReason: String?
    public let node: String?
    public let collateral: Bool

    enum CodingKeys: String, CodingKey {
        case seq
        case tsUnix = "ts_unix"
        case service
        case exitCode = "exit_code"
        case stopReason = "stop_reason"
        case node
        case collateral
    }
}

public struct PostMortemSnapshot: Codable, Sendable, Equatable {
    public let outcome: String
    public let exitCode: Int?
    public let likelyCause: String?
    public let fix: String?
    /// `fix` resolved by the poller against the card's target (project
    /// folder, `--profile`, `--remote`), shown and copied verbatim
    /// (`fix_command` in `snapshot.rs`); `nil` from an older poller or when
    /// `fix` is not an `hpc-compose` command.
    public let fixCommand: String?
    /// Canonical validated next command resolved against the card's verified
    /// target (`next_command` in `snapshot.rs`); `nil` from an older poller.
    public let nextCommand: String?
    /// What to change before the next run, as hpc-compose words it
    /// (`recommendation` in `snapshot.rs`); `nil` when it names no remedy.
    public let recommendation: String?
    public let phaseAtFailure: String?
    public let verifyVerdict: String?
    public let timeline: [PostMortemEventRow]
    /// Supervisor events as pre-formatted by hpc-compose, oldest first; shown
    /// verbatim (`event_chain` in `snapshot.rs`).
    public let eventChain: [String]

    /// Pre-validated, target-qualified command computed by Rust (`next_command`
    /// or backwards-compatible `fix_command`).
    public var resolvedNextCommand: String? { nextCommand ?? fixCommand }

    enum CodingKeys: String, CodingKey {
        case outcome
        case exitCode = "exit_code"
        case likelyCause = "likely_cause"
        case fix
        case fixCommand = "fix_command"
        case nextCommand = "next_command"
        case recommendation
        case phaseAtFailure = "phase_at_failure"
        case verifyVerdict = "verify_verdict"
        case timeline
        case eventChain = "event_chain"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        outcome = try c.decode(String.self, forKey: .outcome)
        exitCode = try c.decodeIfPresent(Int.self, forKey: .exitCode)
        likelyCause = try c.decodeIfPresent(String.self, forKey: .likelyCause)
        fix = try c.decodeIfPresent(String.self, forKey: .fix)
        fixCommand = c.lenient(String.self, forKey: .fixCommand).flatMap { $0.isEmpty ? nil : $0 }
        nextCommand = c.lenient(String.self, forKey: .nextCommand).flatMap { $0.isEmpty ? nil : $0 }
        recommendation = c.lenient(String.self, forKey: .recommendation).flatMap { $0.isEmpty ? nil : $0 }
        phaseAtFailure = try c.decodeIfPresent(String.self, forKey: .phaseAtFailure)
        verifyVerdict = try c.decodeIfPresent(String.self, forKey: .verifyVerdict)
        timeline = try c.decodeIfPresent([PostMortemEventRow].self, forKey: .timeline) ?? []
        eventChain = try c.decodeIfPresent([String].self, forKey: .eventChain) ?? []
    }
}

/// Compact live utilization summary (`TelemetryBrief` in `snapshot.rs`). Every
/// field is optional so snapshots from collectors without telemetry decode.
public struct TelemetryBrief: Codable, Sendable, Equatable {
    public let gpuUtilPct: Double?
    public let vramUsedGib: Double?
    public let vramTotalGib: Double?
    public let powerW: Double?
    public let powerLimitW: Double?
    public let cpuUtilPct: Double?
    /// Newest GPU-utilization samples, oldest first. `nil` marks a telemetry
    /// gap and must never be drawn as 0 %.
    public let gpuUtilHistory: [UInt8?]
    public let telemetryUptimePct: Double?
    /// Distinct physical GPUs in the latest sample; never 0.
    public let gpuCount: Int?
    /// Seconds between two slots of both histories; never 0.
    public let historyIntervalSeconds: UInt64?
    /// Time of the last slot of both histories.
    public let historyEndUnix: UInt64?
    /// Newest CPU-utilization samples, laid out like `gpuUtilHistory`.
    public let cpuUtilHistory: [UInt8?]
    /// Telemetry pattern findings of a running job, in snapshot order (see
    /// `JobCardSnapshot.insights` for the order they are drawn in).
    public let patternFindings: [PatternFindingBrief]
    /// Span of telemetry the findings were computed over; never 0.
    public let patternWindowSeconds: UInt64?
    /// When the latest GPU reading was measured (`gpu_sampled_at_unix`);
    /// `nil` from an older `hpc-compose`.
    public let gpuSampledAtUnix: UInt64?
    /// When the latest CPU reading was measured (`cpu_sampled_at_unix`).
    public let cpuSampledAtUnix: UInt64?

    enum CodingKeys: String, CodingKey {
        case gpuUtilPct = "gpu_util_pct"
        case vramUsedGib = "vram_used_gib"
        case vramTotalGib = "vram_total_gib"
        case powerW = "power_w"
        case powerLimitW = "power_limit_w"
        case cpuUtilPct = "cpu_util_pct"
        case gpuUtilHistory = "gpu_util_history"
        case telemetryUptimePct = "telemetry_uptime_pct"
        case gpuCount = "gpu_count"
        case historyIntervalSeconds = "history_interval_seconds"
        case historyEndUnix = "history_end_unix"
        case cpuUtilHistory = "cpu_util_history"
        case patternFindings = "pattern_findings"
        case patternWindowSeconds = "pattern_window_seconds"
        case gpuSampledAtUnix = "gpu_sampled_at_unix"
        case cpuSampledAtUnix = "cpu_sampled_at_unix"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        gpuUtilPct = try c.decodeIfPresent(Double.self, forKey: .gpuUtilPct)
        vramUsedGib = try c.decodeIfPresent(Double.self, forKey: .vramUsedGib)
        vramTotalGib = try c.decodeIfPresent(Double.self, forKey: .vramTotalGib)
        powerW = try c.decodeIfPresent(Double.self, forKey: .powerW)
        powerLimitW = try c.decodeIfPresent(Double.self, forKey: .powerLimitW)
        cpuUtilPct = try c.decodeIfPresent(Double.self, forKey: .cpuUtilPct)
        gpuUtilHistory = try c.decodeIfPresent([UInt8?].self, forKey: .gpuUtilHistory) ?? []
        telemetryUptimePct = try c.decodeIfPresent(Double.self, forKey: .telemetryUptimePct)
        gpuCount = c.lenient(Int.self, forKey: .gpuCount).flatMap { $0 > 0 ? $0 : nil }
        historyIntervalSeconds = c.lenient(UInt64.self, forKey: .historyIntervalSeconds).flatMap { $0 > 0 ? $0 : nil }
        historyEndUnix = c.lenient(UInt64.self, forKey: .historyEndUnix)
        cpuUtilHistory = c.lenient([UInt8?].self, forKey: .cpuUtilHistory) ?? []
        patternFindings = c.lenient(LossyArray<PatternFindingBrief>.self, forKey: .patternFindings)?.elements ?? []
        patternWindowSeconds = c.lenient(UInt64.self, forKey: .patternWindowSeconds).flatMap { $0 > 0 ? $0 : nil }
        gpuSampledAtUnix = c.lenient(UInt64.self, forKey: .gpuSampledAtUnix)
        cpuSampledAtUnix = c.lenient(UInt64.self, forKey: .cpuSampledAtUnix)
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

/// One telemetry pattern finding of a running job, such as periodic GPU
/// utilization dips (`PatternFindingBrief` in `snapshot.rs`). A finding is an
/// insight, not an alert: it never changes a job's attention, the alert
/// count, the menu bar icon, or the toasts.
public struct PatternFindingBrief: Codable, Sendable, Equatable {
    /// How strongly a finding is drawn. Only the insight glyph follows it.
    public enum Level: Int, Sendable, Comparable {
        case critical
        case warn
        case info

        public static func < (a: Level, b: Level) -> Bool { a.rawValue < b.rawValue }
    }

    /// Detector identifier such as `periodic_dips`.
    public let id: String
    /// `info`, `warn`, or `critical`; see `level` for any other value.
    public let severity: String
    /// Name of the pattern (`Periodic GPU utilization dips`).
    public let title: String
    /// One phrase for the card's insight row (`dips to 45% about every 1m`).
    public let shortSummary: String
    /// The full explanation in sentences.
    public let summary: String

    enum CodingKeys: String, CodingKey {
        case id
        case severity
        case title
        case shortSummary = "short_summary"
        case summary
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        severity = try c.decode(String.self, forKey: .severity)
        title = c.lenient(String.self, forKey: .title) ?? ""
        shortSummary = c.lenient(String.self, forKey: .shortSummary) ?? ""
        summary = c.lenient(String.self, forKey: .summary) ?? ""
    }

    /// `severity` as a drawing level. A severity this version does not know
    /// (added by a newer `hpc-compose`) is drawn like `info`.
    public var level: Level {
        switch severity {
        case "critical": return .critical
        case "warn": return .warn
        default: return .info
        }
    }

    /// The text of the one-line insight row: `shortSummary`, else `title`,
    /// else `summary`.
    public var headline: String {
        [shortSummary, title, summary].first { !$0.isEmpty } ?? ""
    }

    /// Heading of the finding in the expanded card: `title`, else
    /// `shortSummary`.
    public var heading: String { title.isEmpty ? shortSummary : title }
}

/// One service inside a job, as last observed (`ServiceBrief` in `snapshot.rs`).
public struct ServiceBrief: Codable, Sendable, Equatable, Identifiable {
    public var id: String { name }
    public let name: String
    /// `running`, `ready`, `starting`, `exited`, `failed`, or `stopped`.
    public let status: String
    public let ready: Bool
    /// Readiness probe target such as `http:8000` or `tcp:6379`.
    public let readinessLabel: String?
    public let node: String?
    public let dependsOn: [String]
    public let restarts: UInt32
    public let exitCode: Int?
    /// Whether this service exiting ends the whole job.
    public let completesJob: Bool
    /// Latest GPU utilization attributed to this service, 0 to 100.
    public let gpuUtilPct: Double?
    /// GPUs attributed to this service; never 0.
    public let gpuCount: Int?
    /// Dependencies whose `depends_on` condition is not yet met.
    public let waitingOn: [String]

    enum CodingKeys: String, CodingKey {
        case name
        case status
        case ready
        case readinessLabel = "readiness_label"
        case node
        case dependsOn = "depends_on"
        case restarts
        case exitCode = "exit_code"
        case completesJob = "completes_job"
        case gpuUtilPct = "gpu_util_pct"
        case gpuCount = "gpu_count"
        case waitingOn = "waiting_on"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        name = try c.decode(String.self, forKey: .name)
        status = try c.decode(String.self, forKey: .status)
        ready = try c.decodeIfPresent(Bool.self, forKey: .ready) ?? false
        readinessLabel = try c.decodeIfPresent(String.self, forKey: .readinessLabel)
        node = try c.decodeIfPresent(String.self, forKey: .node)
        dependsOn = try c.decodeIfPresent([String].self, forKey: .dependsOn) ?? []
        restarts = try c.decodeIfPresent(UInt32.self, forKey: .restarts) ?? 0
        exitCode = try c.decodeIfPresent(Int.self, forKey: .exitCode)
        completesJob = try c.decodeIfPresent(Bool.self, forKey: .completesJob) ?? false
        gpuUtilPct = c.lenient(Double.self, forKey: .gpuUtilPct)
            .flatMap { $0.isFinite && $0 >= 0 ? min($0, 100) : nil }
        gpuCount = c.lenient(Int.self, forKey: .gpuCount).flatMap { $0 > 0 ? $0 : nil }
        waitingOn = c.lenient([String].self, forKey: .waitingOn) ?? []
    }

    /// Mirrors `ServiceBrief::is_settled`: ready, running without a readiness
    /// probe, or a one-shot that exited cleanly.
    public var isSettled: Bool {
        ready || status == "running" || (status == "exited" && exitCode == 0)
    }

    /// The service exited but its exit code is not known: neither a success
    /// nor a failure.
    public var exitedWithUnknownCode: Bool { status == "exited" && exitCode == nil }

    /// Whether the service has not started because a dependency is not ready:
    /// it names unmet dependencies and neither runs nor has exited.
    public var isWaitingOnDependencies: Bool {
        !waitingOn.isEmpty && !["running", "ready", "exited"].contains(status)
    }

    /// `waiting for redis-cache`: the first unmet dependency; `nil` unless
    /// `isWaitingOnDependencies`.
    public var waitingLabel: String? {
        guard isWaitingOnDependencies, let first = waitingOn.first else { return nil }
        return "waiting for \(first)"
    }

    /// `+1`: how many unmet dependencies `waitingLabel` leaves out; `nil`
    /// when it names the only one.
    public var waitingMoreLabel: String? {
        guard isWaitingOnDependencies, waitingOn.count > 1 else { return nil }
        return "+\(waitingOn.count - 1)"
    }

    /// `waiting for redis-cache, minio`: every unmet dependency, for the
    /// tooltip.
    public var waitingHelp: String { "waiting for \(waitingOn.joined(separator: ", "))" }

    /// `2 GPUs` (`1 GPU`): the GPUs attributed to the service.
    public var gpuCountLabel: String? {
        gpuCount.map { $0 == 1 ? "1 GPU" : "\($0) GPUs" }
    }

    /// Tooltip of the service's GPU meter:
    /// `GPU utilization attributed to this service · 2 GPUs`.
    public var gpuShareHelp: String {
        (["GPU utilization attributed to this service"] + [gpuCountLabel].compactMap { $0 })
            .joined(separator: " · ")
    }

    /// `:8000` for port probes such as `http:8000` or `tcp:29500`; other probes
    /// (`log`, `cmd`, `sleep:5s`) are shown verbatim.
    public var readinessDisplay: String? {
        guard let label = readinessLabel, !label.isEmpty else { return nil }
        if let colon = label.lastIndex(of: ":") {
            let port = label[label.index(after: colon)...]
            if !port.isEmpty, port.allSatisfy({ $0.isASCII && $0.isNumber }) {
                return ":" + port
            }
        }
        return label
    }
}

/// One row of a job's service tree (see `serviceDependencyOrder`).
public struct ServiceTreeEntry: Sendable, Equatable {
    public let service: ServiceBrief
    /// Longest `depends_on` chain below this service (0 for roots).
    public let depth: Int
    /// Every dependency is settled (ready, running, or exited cleanly).
    public let dependenciesSettled: Bool
}

/// Orders services as a tree: each service sits under its deepest
/// dependency, and roots and siblings keep snapshot order. Services caught in
/// a dependency cycle (an invalid spec) still appear exactly once.
public func serviceDependencyOrder(_ services: [ServiceBrief]) -> [ServiceTreeEntry] {
    let byName = Dictionary(services.map { ($0.name, $0) }, uniquingKeysWith: { first, _ in first })
    func knownDependencies(_ service: ServiceBrief) -> [String] {
        service.dependsOn.filter { $0 != service.name && byName[$0] != nil }
    }
    var depthMemo: [String: Int] = [:]
    func depth(_ name: String, visiting: Set<String>) -> Int {
        if let known = depthMemo[name] { return known }
        guard let service = byName[name], !visiting.contains(name) else { return 0 }
        let deps = knownDependencies(service)
        let value = deps.isEmpty ? 0 : 1 + deps.map { depth($0, visiting: visiting.union([name])) }.max()!
        depthMemo[name] = value
        return value
    }
    var children: [String: [ServiceBrief]] = [:]
    var roots: [ServiceBrief] = []
    for service in services where byName[service.name] == service {
        let parent = knownDependencies(service).max { depth($0, visiting: []) < depth($1, visiting: []) }
        if let parent, depth(parent, visiting: []) < depth(service.name, visiting: []) {
            children[parent, default: []].append(service)
        } else {
            roots.append(service)
        }
    }
    var out: [ServiceTreeEntry] = []
    var emitted: Set<String> = []
    func emit(_ service: ServiceBrief, level: Int) {
        guard emitted.insert(service.name).inserted else { return }
        // A dependency the snapshot lists as unmet (`waiting_on`, such as one
        // that must complete first) is not settled even while it runs.
        let unmet = Set(service.waitingOn)
        let settled = knownDependencies(service).allSatisfy { name in
            !unmet.contains(name) && (byName[name]?.isSettled ?? true)
        }
        out.append(ServiceTreeEntry(service: service, depth: level, dependenciesSettled: settled))
        for child in children[service.name] ?? [] {
            emit(child, level: level + 1)
        }
    }
    for root in roots {
        emit(root, level: 0)
    }
    for service in services where !emitted.contains(service.name) {
        emit(service, level: 0)
    }
    return out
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

public struct AlertTransition: Codable, Sendable, Equatable, Identifiable {
    public let jobId: String
    public let displayName: String
    public let profile: String?
    public let remote: String?
    public let kind: TransitionKind
    public let summary: String
    public let atUnix: UInt64
    public let urgent: Bool

    enum CodingKeys: String, CodingKey {
        case jobId = "job_id"
        case displayName = "display_name"
        case profile
        case remote
        case kind
        case summary
        case atUnix = "at_unix"
        case urgent
    }

    /// Stable key (`cluster|job|kind|at`) for acknowledgements and banner dedup.
    public var id: String { "\(clusterScope(profile: profile, remote: remote))|\(jobId)|\(kind.rawValue)|\(atUnix)" }

    /// Identifies the job card this transition belongs to (see `JobCardSnapshot.id`).
    public var cardKey: String { jobCardKey(profile: profile, remote: remote, jobId: jobId) }

    /// Same wording as the Rust ledger events (`alert_event_from_transition`).
    public var label: String {
        switch kind {
        case .failed: return "failed"
        case .degraded: return urgent ? "needs action" : "degraded"
        case .completed: return "completed"
        case .ready: return "ready"
        case .recovered: return "recovered"
        }
    }

    public var title: String { "\(displayName) \(label)" }

    /// Same text as the body of the Rust ledger event: `summary` and the job.
    /// A leading clause of `summary` that only repeats `label` is left out.
    public var body: String {
        alertBody(detail: withoutRepeatedLabel(summary, label: label), subject: "job \(jobId)")
    }

    /// Whether the transition gets a native banner when the snapshot does
    /// not list the alerts the ledger released (`BarSnapshot.bannerAlerts`
    /// is `nil`): failures, degradations, and completions do; services
    /// becoming ready and recoveries only show inside the popover. A
    /// snapshot that lists the released alerts gets its banners from those
    /// instead (see `BarSnapshot.bannersToPost`).
    public var wantsBanner: Bool { kind != .ready && kind != .recovered }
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

/// Cluster sign-in change between two polls (`SessionTransitionKind` in `snapshot.rs`).
public enum SessionTransitionKind: String, Codable, Sendable, CaseIterable {
    /// The cluster's SSH session ended, so its jobs stopped updating.
    case signInRequired = "sign_in_required"
    /// The session is back after a sign-in and updates resumed.
    case reconnected
}

/// Alert-worthy change of one cluster session (`SessionTransition` in `snapshot.rs`).
public struct SessionTransition: Codable, Sendable, Equatable, Identifiable {
    public let profile: String
    public let loginHost: String
    public let kind: SessionTransitionKind
    public let summary: String
    public let atUnix: UInt64
    /// Non-terminal jobs polled through this session.
    public let affectedJobs: Int

    enum CodingKeys: String, CodingKey {
        case profile
        case loginHost = "login_host"
        case kind
        case summary
        case atUnix = "at_unix"
        case affectedJobs = "affected_jobs"
    }

    /// Stable key (`session|profile|host|kind|at`) for acknowledgements and
    /// banner dedup, distinct from every job transition key.
    public var id: String { "session|\(sessionKey)|\(kind.rawValue)|\(atUnix)" }

    /// Identifies the session row this transition belongs to (see `ClusterSessionSnapshot.id`).
    public var sessionKey: String { "\(profile)|\(loginHost)" }

    /// Same wording as the Rust ledger events (`alert_event_from_session_transition`).
    public var label: String {
        switch kind {
        case .signInRequired: return "sign-in needed"
        case .reconnected: return "signed in"
        }
    }

    public var title: String { "\(profile): \(label)" }

    /// Same text as the body of the Rust ledger event: `summary` without the
    /// leading clause that only repeats the title's label, then the login
    /// host (`2 jobs not updating · Slurm mail still active · <login host>`).
    public var body: String {
        alertBody(detail: withoutRepeatedLabel(summary, label: label), subject: loginHost)
    }

    /// The line under `title` in the popover: `summary` without the leading
    /// clause that only repeats the title's label
    /// (`2 jobs not updating · Slurm mail still active`, `updates resumed`).
    public var detail: String {
        let repeated = "\(label) · "
        return summary.hasPrefix(repeated) ? String(summary.dropFirst(repeated.count)) : summary
    }

    /// Whether the change gets a native banner when the snapshot does not
    /// list the alerts the ledger released (`BarSnapshot.bannerAlerts` is
    /// `nil`): a needed sign-in does; reconnecting only shows inside the
    /// popover. A snapshot that lists the released alerts gets its banners
    /// from those instead (see `BarSnapshot.bannersToPost`).
    public var wantsBanner: Bool { kind == .signInRequired }
}

/// One alert the Rust ledger released to the alert sinks (`BannerAlert` in
/// `snapshot.rs`), so one that passed quiet hours, the flap guard, the array
/// rate limit, and burst coalescing. The app posts its native banners from
/// these (see `BarSnapshot.bannersToPost`).
public struct BannerAlert: Codable, Sendable, Equatable, Identifiable {
    /// The ledger's dedup key of the alert; the banner is remembered under
    /// it once announced.
    public let id: String
    /// Ledger alert kind such as `job.failed` or `session.sign_in_required`.
    public let kind: String
    /// Title as the other sinks got it.
    public let title: String
    /// Body as the other sinks got it; a coalesced burst ends in `(+2 more)`.
    public let body: String
    /// Whether the alert is urgent (a failure, or a running job that needs
    /// action); only these play the notification sound.
    public let urgent: Bool
    /// `JobCardSnapshot.id` of the job a job alert is about.
    public let jobCardKey: String?
    /// `ClusterSessionSnapshot.id` of the session a sign-in alert is about.
    public let sessionKey: String?
    /// When the ledger released the alert to the sinks.
    public let releasedAtUnix: UInt64
    /// Configured sinks that failed to take the alert (`tmux`,
    /// `notify-send`, `ntfy`, `shell_hook`, `macos`).
    public let failedSinks: [String]

    enum CodingKeys: String, CodingKey {
        case id
        case kind
        case title
        case body
        case urgent
        case jobCardKey = "job_card_key"
        case sessionKey = "session_key"
        case releasedAtUnix = "released_at_unix"
        case failedSinks = "failed_sinks"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        kind = try c.decode(String.self, forKey: .kind)
        title = try c.decode(String.self, forKey: .title)
        body = try c.decode(String.self, forKey: .body)
        urgent = try c.decode(Bool.self, forKey: .urgent)
        jobCardKey = try c.decodeIfPresent(String.self, forKey: .jobCardKey)
        sessionKey = try c.decodeIfPresent(String.self, forKey: .sessionKey)
        releasedAtUnix = try c.decode(UInt64.self, forKey: .releasedAtUnix)
        failedSinks = c.lenient([String].self, forKey: .failedSinks) ?? []
    }

    /// Alert kinds that never get a native banner: a job's services becoming
    /// ready and a cluster signing back in only show inside the popover.
    /// The same two kinds are `CONFIRMING_ALERT_KINDS` in `notify.rs`, where
    /// a coalesced burst leads with one of them only when it holds nothing
    /// else, so skipping the banner never hides another alert (a Rust test
    /// pins that this line and that list agree).
    public static let kindsWithoutBanner: Set<String> = ["job.ready", "session.reconnected"]

    /// Whether the alert gets a native banner: every kind does (a recovery
    /// and a kind added by a newer `hpc-compose-bar` included) except
    /// `kindsWithoutBanner`.
    public var wantsBanner: Bool { !Self.kindsWithoutBanner.contains(kind) }
}

/// One native banner to post.
public struct BannerRequest: Sendable, Equatable, Identifiable {
    /// Key the banner is remembered under once announced: the `id` of a
    /// released alert, or of a transition for a snapshot without released
    /// alerts.
    public let id: String
    /// First line of the banner (`vllm-eval failed`, `haicore: sign-in needed`).
    public let title: String
    /// Second line of the banner: what happened, and the job or login host.
    public let body: String
    /// Notification Center groups banners of one thread: one thread per job
    /// card and one per cluster session.
    public let thread: String
    /// `JobCardSnapshot.id` of the card a click on the banner opens; empty
    /// when a click only opens the popover (banners about a cluster session).
    public let cardKey: String
    /// Whether the banner plays the notification sound: urgent alerts, or
    /// every alert when the user asks for it.
    public var sound: Bool
    /// What the banner's button does about the alert; `nil` for none.
    public let dismissal: AlertDismissal?
    /// Unix timestamp when the underlying alert was released or transitioned.
    public let atUnix: UInt64

    public init(
        id: String,
        title: String,
        body: String,
        thread: String,
        cardKey: String,
        sound: Bool,
        dismissal: AlertDismissal? = nil,
        atUnix: UInt64 = 0
    ) {
        self.id = id
        self.title = title
        self.body = body
        self.thread = thread
        self.cardKey = cardKey
        self.sound = sound
        self.dismissal = dismissal
        self.atUnix = atUnix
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

/// The login host without its `user@` prefix (mirrors `host_name` in
/// `snapshot.rs`).
private func hostName(_ remote: String) -> String {
    if let at = remote.lastIndex(of: "@") {
        return String(remote[remote.index(after: at)...])
    }
    return remote
}

public struct JobCardSnapshot: Codable, Sendable, Identifiable, Equatable {
    public var id: String { jobCardKey(profile: profile, remote: remote, jobId: jobId) }
    /// Short cluster name: uses Rust-computed `cluster_label` when present in
    /// `snapshot.json`, falling back to formatting `(profile, remote)` for
    /// older snapshots.
    public var clusterLabel: String {
        if let label = serializedClusterLabel, !label.isEmpty { return label }
        if let profile, !profile.isEmpty {
            if let remote, !remote.isEmpty { return "\(profile) on \(hostName(remote))" }
            return profile
        }
        if let remote, !remote.isEmpty { return hostName(remote) }
        return "local"
    }
    public let jobId: String
    public let displayName: String
    public let projectAlias: String
    public let projectRoot: String
    /// The Compose file of the tracked project that produced the card, as
    /// written in `projects.toml` (`project_compose_file`).
    public let projectComposeFile: String?
    /// More than one tracked project lists the job and none of them can be
    /// told apart as its owner (`target_ambiguous`), so `projectRoot` may not
    /// be the folder it was submitted from. Also set on decoding when an
    /// older poller listed the job under two projects (`reconcileJobCards`).
    /// Read it through `isTargetAmbiguous`.
    public internal(set) var targetAmbiguous: Bool?
    /// The project of this job configured Slurm mail
    /// (`notify_email_configured`): configured, not a delivery guarantee.
    public let notifyEmailConfigured: Bool?
    /// The hand-offs the poller offers for the job, primary first (`actions`:
    /// `watch`, `debug`, `logs`, `status`, `shell`, `restart`,
    /// `cancel-graceful`, `cancel-queued`, `rerun`); `nil` from an older
    /// poller (see `jobActions`).
    public let actions: [String]?
    public let rerunFile: String?
    public let profile: String?
    public let remote: String?
    private let serializedClusterLabel: String?
    private let serializedFailureHeadline: String?
    public let schedulerState: String
    public let terminal: Bool
    public let attention: VisualAttention
    public let freshness: Freshness
    public let headline: String
    /// Attention reason summaries, most important first.
    public let reasons: [String]?
    /// hpc-compose rule behind each entry of `reasons` (same order, `""` when
    /// unknown); `reason_kinds` in `snapshot.rs`.
    public let reasonKinds: [String]?
    /// Poll time at which the job was last observed; jobs carried forward
    /// while their cluster needs a sign-in keep their last observation time.
    public let observedAtUnix: UInt64?
    /// Unix timestamp when the job was submitted, when reported by `hpc-compose`.
    public let submittedAtUnix: UInt64?
    /// Unix timestamp when a terminal job finished (reported by `hpc-compose`,
    /// or stamped when first observed transitioning to a terminal state).
    public let finishedAtUnix: UInt64?
    public let activePhase: String?
    public let wallElapsedSeconds: UInt64?
    public let wallLimitSeconds: UInt64?
    public let gpuUtilPct: Double?
    public let observedNodes: Int
    public let expectedNodes: Int
    public let supportsAllocationConclusions: Bool
    public let arraySummary: String?
    public let postMortem: PostMortemSnapshot?
    public let seen: Bool?
    /// Until when non-urgent alerts of the job are muted.
    public let snoozedUntilUnix: UInt64?
    public let telemetry: TelemetryBrief?
    public let services: [ServiceBrief]?

    enum CodingKeys: String, CodingKey {
        case jobId = "job_id"
        case displayName = "display_name"
        case projectAlias = "project_alias"
        case projectRoot = "project_root"
        case projectComposeFile = "project_compose_file"
        case targetAmbiguous = "target_ambiguous"
        case notifyEmailConfigured = "notify_email_configured"
        case actions
        case rerunFile = "rerun_file"
        case profile
        case remote
        case serializedClusterLabel = "cluster_label"
        case serializedFailureHeadline = "failure_headline"
        case schedulerState = "scheduler_state"
        case terminal
        case attention
        case freshness
        case headline
        case reasons
        case reasonKinds = "reason_kinds"
        case observedAtUnix = "observed_at_unix"
        case submittedAtUnix = "submitted_at_unix"
        case finishedAtUnix = "finished_at_unix"
        case activePhase = "active_phase"
        case wallElapsedSeconds = "wall_elapsed_seconds"
        case wallLimitSeconds = "wall_limit_seconds"
        case gpuUtilPct = "gpu_util_pct"
        case observedNodes = "observed_nodes"
        case expectedNodes = "expected_nodes"
        case supportsAllocationConclusions = "supports_allocation_conclusions"
        case arraySummary = "array_summary"
        case postMortem = "post_mortem"
        case seen
        case snoozedUntilUnix = "snoozed_until_unix"
        case telemetry
        case services
    }

    public var serviceRows: [ServiceBrief] { services ?? [] }

    /// See `targetAmbiguous`.
    public var isTargetAmbiguous: Bool { targetAmbiguous == true }

    /// Failed, or alive but degraded or in need of operator action.
    public var isAlert: Bool { attention == .actionRequired || attention == .degraded }

    /// Every expected node reports telemetry (0 expected means unknown).
    public var isFullyObserved: Bool { expectedNodes > 0 && observedNodes >= expectedNodes }

    /// First failing (non-collateral) event with an exit code.
    public var firstFailure: PostMortemEventRow? {
        postMortem?.timeline.first { !$0.collateral && $0.exitCode != nil }
    }

    /// What went wrong in plain words: uses Rust-computed `failure_headline`
    /// when present in `snapshot.json`, falling back to formatting structured
    /// `post_mortem` fields for older snapshots.
    public var failureHeadline: String {
        if let precomputed = serializedFailureHeadline, !precomputed.isEmpty { return precomputed }
        guard let pm = postMortem else { return headline }
        if !terminal, let row = firstFailure, let code = row.exitCode {
            return "\(serviceFailure(row, code: code)) · job still running"
        }
        let cause = plainEndState(schedulerStateName) ?? schedulerState
        if let row = firstFailure, let code = row.exitCode {
            return "\(cause): \(serviceFailure(row, code: code))"
        }
        return pm.exitCode.map { "\(cause) (exit \($0))" } ?? cause
    }

    /// `vllm-server was killed on node-01 (exit 137)`.
    private func serviceFailure(_ row: PostMortemEventRow, code: Int) -> String {
        let what: String
        switch code {
        case 137: what = "was killed"
        case 143: what = "was stopped"
        case let code where code > 128: what = "crashed"
        case 0: what = "ended"
        default: what = "exited with an error"
        }
        return "\(row.service) \(what)\(row.node.map { " on \($0)" } ?? "") (exit \(code))"
    }

    /// The hpc-compose rule (such as `service_failed`) behind the first
    /// attention reason that names one.
    public var reasonKind: String? {
        reasonKinds?.first { !$0.isEmpty }
    }

    /// The card is laid out as a failure (outcome line, no walltime or
    /// telemetry) only once the job is finished. A running job that needs
    /// action keeps its live rows and gains `liveActionLine`.
    public var usesFailureLayout: Bool { attention == .actionRequired && terminal }

    /// Alert line of a running job that needs action: its first failing
    /// service (`failureHeadline`), or the headline when nothing has failed
    /// (for example when the walltime is almost used). `nil` for every other job.
    public var liveActionLine: String? {
        guard attention == .actionRequired, !terminal else { return nil }
        return firstFailure == nil ? headline : failureHeadline
    }

    /// Detail under a degraded job's headline: up to two further reasons
    /// joined with ` · `, then `telemetry uptime NN%` when known. A reason
    /// that only repeats the headline is left out.
    public var degradedDetail: String {
        let further = (reasons ?? []).filter { $0 != headline }.prefix(2)
        let uptime = telemetry?.telemetryUptimePct.map { "telemetry uptime \(formatTelemetryUptimePct($0))" }
        return (Array(further) + [uptime].compactMap { $0 }).joined(separator: " · ")
    }

    /// Whether any GPU reading exists (utilization, its history, memory, or
    /// power). A job without one runs on CPUs only, or nothing collects its
    /// GPU telemetry.
    public var reportsGpuTelemetry: Bool {
        gpuUtilPct != nil || telemetry.map { t in
            t.gpuUtilPct != nil || t.vramUsedGib != nil || t.powerW != nil
                || t.gpuUtilHistory.contains { $0 != nil }
        } == true
    }

    /// Whether the telemetry strip shows the CPU instead of the GPU: the job
    /// has no GPU reading but a CPU one (its load or a history of it).
    public var showsCpuTelemetry: Bool {
        guard !reportsGpuTelemetry, let telemetry else { return false }
        return telemetry.cpuUtilPct != nil || telemetry.cpuUtilHistory.contains { $0 != nil }
    }

    /// The history the telemetry strip draws as a sparkline: the CPU history
    /// for a job drawn as CPU-only, otherwise the GPU history.
    public var utilizationHistory: [UInt8?] {
        (showsCpuTelemetry ? telemetry?.cpuUtilHistory : telemetry?.gpuUtilHistory) ?? []
    }

    /// Slots of `sparklineWindowSeconds`, so the same width stands for the
    /// same time on every card; `nil` while the slot spacing is unknown.
    public var sparklineSlots: Int? {
        telemetry?.historyIntervalSeconds.map { max(2, Int(sparklineWindowSeconds / max(1, $0))) }
    }

    /// Pattern findings in the order they are drawn: `critical`, `warn`, then
    /// `info` and unknown severities, snapshot order among equals. A finished
    /// job shows none.
    public var insights: [PatternFindingBrief] {
        guard !terminal, let findings = telemetry?.patternFindings else { return [] }
        return findings.enumerated()
            .sorted { ($0.element.level, $0.offset) < ($1.element.level, $1.offset) }
            .map(\.element)
    }

    /// `last 15 min`: the span the findings were computed over.
    public var insightWindow: String? {
        telemetry?.patternWindowSeconds.map { "last \(formatInsightWindow($0))" }
    }

    /// The same span without "last" (`15 min`), for the end of the one-line
    /// insight row, where the summary needs the room.
    public var insightWindowShort: String? {
        telemetry?.patternWindowSeconds.map(formatInsightWindow)
    }

    /// Heading of the expanded insights section: `INSIGHTS · LAST 15 MIN`
    /// while live, or `INSIGHTS · 15 MIN · AS OF HH:MM` when last-known
    /// (omitting "LAST" so stale telemetry is never presented as current).
    public func insightsHeading(
        live: Bool,
        fallbackTimestampUnix: UInt64? = nil,
        timeZone: TimeZone = .current
    ) -> String {
        if live {
            return (["INSIGHTS"] + [insightWindow?.uppercased()].compactMap { $0 })
                .joined(separator: " · ")
        }
        let asOf = telemetry?.historyEndUnix ?? observedAtUnix ?? fallbackTimestampUnix
        let parts = ["INSIGHTS"]
            + [insightWindowShort?.uppercased(), asOf.map { formatObservedAt($0, timeZone: timeZone).uppercased() }]
            .compactMap { $0 }
        return parts.joined(separator: " · ")
    }

    /// What assistive technology reads for the insight row: the full summary
    /// of the first finding (its headline when it has none), then
    /// `and 2 more`. `nil` without findings.
    public var insightAccessibilityValue: String? {
        let insights = self.insights
        guard let first = insights.first else { return nil }
        let full = first.summary.isEmpty ? first.headline : first.summary
        let more = insights.count - 1
        // The summary is a sentence; its full stop gives way to the count.
        return more > 0 ? "\(full.hasSuffix(".") ? String(full.dropLast()) : full), and \(more) more" : full
    }

    /// How much of the walltime limit is used; `nil` without a known limit.
    public var walltimePressure: WalltimePressure? {
        guard let elapsed = wallElapsedSeconds, let limit = wallLimitSeconds, limit > 0 else { return nil }
        return WalltimePressure(fraction: Double(elapsed) / Double(limit))
    }
}

/// Walltime use that changes how the walltime row is drawn, whatever else
/// is known about the job.
public enum WalltimePressure: Equatable, Sendable {
    case normal
    /// At least 75 % of the limit is used.
    case warning
    /// At least 90 % of the limit is used.
    case critical

    public init(fraction: Double) {
        if fraction >= 0.9 {
            self = .critical
        } else if fraction >= 0.75 {
            self = .warning
        } else {
            self = .normal
        }
    }
}

/// `14:02`: 24-hour wall-clock time of `unix` in `timeZone` (the user's by default).
public func formatObservedAtTime(_ unix: UInt64, timeZone: TimeZone = .current) -> String {
    var calendar = Calendar(identifier: .gregorian)
    calendar.timeZone = timeZone
    let time = calendar.dateComponents([.hour, .minute], from: Date(timeIntervalSince1970: TimeInterval(unix)))
    return String(format: "%02d:%02d", time.hour ?? 0, time.minute ?? 0)
}

/// `as of 14:02`: when a job that is no longer observed live was last seen,
/// as a 24-hour wall-clock time in `timeZone` (the user's by default).
public func formatObservedAt(_ unix: UInt64, timeZone: TimeZone = .current) -> String {
    "as of \(formatObservedAtTime(unix, timeZone: timeZone))"
}

public struct ClusterSessionSnapshot: Codable, Sendable, Identifiable, Equatable {
    /// One row per profile and login host, matching the Rust poller.
    public var id: String { "\(profile)|\(loginHost)" }
    public let profile: String
    /// Explicit `settings.toml` profile name when configured on the tracked
    /// project (`nil` for remote-only projects so hand-offs never pass a
    /// project alias or hostname as `--profile`).
    public let settingsProfile: String?
    public let loginHost: String
    public let freshness: Freshness
    public let deadlineUnix: UInt64?
    public let deadlineBasis: String?
    public let notifyEmailConfigured: Bool
    public let note: String?
    /// Root of the first tracked project polled through this session: the
    /// folder a sign-in runs in, so a settings profile defined by that
    /// project resolves (`project_root`); `nil` from an older poller.
    public let projectRoot: String?
    /// `deadlineUnix` is an estimate (the end of an assumed SSH
    /// `ControlPersist` window after the last poll), not a measured expiry
    /// (`deadline_is_estimate`). Absent or `false` when the deadline is the
    /// configured keepalive cap.
    public let deadlineIsEstimate: Bool?
    /// Rust-computed sign-in impact detail (`sign_in_detail` in `snapshot.rs`)
    /// for `auth_required` sessions; `nil` from older snapshots or live sessions.
    public let signInDetail: String?

    enum CodingKeys: String, CodingKey {
        case profile
        case settingsProfile = "settings_profile"
        case loginHost = "login_host"
        case freshness
        case deadlineUnix = "deadline_unix"
        case deadlineBasis = "deadline_basis"
        case notifyEmailConfigured = "notify_email_configured"
        case note
        case projectRoot = "project_root"
        case deadlineIsEstimate = "deadline_is_estimate"
        case signInDetail = "sign_in_detail"
    }

    /// `settings.toml` profile to pass as `--profile`, if any (mirrors
    /// `ClusterSessionSnapshot::effective_settings_profile` in `snapshot.rs`).
    public var effectiveSettingsProfile: String? {
        if let sp = settingsProfile, !sp.isEmpty { return sp }
        guard !profile.isEmpty, profile != loginHost else { return nil }
        return profile
    }
}

public struct FleetCounts: Codable, Sendable, Equatable {
    public let actionRequired: Int
    public let degraded: Int
    public let progressing: Int
    public let healthy: Int
    public let completedUnseen: Int
    public let authRequiredClusters: Int

    enum CodingKeys: String, CodingKey {
        case actionRequired = "action_required"
        case degraded
        case progressing
        case healthy
        case completedUnseen = "completed_unseen"
        case authRequiredClusters = "auth_required_clusters"
    }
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

/// One tracked project of `projects.toml` as the last poll saw it
/// (`ProjectStatusSnapshot` in `snapshot.rs`).
public struct ProjectStatus: Codable, Sendable, Equatable {
    public let alias: String
    public let projectRoot: String
    public let composeFile: String?
    public let profile: String?
    public let remote: String?
    public let state: ProjectPollState
    /// When `jobs list` last succeeded for the project; `nil` if never.
    public let lastSuccessUnix: UInt64?
    /// Whether the next automatic poll queries the project; `false` while
    /// the keepalive policy pauses it (new jobs then need a refresh).
    public let automaticPolling: Bool
    /// Another entry of `projects.toml` has the same alias.
    public let duplicateAlias: Bool
    /// Why the project is not live (sanitized, at most 160 characters).
    public let note: String?
    /// Local directories to watch for state changes, resolved by Rust via
    /// `hpc-compose context --format json` (`watch_paths` in `snapshot.rs`);
    /// `nil` or empty from older snapshots or for remote projects.
    public let watchPaths: [String]?

    enum CodingKeys: String, CodingKey {
        case alias
        case projectRoot = "project_root"
        case composeFile = "compose_file"
        case profile
        case remote
        case state
        case lastSuccessUnix = "last_success_unix"
        case automaticPolling = "automatic_polling"
        case duplicateAlias = "duplicate_alias"
        case note
        case watchPaths = "watch_paths"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        alias = try c.decode(String.self, forKey: .alias)
        projectRoot = try c.decode(String.self, forKey: .projectRoot)
        composeFile = c.lenient(String.self, forKey: .composeFile)
        profile = c.lenient(String.self, forKey: .profile)
        remote = c.lenient(String.self, forKey: .remote)
        state = try c.decode(ProjectPollState.self, forKey: .state)
        lastSuccessUnix = c.lenient(UInt64.self, forKey: .lastSuccessUnix)
        automaticPolling = c.lenient(Bool.self, forKey: .automaticPolling) ?? true
        duplicateAlias = c.lenient(Bool.self, forKey: .duplicateAlias) ?? false
        note = c.lenient(String.self, forKey: .note)
        watchPaths = c.lenient([String].self, forKey: .watchPaths)
    }

    /// `ml-train`, or `ml-train (/work/ml)` when another project has the
    /// same alias (`ml-train (/work/ml, gpu.yaml)` with a Compose file of
    /// its own).
    public var label: String {
        guard duplicateAlias else { return alias }
        return "\(alias) (\(([projectRoot] + [composeFile].compactMap { $0 }).joined(separator: ", ")))"
    }

    /// Where the project's jobs run: the profile, the login host, or this
    /// machine.
    public var placement: String {
        if let profile, !profile.isEmpty { return profile }
        if let remote, !remote.isEmpty { return remote }
        return "this machine"
    }
}

public struct BarSnapshot: Codable, Sendable, Equatable {
    public let schemaVersion: Int
    public let generatedAtUnix: UInt64
    public let pollIntervalSeconds: UInt64
    public let worstAttention: VisualAttention
    public let fleetFreshness: Freshness
    /// Rust-computed fleet-level `PetState` at `generated_at_unix`
    /// (`pet_state` in `snapshot.rs`); `nil` from older snapshots.
    public let petState: PetState?
    /// Counts over `jobs`; recomputed here when the file listed a job twice.
    public let counts: FleetCounts
    /// One card per job (see `reconcileJobCards`), in file order.
    public let jobs: [JobCardSnapshot]
    /// Cards of the file left out because another card described the same job.
    public let droppedDuplicateJobs: Int
    public let sessions: [ClusterSessionSnapshot]
    /// Wake-after-sleep events coalesced into this poll (`coalesced_wake_events`
    /// in `snapshot.rs`).
    public let coalescedWakeEvents: Int
    /// Latest active snooze expiry across tracked jobs (`snoozed_until_unix`
    /// in `snapshot.rs`).
    public let snoozedUntilUnix: UInt64?
    /// Recent alert transitions, newest first.
    public let transitions: [AlertTransition]
    /// Recent cluster sign-in changes, newest first.
    public let sessionTransitions: [SessionTransition]
    /// The alerts the ledger released to the alert sinks in the last ten
    /// minutes, newest first (`banner_alerts` in `snapshot.rs`). `nil` when
    /// the snapshot has no such field, which is how an `hpc-compose-bar`
    /// that does not record released alerts writes it; a current one always
    /// writes the field, empty when nothing was released.
    public let bannerAlerts: [BannerAlert]?
    /// Earliest Unix timestamp at which a quiet-hours or flap-guard deferred
    /// alert can be released (`next_deferred_release_unix` in `snapshot.rs`).
    public let nextDeferredReleaseUnix: UInt64?
    /// What monitoring can say as a whole; `nil` from an older poller.
    public let monitoringState: MonitoringState?
    /// Every tracked project with its poll state, in `projects.toml` order;
    /// empty from an older poller.
    public let projects: [ProjectStatus]
    /// Newest successful `jobs list` of any project; `nil` if none ever
    /// succeeded (or from an older poller).
    public let lastSuccessUnix: UInt64?
    /// Fabricated example data written by `hpc-compose-bar poll --demo`: no
    /// job in it exists, so hand-offs and job control are off. The next
    /// ordinary poll brings the user's own snapshot back.
    public let demo: Bool
    /// Age after which a collector's latest reading counts as old
    /// (`telemetry_stale_after_seconds`); see `telemetryStaleAfterSeconds`.
    public let telemetryStaleAfterSeconds: UInt64?

    enum CodingKeys: String, CodingKey {
        case schemaVersion = "schema_version"
        case generatedAtUnix = "generated_at_unix"
        case pollIntervalSeconds = "poll_interval_seconds"
        case worstAttention = "worst_attention"
        case fleetFreshness = "fleet_freshness"
        case petState = "pet_state"
        case counts
        case jobs
        case sessions
        case coalescedWakeEvents = "coalesced_wake_events"
        case snoozedUntilUnix = "snoozed_until_unix"
        case transitions
        case sessionTransitions = "session_transitions"
        case bannerAlerts = "banner_alerts"
        case nextDeferredReleaseUnix = "next_deferred_release_unix"
        case monitoringState = "monitoring_state"
        case projects
        case lastSuccessUnix = "last_success_unix"
        case demo
        case telemetryStaleAfterSeconds = "telemetry_stale_after_seconds"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        schemaVersion = try c.decode(Int.self, forKey: .schemaVersion)
        generatedAtUnix = try c.decode(UInt64.self, forKey: .generatedAtUnix)
        pollIntervalSeconds = try c.decode(UInt64.self, forKey: .pollIntervalSeconds)
        fleetFreshness = try c.decode(Freshness.self, forKey: .fleetFreshness)
        let fileCounts = try c.decode(FleetCounts.self, forKey: .counts)
        let fileWorst = try c.decode(VisualAttention.self, forKey: .worstAttention)
        // A job listed twice (a project's earlier cards carried forward, or
        // two projects listing one job) is shown, counted, and acted on once.
        let reconciled = reconcileJobCards(try c.decode([JobCardSnapshot].self, forKey: .jobs))
        jobs = reconciled.jobs
        droppedDuplicateJobs = reconciled.droppedDuplicates
        if reconciled.droppedDuplicates > 0 {
            (worstAttention, counts) = fleetCounts(of: jobs, authRequiredClusters: fileCounts.authRequiredClusters)
            petState = nil
        } else {
            (worstAttention, counts) = (fileWorst, fileCounts)
            petState = c.lenient(PetState.self, forKey: .petState)
        }
        sessions = try c.decode([ClusterSessionSnapshot].self, forKey: .sessions)
        coalescedWakeEvents = c.lenient(Int.self, forKey: .coalescedWakeEvents) ?? 0
        snoozedUntilUnix = c.lenient(UInt64.self, forKey: .snoozedUntilUnix)
        // Transitions are advisory: one this app does not understand (for
        // example a newer kind) is skipped on its own and never hides the
        // jobs or the other transitions.
        transitions = (try? c.decodeIfPresent(LossyArray<AlertTransition>.self, forKey: .transitions))?
            .elements ?? []
        sessionTransitions = (try? c.decodeIfPresent(
            LossyArray<SessionTransition>.self,
            forKey: .sessionTransitions
        ))?.elements ?? []
        // Only a snapshot without the field falls back to banners from the
        // transitions. A field this app cannot read (not an array, or an
        // element of another shape) still says that the poller records what
        // the ledger released, so the unreadable part posts no banner rather
        // than one the ledger may have held back.
        bannerAlerts = c.contains(.bannerAlerts)
            ? c.lenient(LossyArray<BannerAlert>.self, forKey: .bannerAlerts)?.elements ?? []
            : nil
        nextDeferredReleaseUnix = c.lenient(UInt64.self, forKey: .nextDeferredReleaseUnix)
        // A state or project this version does not know is left out on its
        // own; the jobs and the other projects still show.
        monitoringState = c.lenient(MonitoringState.self, forKey: .monitoringState)
        projects = c.lenient(LossyArray<ProjectStatus>.self, forKey: .projects)?.elements ?? []
        lastSuccessUnix = c.lenient(UInt64.self, forKey: .lastSuccessUnix)
        demo = c.lenient(Bool.self, forKey: .demo) ?? false
        telemetryStaleAfterSeconds = c.lenient(UInt64.self, forKey: .telemetryStaleAfterSeconds)
            .flatMap { $0 > 0 ? $0 : nil }
    }

    /// The native banners this snapshot calls for, oldest first, given the
    /// keys of the banners already `announced` and of the toasts already
    /// `acknowledged`.
    ///
    /// A snapshot that lists the alerts the ledger released (`bannerAlerts`
    /// is not `nil`, even when it is empty) gets its banners from that list
    /// only: one per alert that `wantsBanner` and whose `id` is not in
    /// `announced`. Its transitions post nothing, so quiet hours, the flap
    /// guard, the array rate limit, and held-back delivery apply to banners
    /// as to every other alert sink.
    ///
    /// A snapshot without the list falls back to its transitions: one banner
    /// per job or session transition that `wantsBanner` and is neither
    /// announced nor acknowledged.
    public func bannersToPost(announced: [String], acknowledged: [String]) -> [BannerRequest] {
        var known = Set(announced)
        guard let bannerAlerts else {
            known.formUnion(acknowledged)
            let jobBanners = transitions.reversed()
                .filter { $0.wantsBanner && known.insert($0.id).inserted }
                .map { transition in
                    BannerRequest(
                        id: transition.id,
                        title: transition.title,
                        body: transition.body,
                        thread: transition.cardKey,
                        cardKey: transition.cardKey,
                        sound: transition.urgent,
                        // An urgent degradation needs action; no snooze mutes it.
                        dismissal: transition.urgent && transition.kind == .degraded
                            ? nil : AlertDismissal(alertKind: "job.\(transition.kind.rawValue)"),
                        atUnix: transition.atUnix
                    )
                }
            let sessionBanners = sessionTransitions.reversed()
                .filter { $0.wantsBanner && known.insert($0.id).inserted }
                .map { transition in
                    BannerRequest(
                        id: transition.id,
                        title: transition.title,
                        body: transition.body,
                        thread: "session|\(transition.sessionKey)",
                        cardKey: "",
                        sound: false,
                        atUnix: transition.atUnix
                    )
                }
            return jobBanners + sessionBanners
        }
        return bannerAlerts.reversed()
            .filter { $0.wantsBanner && known.insert($0.id).inserted }
            .map { alert in
                let cardKey = alert.jobCardKey.flatMap { $0.isEmpty ? nil : $0 }
                let candidateDismissal = AlertDismissal(alertKind: alert.kind)
                // A coalesced burst names one job and counts the rest; its button
                // would silently cover only the first. Alerts without a card key
                // cannot target a job, and urgent alerts cannot be snoozed.
                let dismissal: AlertDismissal? = (
                    cardKey != nil
                        && !alert.body.hasSuffix(" more)")
                        && !(candidateDismissal == .snooze && alert.urgent)
                ) ? candidateDismissal : nil
                return BannerRequest(
                    id: alert.id,
                    title: alert.title,
                    body: alert.body,
                    thread: cardKey ?? alert.sessionKey.map { "session|\($0)" } ?? alert.id,
                    cardKey: cardKey ?? "",
                    sound: alert.urgent,
                    dismissal: dismissal,
                    atUnix: alert.releasedAtUnix
                )
            }
    }

    /// Banners to post whose timestamp is within `maxAgeSeconds` of `nowUnix`
    /// (prevents replaying expired alerts from a stale cached snapshot on launch).
    public func bannersToPost(
        announced: [String],
        acknowledged: [String],
        nowUnix: UInt64,
        maxAgeSeconds: UInt64
    ) -> [BannerRequest] {
        guard nowUnix.saturatingSub(generatedAtUnix) <= maxAgeSeconds else { return [] }
        return bannersToPost(announced: announced, acknowledged: acknowledged).filter { banner in
            nowUnix.saturatingSub(banner.atUnix) <= maxAgeSeconds
        }
    }

    /// Earliest Unix timestamp at which this snapshot becomes stale
    /// (`generatedAtUnix + max(10, 2 * effectiveInterval) + 1`, saturating).
    public func staleDeadlineUnix(pollIntervalOverride: UInt64? = nil) -> UInt64 {
        let interval = max(pollIntervalSeconds, pollIntervalOverride ?? 0)
        let maxAge = max(10, interval.saturatingMul(2))
        return generatedAtUnix.saturatingAdd(maxAge).saturatingAdd(1)
    }

    /// Whether `nowUnix` is past this snapshot's freshness window (dead poller).
    public func isStale(nowUnix: UInt64, pollIntervalOverride: UInt64? = nil) -> Bool {
        let interval = max(pollIntervalSeconds, pollIntervalOverride ?? 0)
        let maxAge = max(10, interval.saturatingMul(2))
        return nowUnix.saturatingSub(generatedAtUnix) > maxAge
    }

    /// Mirrors `effective_freshness` in `snapshot.rs`: a needed sign-in and
    /// an offline fleet are kept as they are (an old snapshot never turns
    /// Offline into the milder Delayed); any other fleet freshness becomes
    /// `.stale` once the snapshot is older than two poll intervals.
    public func effectiveFreshness(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Freshness {
        if fleetFreshness == .authRequired || fleetFreshness == .offline { return fleetFreshness }
        if isStale(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride) {
            return .stale
        }
        return fleetFreshness
    }

    /// Effective freshness for one job card or cluster session: an item
    /// recorded as `.live` takes on an offline fleet, else a dead poller
    /// (`.stale`), while healthy clusters stay live when a different cluster
    /// needs a sign-in.
    public func effectiveItemFreshness(
        _ itemFreshness: Freshness,
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Freshness {
        guard itemFreshness == .live else { return itemFreshness }
        if fleetFreshness == .offline {
            return .offline
        }
        if isStale(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride) {
            return .stale
        }
        return .live
    }

    /// Sessions stably sorted with `.authRequired` first, then
    /// `.stale`/`.offline`, then `.live` (preserving snapshot order within
    /// each group) so a 4th+ cluster needing sign-in is never hidden.
    public func prioritizedSessions(
        nowUnix: UInt64? = nil,
        pollIntervalOverride: UInt64? = nil
    ) -> [ClusterSessionSnapshot] {
        func rank(_ session: ClusterSessionSnapshot) -> Int {
            let freshness = nowUnix.map {
                effectiveItemFreshness(
                    session.freshness,
                    nowUnix: $0,
                    pollIntervalOverride: pollIntervalOverride
                )
            } ?? session.freshness
            switch freshness {
            case .authRequired: return 0
            case .stale, .offline: return 1
            case .live: return 2
            }
        }
        return sessions.enumerated()
            .sorted { (rank($0.element), $0.offset) < (rank($1.element), $1.offset) }
            .map(\.element)
    }

    /// Running jobs polled through `session` (matching `settingsProfile` when
    /// present, or profile-less jobs on `loginHost`); mirrors `active_jobs_on`
    /// in `snapshot.rs`.
    public func activeJobs(on session: ClusterSessionSnapshot) -> Int {
        jobs.filter { job in
            guard !job.terminal, job.remote == session.loginHost else { return false }
            if let settingsProfile = session.settingsProfile {
                return job.profile == settingsProfile
            }
            return job.profile == nil || job.profile == session.profile
        }.count
    }

    /// Tracked projects polled through `session`, matched like
    /// `activeJobs(on:)`: on `loginHost`, by settings profile when the session
    /// has one, else profile-less projects on that host.
    public func projects(on session: ClusterSessionSnapshot) -> [ProjectStatus] {
        projects.filter { project in
            guard project.remote == session.loginHost else { return false }
            if let settingsProfile = session.settingsProfile {
                return project.profile == settingsProfile
            }
            return project.profile == nil
        }
    }

    /// How old the data behind this snapshot is (mirrors `fleet_data_age` in
    /// `render_text.rs`): since the oldest observation among jobs not observed
    /// live by the last poll, else since `lastSuccessUnix` (clamped to
    /// `generatedAtUnix`), falling back to `generatedAtUnix` only when the
    /// fleet is live or on legacy snapshots that do not record
    /// `monitoringState`/`lastSuccessUnix`. Returns `nil` when no poll has
    /// ever succeeded on a non-live modern snapshot.
    public func fleetDataAge(nowUnix: UInt64) -> UInt64? {
        if let oldestHollowJob = jobs
            .filter({ $0.freshness.isHollow })
            .compactMap(\.observedAtUnix)
            .min()
        {
            return nowUnix.saturatingSub(oldestHollowJob)
        }
        if let lastSuccess = lastSuccessUnix {
            return nowUnix.saturatingSub(min(lastSuccess, generatedAtUnix))
        }
        if fleetFreshness == .live || monitoringState == nil {
            return nowUnix.saturatingSub(generatedAtUnix)
        }
        return nil
    }

    /// Seconds until the next freshness, snooze-expiry, or menu-bar age-label
    /// change, or `nil` when no wakeup is needed at rest. Schedules age-label
    /// ticks from `fleetDataAge` immediately when `effectiveFreshness == .stale`,
    /// avoids minute wakeups for `.offline` and `.authRequired`, and wakes when
    /// the earliest future non-terminal job snooze expires even while polling is
    /// paused or manual.
    public func nextFreshnessTickDelay(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> UInt64? {
        let effective = effectiveFreshness(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
        let deadline = staleDeadlineUnix(pollIntervalOverride: pollIntervalOverride)
        let deadlineDelay: UInt64? = deadline > nowUnix ? deadline - nowUnix : nil
        let hasLiveItems = jobs.contains { $0.freshness == .live }
            || sessions.contains { $0.freshness == .live }
        let freshnessDelay: UInt64?
        switch effective {
        case .live:
            freshnessDelay = deadlineDelay
        case .stale:
            let ageDelay: UInt64? = jobs.contains { !$0.terminal }
                ? fleetDataAge(nowUnix: nowUnix).map { secondsUntilAgeLabelChanges(ageSeconds: $0) }
                : nil
            let itemStaleDelay: UInt64? = hasLiveItems ? deadlineDelay : nil
            switch (ageDelay, itemStaleDelay) {
            case let (a?, b?): freshnessDelay = min(a, b)
            case let (a?, nil): freshnessDelay = a
            case let (nil, b?): freshnessDelay = b
            case (nil, nil): freshnessDelay = nil
            }
        case .authRequired:
            freshnessDelay = hasLiveItems ? deadlineDelay : nil
        case .offline:
            freshnessDelay = nil
        }
        let snoozeDelay: UInt64? = jobs
            .filter { !$0.terminal }
            .compactMap(\.snoozedUntilUnix)
            .filter { $0 > nowUnix }
            .min()
            .map { $0 - nowUnix }
        switch (freshnessDelay, snoozeDelay) {
        case let (a?, b?): return min(a, b)
        case let (a?, nil): return a
        case let (nil, b?): return b
        case (nil, nil): return nil
        }
    }

    /// Header freshness pill copy for `freshness` at `nowUnix`, counting live
    /// cluster sessions with `effectiveItemFreshness` so the header stays
    /// consistent with the accounts footer when a poller stalls while another
    /// cluster needs sign-in.
    public func freshnessLabel(
        _ freshness: Freshness,
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> String {
        let dataAge = fleetDataAge(nowUnix: nowUnix)
        let ago: String? = dataAge.map { seconds in
            seconds < 2 ? "just now" : "\(shortAge(seconds)) ago"
        }
        let agoOrNever = ago ?? "never updated"
        // Without an active job this app polls only when the menu opens, so
        // an old snapshot then means resting, not delayed.
        let resting = freshness == .stale && !jobs.contains { !$0.terminal }
        if freshness == .live || resting, let state = monitoringState {
            let polled = projects.filter { $0.state == .live }.count
            switch state {
            case .active: break
            case .connectedIdle: if resting { return "Idle · last poll \(agoOrNever)" }
            case .partial: return "\(polled) of \(projects.count) projects updating · \(agoOrNever)"
            case .paused: return "Paused · \(agoOrNever)"
            case .unreachable: return "Unreachable · \(agoOrNever)"
            case .unreadable: return "Unreadable records · \(agoOrNever)"
            case .misconfigured: return "projects.toml invalid"
            case .noProjects: return "No projects tracked"
            case .firstSync: return "Waiting for the first poll"
            case .authRequired:
                return signInSummary(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
            }
        }
        switch freshness {
        case .live:
            let allLive = everySessionLive(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
            let prefix = allLive
                ? "Live"
                : liveSessionSummary(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
            return "\(prefix) · \(agoOrNever)"
        case .stale: return ago.map { "Delayed · \($0)" } ?? "Delayed · never updated"
        case .offline:
            guard lastSuccessUnix != nil || monitoringState == nil, let ago else {
                return "Offline · never updated"
            }
            return "Offline · last update \(ago)"
        case .authRequired:
            return signInSummary(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
        }
    }

    /// Resolves the `--profile` and `--project-root` for signing into a
    /// cluster session (`session`), or by `(displayProfile, loginHost)` from a
    /// session transition toast. When a settings profile is present, only jobs
    /// of that exact profile on `loginHost` match (never `job.profile == nil`);
    /// legacy alias-based profile-less fallback runs only when the session
    /// came from a legacy snapshot without `settingsProfile`.
    public func signInTarget(
        profile displayProfile: String,
        loginHost: String,
        session: ClusterSessionSnapshot? = nil
    ) -> SignInTarget {
        let matchedSession = session ?? sessions.first {
            $0.profile == displayProfile && $0.loginHost == loginHost
        }
        let hasExplicitSettingsProfile = matchedSession?.settingsProfile != nil
        let candidateProfile = matchedSession?.effectiveSettingsProfile
            ?? (displayProfile != loginHost && !displayProfile.isEmpty ? displayProfile : nil)
        let sessionRoot = matchedSession?.projectRoot.flatMap { $0.isEmpty ? nil : $0 }

        if let profile = candidateProfile {
            let profiledJobs = jobs.filter { $0.remote == loginHost && $0.profile == profile }
            if !profiledJobs.isEmpty || hasExplicitSettingsProfile {
                let root = sessionRoot ?? profiledJobs.first { !$0.projectRoot.isEmpty }?.projectRoot
                return SignInTarget(profile: profile, projectRoot: root)
            }
            // Legacy snapshot without `settings_profile`: a profile-less remote
            // project used its project alias as `session.profile`.
            let legacyProfileless = jobs.filter {
                $0.remote == loginHost && $0.profile == nil && $0.projectAlias == displayProfile
            }
            if !legacyProfileless.isEmpty {
                let root = sessionRoot ?? legacyProfileless.first { !$0.projectRoot.isEmpty }?.projectRoot
                return SignInTarget(profile: nil, projectRoot: root)
            }
            return SignInTarget(profile: profile, projectRoot: sessionRoot)
        }
        let profilelessJobs = jobs.filter { $0.remote == loginHost && $0.profile == nil }
        let root = sessionRoot ?? profilelessJobs.first { !$0.projectRoot.isEmpty }?.projectRoot
        return SignInTarget(profile: nil, projectRoot: root)
    }

    /// Project root to remember for `session`: the session's own `projectRoot`,
    /// else the first matching job's `projectRoot` on `loginHost` (requiring
    /// exact `job.profile == profile` when `effectiveSettingsProfile` is
    /// non-nil, and `job.profile == nil` otherwise).
    public func projectRoot(for session: ClusterSessionSnapshot) -> String? {
        if let root = session.projectRoot, !root.isEmpty { return root }
        if let profile = session.effectiveSettingsProfile {
            return jobs.first {
                $0.remote == session.loginHost && !$0.projectRoot.isEmpty && $0.profile == profile
            }?.projectRoot
        }
        return jobs.first {
            $0.remote == session.loginHost && !$0.projectRoot.isEmpty && $0.profile == nil
        }?.projectRoot
    }

    /// Automatic polling of the session stopped by the keepalive policy (no
    /// job runs there), as opposed to a cluster that could not be reached:
    /// every project on it is paused. A snapshot without projects falls back
    /// to the session's note.
    public func isPaused(_ session: ClusterSessionSnapshot) -> Bool {
        guard session.freshness != .live, session.freshness != .authRequired else { return false }
        let tracked = projects(on: session)
        if !tracked.isEmpty { return tracked.allSatisfy { $0.state == .paused } }
        return (session.note ?? "").contains("paused")
    }

    /// `2 jobs not updating · Slurm mail configured for 1`: uses Rust-computed
    /// `session.signInDetail` when present in `snapshot.json`, falling back to
    /// computing from active jobs for older snapshots.
    public func signInDetail(on session: ClusterSessionSnapshot) -> String {
        if let precomputed = session.signInDetail, !precomputed.isEmpty {
            return precomputed
        }
        let affected = jobs.filter { job in
            guard !job.terminal, job.remote == session.loginHost else { return false }
            if let settingsProfile = session.settingsProfile { return job.profile == settingsProfile }
            return job.profile == nil || job.profile == session.profile
        }
        guard monitoringState != nil, !affected.isEmpty else {
            return session.signInDetail(affectedJobs: affected.count)
        }
        let count = affected.count == 1 ? "1 job not updating" : "\(affected.count) jobs not updating"
        let mail = affected.filter { $0.notifyEmailConfigured == true }.count
        if mail == 0 { return count }
        return mail == affected.count
            ? "\(count) · Slurm mail configured"
            : "\(count) · Slurm mail configured for \(mail)"
    }

    /// Projects that the last poll did not update, in `projects.toml` order.
    public var projectsNotUpdating: [ProjectStatus] { projects.filter { $0.state != .live } }

    private var liveSessions: Int { sessions.filter { $0.freshness == .live }.count }

    private func effectiveLiveSessions(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Int {
        sessions.filter {
            effectiveItemFreshness(
                $0.freshness,
                nowUnix: nowUnix,
                pollIntervalOverride: pollIntervalOverride
            ) == .live
        }.count
    }

    /// Whether every cluster session is live. A cluster without running jobs
    /// does not hold the fleet's freshness back, so the fleet can count as
    /// live while one of its sessions is not.
    public var everySessionLive: Bool { liveSessions == sessions.count }

    /// Time-aware counterpart of `everySessionLive` using `effectiveItemFreshness`.
    public func everySessionLive(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Bool {
        effectiveLiveSessions(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride) == sessions.count
    }

    /// `2 of 3 clusters live`: stands in for `Live` while `everySessionLive`
    /// is false.
    public var liveSessionSummary: String { "\(liveSessions) of \(sessions.count) clusters live" }

    /// Time-aware counterpart of `liveSessionSummary` using `effectiveItemFreshness`.
    public func liveSessionSummary(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> String {
        let count = effectiveLiveSessions(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
        return "\(count) of \(sessions.count) clusters live"
    }

    /// `Sign-in needed · 2 of 3 clusters live`: how many cluster sessions are
    /// live while at least one needs a sign-in.
    public var signInSummary: String {
        guard !sessions.isEmpty else { return "Sign-in needed" }
        return "Sign-in needed · \(liveSessionSummary)"
    }

    /// Time-aware counterpart of `signInSummary` so stale snapshots never claim
    /// dead clusters are still live while the accounts footer shows 0 connected.
    public func signInSummary(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> String {
        guard !sessions.isEmpty else { return "Sign-in needed" }
        return "Sign-in needed · \(liveSessionSummary(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride))"
    }
}

/// Resolved `--profile` and `--project-root` for signing into a cluster session.
public struct SignInTarget: Equatable, Sendable {
    public let profile: String?
    public let projectRoot: String?

    public init(profile: String?, projectRoot: String?) {
        self.profile = profile
        self.projectRoot = projectRoot
    }
}

public extension ClusterSessionSnapshot {
    /// `horeka · sign-in needed`: title of the cluster's sign-in banner.
    var signInTitle: String { "\(profile) · sign-in needed" }

    /// `2 jobs not updating · Slurm mail configured`: what the missing
    /// sign-in means for the cluster's `affectedJobs` running jobs. The mail
    /// clause appears only when Slurm mail is configured for a project on the
    /// cluster and a job could send any.
    func signInDetail(affectedJobs: Int) -> String {
        guard affectedJobs > 0 else { return "no running jobs affected" }
        let jobs = affectedJobs == 1 ? "1 job not updating" : "\(affectedJobs) jobs not updating"
        return notifyEmailConfigured ? "\(jobs) · Slurm mail configured" : jobs
    }

    /// Whether `deadlineUnix` is the poller's estimate of when the shared
    /// SSH connection closes rather than the configured keepalive cap: as
    /// `deadline_is_estimate` says, and always for a deadline of another
    /// basis (only a keepalive cap is ever exact).
    var isDeadlineEstimate: Bool { deadlineIsEstimate == true || deadlineBasis != "keepalive_cap" }

    /// `session may expire in ~9m` while `deadlineUnix` is the poller's
    /// estimate of when the shared SSH connection closes (about ten minutes
    /// after the last poll), `auto-refresh until 18:40` when it is the
    /// configured keepalive cap. Never a measured expiry.
    func connectionDeadline(nowUnix: UInt64, timeZone: TimeZone = .current) -> String? {
        guard let deadline = deadlineUnix, deadline > nowUnix else { return nil }
        if isDeadlineEstimate {
            return "session may expire in ~\(formatSessionCountdown(remainingSeconds: deadline - nowUnix))"
        }
        return "auto-refresh until \(formatObservedAtTime(deadline, timeZone: timeZone))"
    }

    /// Tooltip for `connectionDeadline`.
    var connectionDeadlineHelp: String {
        isDeadlineEstimate
            ? "Estimated: the shared SSH connection to \(loginHost) closes about 10 minutes after the last poll; not a measured ticket expiry"
            : "Automatic polling of \(loginHost) stops when the configured keepalive cap ends"
    }
}

/// Middle-ellipsizes job names keeping the seed/tail (never call on job IDs).
public func middleEllipsis(_ raw: String, maxChars: Int) -> String {
    let chars = Array(raw)
    guard chars.count > maxChars, maxChars >= 5 else { return raw }
    let budget = maxChars - 1
    let tailLen = max(2, budget / 2)
    let headLen = max(1, budget - tailLen)
    return String(chars.prefix(headLen)) + "…" + String(chars.suffix(tailLen))
}

/// Formats remaining countdown as `2h 14m` (switching to `1:42` under 2 min).
public func formatSessionCountdown(remainingSeconds: UInt64) -> String {
    if remainingSeconds < 120 {
        let m = remainingSeconds / 60
        let s = remainingSeconds % 60
        return String(format: "%d:%02d", m, s)
    }
    let hours = remainingSeconds / 3600
    let mins = (remainingSeconds % 3600) / 60
    if hours > 0 {
        return "\(hours)h \(mins)m"
    }
    return "\(mins)m"
}

/// Mirrors `format_exit_status` in `snapshot.rs`: exit codes above 128 follow
/// the Linux `128 + signal` convention (`exit 137 (SIGKILL)`).
public func formatExitStatus(_ code: Int) -> String {
    "exit \(exitCodeWithSignal(code))"
}

/// Mirrors `exit_code_with_signal` in `snapshot.rs`: an exit code with its
/// decoded signal, if any (`137 (SIGKILL)`, `1`).
public func exitCodeWithSignal(_ code: Int) -> String {
    let signal: String?
    switch code {
    case 129: signal = "SIGHUP"
    case 130: signal = "SIGINT"
    case 131: signal = "SIGQUIT"
    case 134: signal = "SIGABRT"
    case 135: signal = "SIGBUS"
    case 136: signal = "SIGFPE"
    case 137: signal = "SIGKILL"
    case 139: signal = "SIGSEGV"
    case 141: signal = "SIGPIPE"
    case 143: signal = "SIGTERM"
    default: signal = nil
    }
    return signal.map { "\(code) (\($0))" } ?? "\(code)"
}

public extension UInt64 {
    func saturatingAdd(_ other: UInt64) -> UInt64 {
        let (result, overflow) = addingReportingOverflow(other)
        return overflow ? .max : result
    }

    func saturatingMul(_ other: UInt64) -> UInt64 {
        let (result, overflow) = multipliedReportingOverflow(by: other)
        return overflow ? .max : result
    }

    func saturatingSub(_ other: UInt64) -> UInt64 {
        self > other ? self - other : 0
    }
}

/// Non-trapping Unix timestamp in whole seconds (clamped to `0...UInt64.max`).
public func unixTimestamp(_ date: Date = Date()) -> UInt64 {
    let seconds = date.timeIntervalSince1970
    guard seconds.isFinite, seconds > 0 else { return 0 }
    if seconds >= Double(UInt64.max) { return UInt64.max }
    return UInt64(seconds)
}

/// Formats telemetry uptime as a whole percentage without rounding a sub-100%
/// reading up to `100%` (so `99.6%` displays as `99%`).
public func formatTelemetryUptimePct(_ pct: Double) -> String {
    guard pct.isFinite else { return "0%" }
    let clamped = min(max(pct, 0), 100)
    let whole = clamped < 100 ? Int(floor(clamped)) : 100
    return "\(whole)%"
}

/// Human-readable durations matching `time_util::format_duration_human`:
/// two most significant units, padding the minor unit to two digits only when
/// both units are printed (`45s`, `6m 05s`, `4h`, `1h 32m`, `2d 03h`).
public func formatDuration(_ seconds: UInt64) -> String {
    if seconds < 60 { return "\(seconds)s" }
    let secondsPerHour: UInt64 = 3600
    let secondsPerDay: UInt64 = 86_400
    let major: UInt64
    let minor: UInt64
    let majorUnit: String
    let minorUnit: String
    if seconds < secondsPerHour {
        (major, minor, majorUnit, minorUnit) = (seconds / 60, seconds % 60, "m", "s")
    } else if seconds < secondsPerDay {
        (major, minor, majorUnit, minorUnit) = (
            seconds / secondsPerHour, (seconds % secondsPerHour) / 60, "h", "m"
        )
    } else {
        (major, minor, majorUnit, minorUnit) = (
            seconds / secondsPerDay, (seconds % secondsPerDay) / secondsPerHour, "d", "h"
        )
    }
    if minor == 0 { return "\(major)\(majorUnit)" }
    return "\(major)\(majorUnit) " + String(format: "%02d", Int(minor)) + minorUnit
}

/// The span pattern findings were computed over, rounded to whole minutes
/// and never less than one: `15 min`, `1 min`, `1h`, `1h 30m` (mirrors
/// `format_insight_window` in `snapshot.rs`).
public func formatInsightWindow(_ seconds: UInt64) -> String {
    let minutes = max(1, seconds.saturatingAdd(30) / 60)
    if minutes < 60 { return "\(minutes) min" }
    let hours = minutes / 60
    let rem = minutes % 60
    if rem == 0 { return "\(hours)h" }
    return "\(hours)h " + String(format: "%02d", Int(rem)) + "m"
}

/// Slots a utilization history spans (`GPU_UTIL_HISTORY_MAX` in
/// `snapshot.rs`). Every sparkline is this many slots wide, so the time
/// scale is the same on every card.
public let utilizationHistorySlots = 30

/// `samples` placed in the last of `slots` history slots: the newest sample
/// sits in the last slot and the slots before a short history stay empty
/// (`nil`). Only the newest `slots` samples of a longer history are kept.
public func alignedToHistorySlots(_ samples: [UInt8?], slots: Int = utilizationHistorySlots) -> [UInt8?] {
    let newest = samples.suffix(slots)
    return Array(repeating: nil, count: slots - newest.count) + newest
}

/// The time every sparkline stands for, whatever the sampler's slot spacing:
/// a shorter history starts further right, a longer one is cut to it. The
/// pattern findings are computed over the same span.
public let sparklineWindowSeconds: UInt64 = 15 * 60

/// Power draw with three significant digits from one kilowatt up
/// (`1.14 kW`, `12.3 kW`, `123 kW`), else whole watts (`432 W`), so the
/// reading never outgrows a fixed-width column.
public func formatPower(watts: Double) -> String {
    if watts >= 100_000 { return String(format: "%.0f kW", watts / 1000) }
    if watts >= 10_000 { return String(format: "%.1f kW", watts / 1000) }
    if watts >= 1000 { return String(format: "%.2f kW", watts / 1000) }
    return String(format: "%.0f W", watts)
}

/// `text` with the spaces inside each ` · `-separated clause made
/// non-breaking, so a wrapped line breaks after a separator and never parts
/// a number from its unit (`… · 74% GPU ·` / `4.09 kW — click to inspect!`).
/// The separator stays attached to the clause before it, so no line starts
/// with `·`. A clause longer than `longestKeptClause` characters stays
/// breakable, since it may not fit on one line.
public func breakingBetweenClauses(_ text: String, longestKeptClause: Int = 30) -> String {
    text.components(separatedBy: " · ").map { clause in
        clause.count <= longestKeptClause
            ? clause.replacingOccurrences(of: " ", with: "\u{00A0}")
            : clause
    }.joined(separator: "\u{00A0}· ")
}

/// GPU memory for a cell whose caption names the unit: `68.4/80`,
/// `623.4/640`, `1234/1280`. Whole numbers drop the decimal, and so does
/// every number once the total has four digits, so the widest value has nine
/// characters.
public func formatGiBValue(used: Double, total: Double?) -> String {
    let wide = (total ?? used) >= 999.95
    func compact(_ v: Double) -> String {
        wide || v.rounded() == v ? String(format: "%.0f", v) : String(format: "%.1f", v)
    }
    guard let total else { return compact(used) }
    return "\(compact(used))/\(compact(total))"
}

/// GPU memory as `68.4/80 GiB` (whole numbers drop the decimal).
public func formatGiB(used: Double, total: Double?) -> String {
    func compact(_ v: Double) -> String {
        v.rounded() == v ? String(format: "%.0f", v) : String(format: "%.1f", v)
    }
    guard let total else { return "\(compact(used)) GiB" }
    return "\(compact(used))/\(compact(total)) GiB"
}

/// Fleet-wide glance for the status item tooltip, the fleet summary, and the
/// pet's tooltip. GPU and power aggregate only live, fully observed running
/// jobs whose GPU readings are current at poll time, so a job with silent
/// nodes or a stalled GPU collector never skews the fleet numbers; how many
/// jobs contributed is kept alongside. The GPU percentage is the mean over
/// GPUs, not over jobs: each job counts with its GPU count (as one GPU while
/// the count is unknown), so eight GPUs at 90 % and one at 10 % read 81 %.
public struct FleetGlance: Equatable, Sendable {
    /// Jobs that are not finished: running and queued.
    public let activeJobs: Int
    public let runningJobs: Int
    public let queuedJobs: Int
    public let degradedJobs: Int
    /// Jobs that need operator action (failed or blocked).
    public let alerts: Int
    public let gpuUtilPct: Double?
    public let powerW: Double?
    /// Running jobs that report GPU telemetry, and how many of them the GPU
    /// and power totals include.
    public let gpuJobsReporting: Int
    public let gpuJobsCounted: Int
    /// Reporting jobs with silent nodes, whose totals would be too low.
    public let gpuJobsPartial: Int
    /// GPUs behind `gpuUtilPct` (one per job whose GPU count is unknown).
    public let gpusCounted: Int
    /// Clusters that run active jobs, sorted: the settings profile, else the
    /// remote host. This machine is not a cluster.
    public let activeClusters: [String]
    /// Whether an active job runs on this machine.
    public let hasLocalJobs: Bool
    /// What monitoring can say as a whole (`BarSnapshot.monitoringState`).
    public let monitoringState: MonitoringState?

    /// `nowUnix` (the snapshot's generation time by default) is the time
    /// the readings' ages are taken at; with it, only jobs still live at
    /// that time count (`pollIntervalOverride` as in `isStale`).
    public init(snapshot: BarSnapshot?, nowUnix: UInt64? = nil, pollIntervalOverride: UInt64? = nil) {
        let jobs = snapshot?.jobs ?? []
        let active = jobs.filter { !$0.terminal }
        activeJobs = active.count
        runningJobs = active.filter { $0.lifecycle == .running }.count
        queuedJobs = active.filter { $0.lifecycle == .queued }.count
        degradedJobs = active.filter { $0.attention == .degraded }.count
        alerts = jobs.filter { $0.attention == .actionRequired }.count
        let now = max(nowUnix ?? 0, snapshot?.generatedAtUnix ?? 0)
        let threshold = snapshot?.telemetryStaleAfterSeconds
        let reporting = active.filter { $0.lifecycle == .running && $0.reportsGpuTelemetry }
        // Live as of now: an offline fleet or a dead poller makes no job's
        // readings current, whatever the job card was written as.
        func liveNow(_ job: JobCardSnapshot) -> Bool {
            guard let snapshot, let nowUnix else { return job.freshness == .live }
            return snapshot.effectiveItemFreshness(
                job.freshness,
                nowUnix: nowUnix,
                pollIntervalOverride: pollIntervalOverride
            ) == .live
        }
        let observed = reporting.filter {
            $0.isFullyObserved && liveNow($0)
                && !$0.readingsAge(nowUnix: now, staleAfterSeconds: threshold).gpuExpired
        }
        let gpus = observed.compactMap { job -> (pct: Double, count: Double)? in
            guard let pct = job.telemetry?.gpuUtilPct ?? job.gpuUtilPct else { return nil }
            return (pct, Double(job.telemetry?.gpuCount ?? 1))
        }
        gpuUtilPct = gpus.isEmpty
            ? nil
            : gpus.reduce(0) { $0 + $1.pct * $1.count } / gpus.reduce(0) { $0 + $1.count }
        let powers = observed.compactMap { $0.telemetry?.powerW }
        powerW = powers.isEmpty ? nil : powers.reduce(0, +)
        gpuJobsReporting = reporting.count
        gpuJobsCounted = observed.count
        gpuJobsPartial = reporting.filter { !$0.isFullyObserved }.count
        gpusCounted = Int(gpus.reduce(0) { $0 + $1.count })
        activeClusters = Set(active.compactMap(\.clusterName)).sorted()
        hasLocalJobs = active.contains { $0.clusterName == nil }
        monitoringState = snapshot?.monitoringState
    }

    /// Every project was polled in the last poll (or the poller does not
    /// report its projects).
    public var everyProjectPolled: Bool { monitoringState?.everyProjectPolled ?? true }

    /// The monitoring state when it qualifies what the jobs say: some or all
    /// projects did not update (`nil` while every project was polled).
    private var monitoringCaveat: String? {
        guard let monitoringState, !monitoringState.everyProjectPolled else { return nil }
        return monitoringState.summary
    }

    /// `2 running · 1 queued`: the active jobs by life cycle; `no active
    /// jobs` without any.
    public var activeBreakdown: String {
        guard activeJobs > 0 else { return "no active jobs" }
        var parts: [String] = []
        if runningJobs > 0 { parts.append("\(runningJobs) running") }
        if queuedJobs > 0 { parts.append("\(queuedJobs) queued") }
        let other = activeJobs - runningJobs - queuedJobs
        if other > 0 { parts.append("\(other) other") }
        return parts.joined(separator: " · ")
    }

    /// `from 2 of 3 jobs`: shown when the GPU and power totals leave out a
    /// running GPU job (silent nodes, old readings, or not observed live).
    public var contributorNote: String? {
        guard gpuJobsReporting > 0, gpuJobsCounted < gpuJobsReporting else { return nil }
        return "from \(gpuJobsCounted) of \(gpuJobsReporting) jobs"
    }

    /// `from 1 of 2 jobs (1 with partial readings left out)`: the note with
    /// the reason, where there is room for it.
    public var contributorDetail: String? {
        contributorNote.map { note in
            let left = gpuJobsReporting - gpuJobsCounted
            let why = gpuJobsPartial == left ? "partial" : (gpuJobsPartial == 0 ? "old" : "partial or old")
            return "\(note) (\(left) with \(why) readings left out)"
        }
    }

    /// Where the active jobs run. A single cluster is named (`haicore`);
    /// otherwise clusters are counted without the local machine: `2 clusters`,
    /// `1 cluster + local`, or `local only`.
    public var placement: String {
        let count = activeClusters.count
        let clusters = count == 1 ? "1 cluster" : "\(count) clusters"
        if count == 0 { return "local only" }
        if hasLocalJobs { return "\(clusters) + local" }
        return count == 1 ? activeClusters[0] : clusters
    }

    private var utilizationParts: [String] {
        var parts: [String] = []
        if let gpuUtilPct { parts.append(String(format: "%.0f%% GPU", gpuUtilPct)) }
        if let powerW { parts.append(formatPower(watts: powerW)) }
        return parts
    }

    /// `hpc-compose · 2 running (1 degraded) · 92% GPU · 1.14 kW · 1 alert`;
    /// with queued jobs `3 active: 2 running · 1 queued`; GPU totals that
    /// leave a job out say from how many (`… · 1.14 kW from 1 of 2 jobs`).
    /// `lastUpdateAge` (seconds) is named while the data is not live.
    public func tooltip(freshness: Freshness, lastUpdateAge: UInt64? = nil) -> String {
        var parts = ["hpc-compose"]
        if activeJobs == 0 {
            parts.append("no active jobs")
        } else {
            let jobs = runningJobs == activeJobs
                ? "\(activeJobs) running"
                : (runningJobs == 0 && queuedJobs == activeJobs
                    ? "\(activeJobs) queued"
                    : "\(activeJobs) active: \(activeBreakdown)")
            parts.append(degradedJobs > 0 ? "\(jobs) (\(degradedJobs) degraded)" : jobs)
            var utilization = utilizationParts
            if let note = contributorNote, !utilization.isEmpty {
                utilization[utilization.count - 1] += " \(note)"
            }
            parts += utilization
        }
        if alerts > 0 { parts.append(alerts == 1 ? "1 alert" : "\(alerts) alerts") }
        if freshness == .live, let caveat = monitoringCaveat { parts.append(caveat) }
        let age = lastUpdateAge.map { " (last update \(shortAge($0)) ago)" } ?? ""
        switch freshness {
        case .live: break
        case .stale: parts.append("data delayed\(age)")
        case .offline: parts.append("offline\(age)")
        case .authRequired: parts.append("sign-in needed")
        }
        return parts.joined(separator: " · ")
    }

    /// `2 active on haicore · 92% GPU · 1.14 kW` (`7 active on 2 clusters +
    /// local · …`, `1 active, local only · …`): the pet's tooltip.
    public var bubble: String {
        guard activeJobs > 0 else {
            if alerts > 0 {
                return alerts == 1 ? "1 job needs attention" : "\(alerts) jobs need attention"
            }
            // Quiet only when every project was polled; otherwise jobs there
            // are unknown, not absent.
            if let caveat = monitoringCaveat { return "No active jobs seen · \(caveat)" }
            return "All quiet — no active jobs"
        }
        let place = activeClusters.isEmpty ? ", \(placement)" : " on \(placement)"
        return (["\(activeJobs) active\(place)"] + utilizationParts).joined(separator: " · ")
    }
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
    private let fd: CInt
    private let source: DispatchSourceFileSystemObject?

    public init(directory: URL, onChange: @escaping @Sendable () -> Void) {
        self.fd = open(directory.path, O_EVTONLY)
        if self.fd >= 0 {
            let src = DispatchSource.makeFileSystemObjectSource(
                fileDescriptor: self.fd,
                eventMask: [.write, .rename, .attrib],
                queue: DispatchQueue.main
            )
            src.setEventHandler(handler: onChange)
            let fdCopy = self.fd
            src.setCancelHandler { close(fdCopy) }
            src.resume()
            self.source = src
        } else {
            self.source = nil
        }
    }

    deinit {
        source?.cancel()
    }
}
