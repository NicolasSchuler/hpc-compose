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
    public let phaseAtFailure: String?
    public let verifyVerdict: String?
    public let timeline: [PostMortemEventRow]
    /// Supervisor events as pre-formatted by hpc-compose, oldest first; shown
    /// verbatim (`event_chain` in `snapshot.rs`).
    public let eventChain: [String]

    enum CodingKeys: String, CodingKey {
        case outcome
        case exitCode = "exit_code"
        case likelyCause = "likely_cause"
        case fix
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
        let settled = knownDependencies(service).allSatisfy { byName[$0]?.isSettled ?? true }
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

/// Cluster scope of a job: `profile`, else `remote`, else `"local"`.
func clusterScope(profile: String?, remote: String?) -> String {
    if let profile, !profile.isEmpty { return profile }
    if let remote, !remote.isEmpty { return remote }
    return "local"
}

/// Key of a job's card: the profile (else remote host, else `local`) and the
/// job ID. Mirrors `job_card_key` in `snapshot.rs`, which writes it into
/// `BannerAlert.jobCardKey`.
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

    enum CodingKeys: String, CodingKey {
        case id
        case kind
        case title
        case body
        case urgent
        case jobCardKey = "job_card_key"
        case sessionKey = "session_key"
        case releasedAtUnix = "released_at_unix"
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
    /// Whether the banner plays the notification sound: urgent alerts only.
    public let sound: Bool
    /// Unix timestamp when the underlying alert was released or transitioned.
    public let atUnix: UInt64

    public init(
        id: String,
        title: String,
        body: String,
        thread: String,
        cardKey: String,
        sound: Bool,
        atUnix: UInt64 = 0
    ) {
        self.id = id
        self.title = title
        self.body = body
        self.thread = thread
        self.cardKey = cardKey
        self.sound = sound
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

public struct JobCardSnapshot: Codable, Sendable, Identifiable, Equatable {
    /// Job IDs only repeat across clusters, so profile (or remote host) is part of the key.
    public var id: String { jobCardKey(profile: profile, remote: remote, jobId: jobId) }
    /// Cluster name for display and confirmation prompts: `profile`, else `remote`, else `"local"`.
    public var clusterLabel: String { clusterScope(profile: profile, remote: remote) }
    public let jobId: String
    public let displayName: String
    public let projectAlias: String
    public let projectRoot: String
    public let profile: String?
    public let remote: String?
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
    public let telemetry: TelemetryBrief?
    public let services: [ServiceBrief]?

    enum CodingKeys: String, CodingKey {
        case jobId = "job_id"
        case displayName = "display_name"
        case projectAlias = "project_alias"
        case projectRoot = "project_root"
        case profile
        case remote
        case schedulerState = "scheduler_state"
        case terminal
        case attention
        case freshness
        case headline
        case reasons
        case reasonKinds = "reason_kinds"
        case observedAtUnix = "observed_at_unix"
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
        case telemetry
        case services
    }

    public var serviceRows: [ServiceBrief] { services ?? [] }

    /// Failed, or alive but degraded or in need of operator action.
    public var isAlert: Bool { attention == .actionRequired || attention == .degraded }

    /// Every expected node reports telemetry (0 expected means unknown).
    public var isFullyObserved: Bool { expectedNodes > 0 && observedNodes >= expectedNodes }

    /// First failing (non-collateral) event with an exit code.
    public var firstFailure: PostMortemEventRow? {
        postMortem?.timeline.first { !$0.collateral && $0.exitCode != nil }
    }

    /// Mirrors `failure_headline` in `snapshot.rs`, built only from structured
    /// fields. A finished job reads as scheduler state, decoded exit status,
    /// and the first failing service/node (`OUT_OF_MEMORY · exit 137 (SIGKILL)
    /// · vllm-server on node-01`); a job that is still running names its first
    /// failing service instead of presenting its scheduler state as the
    /// outcome (`vllm-server exited 137 (SIGKILL) on node-01 · job still running`).
    public var failureHeadline: String {
        guard let pm = postMortem else { return headline }
        if !terminal, let row = firstFailure, let code = row.exitCode {
            let place = row.node.map { " on \($0)" } ?? ""
            return "\(row.service) exited \(exitCodeWithSignal(code))\(place) · job still running"
        }
        var parts = [schedulerState]
        if let code = pm.exitCode { parts.append(formatExitStatus(code)) }
        if let row = firstFailure {
            parts.append(row.node.map { "\(row.service) on \($0)" } ?? row.service)
        }
        return parts.joined(separator: " · ")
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

    /// The time the full sparkline spans; `nil` while the slot spacing is
    /// unknown.
    public var historySpan: HistorySpan? {
        telemetry?.historyIntervalSeconds.flatMap { HistorySpan(intervalSeconds: $0) }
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

    enum CodingKeys: String, CodingKey {
        case profile
        case settingsProfile = "settings_profile"
        case loginHost = "login_host"
        case freshness
        case deadlineUnix = "deadline_unix"
        case deadlineBasis = "deadline_basis"
        case notifyEmailConfigured = "notify_email_configured"
        case note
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

public struct BarSnapshot: Codable, Sendable, Equatable {
    public let schemaVersion: Int
    public let generatedAtUnix: UInt64
    public let pollIntervalSeconds: UInt64
    public let worstAttention: VisualAttention
    public let fleetFreshness: Freshness
    public let counts: FleetCounts
    public let jobs: [JobCardSnapshot]
    public let sessions: [ClusterSessionSnapshot]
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

    enum CodingKeys: String, CodingKey {
        case schemaVersion = "schema_version"
        case generatedAtUnix = "generated_at_unix"
        case pollIntervalSeconds = "poll_interval_seconds"
        case worstAttention = "worst_attention"
        case fleetFreshness = "fleet_freshness"
        case counts
        case jobs
        case sessions
        case transitions
        case sessionTransitions = "session_transitions"
        case bannerAlerts = "banner_alerts"
        case nextDeferredReleaseUnix = "next_deferred_release_unix"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        schemaVersion = try c.decode(Int.self, forKey: .schemaVersion)
        generatedAtUnix = try c.decode(UInt64.self, forKey: .generatedAtUnix)
        pollIntervalSeconds = try c.decode(UInt64.self, forKey: .pollIntervalSeconds)
        worstAttention = try c.decode(VisualAttention.self, forKey: .worstAttention)
        fleetFreshness = try c.decode(Freshness.self, forKey: .fleetFreshness)
        counts = try c.decode(FleetCounts.self, forKey: .counts)
        jobs = try c.decode([JobCardSnapshot].self, forKey: .jobs)
        sessions = try c.decode([ClusterSessionSnapshot].self, forKey: .sessions)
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
                BannerRequest(
                    id: alert.id,
                    title: alert.title,
                    body: alert.body,
                    thread: alert.jobCardKey ?? alert.sessionKey.map { "session|\($0)" } ?? alert.id,
                    cardKey: alert.jobCardKey ?? "",
                    sound: alert.urgent,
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

    public func effectiveFreshness(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Freshness {
        if fleetFreshness == .authRequired { return .authRequired }
        if isStale(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride) {
            return .stale
        }
        return fleetFreshness
    }

    /// Effective freshness for one job card or cluster session: propagates a
    /// dead poller (or offline snapshot) onto items recorded as `.live` while
    /// keeping healthy clusters live when a different cluster needs sign-in.
    public func effectiveItemFreshness(
        _ itemFreshness: Freshness,
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Freshness {
        guard itemFreshness == .live else { return itemFreshness }
        if isStale(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride) {
            return .stale
        }
        if fleetFreshness == .offline {
            return .offline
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

    private var liveSessions: Int { sessions.filter { $0.freshness == .live }.count }

    /// Whether every cluster session is live. A cluster without running jobs
    /// does not hold the fleet's freshness back, so the fleet can count as
    /// live while one of its sessions is not.
    public var everySessionLive: Bool { liveSessions == sessions.count }

    /// `2/3 clusters live`: stands in for `Live` while `everySessionLive` is
    /// false.
    public var liveSessionSummary: String { "\(liveSessions)/\(sessions.count) clusters live" }

    /// `Sign-in needed · 2/3 live`: how many cluster sessions are live while
    /// at least one needs a sign-in.
    public var signInSummary: String {
        guard !sessions.isEmpty else { return "Sign-in needed" }
        return "Sign-in needed · \(liveSessions)/\(sessions.count) live"
    }
}

public extension ClusterSessionSnapshot {
    /// `horeka · sign-in needed`: title of the cluster's sign-in banner.
    var signInTitle: String { "\(profile) · sign-in needed" }

    /// `2 jobs not updating · Slurm mail still active`: what the missing
    /// sign-in means for the cluster's `affectedJobs` running jobs. The mail
    /// clause appears only when Slurm mail is configured for the cluster and
    /// a job could send any.
    func signInDetail(affectedJobs: Int) -> String {
        guard affectedJobs > 0 else { return "no running jobs affected" }
        let jobs = affectedJobs == 1 ? "1 job not updating" : "\(affectedJobs) jobs not updating"
        return notifyEmailConfigured ? "\(jobs) · Slurm mail still active" : jobs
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
/// and never less than one: `15 min`, `1 min`, `1h 30m` (mirrors
/// `format_insight_window` in `snapshot.rs`).
public func formatInsightWindow(_ seconds: UInt64) -> String {
    let minutes = max(1, seconds.saturatingAdd(30) / 60)
    if minutes < 60 { return "\(minutes) min" }
    return "\(minutes / 60)h " + String(format: "%02d", Int(minutes % 60)) + "m"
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

/// The time a full utilization history spans (slot spacing times slot count).
public struct HistorySpan: Equatable, Sendable {
    /// Caption over the sparkline: `2.5 MIN`, `15 MIN`, `45 S`, `1 H`.
    public let caption: String
    /// The same span in words: `2.5 minutes`, `45 seconds`, `1 hour`.
    public let spoken: String

    /// `nil` for a span that is zero or too long to be a history (a thousand
    /// days or more).
    public init?(intervalSeconds: UInt64, slots: Int = utilizationHistorySlots) {
        let seconds = Double(intervalSeconds) * Double(slots)
        let units: [(size: Double, limit: Double, caption: String, word: String)] = [
            (1, 60, "S", "second"),
            (60, 3600, "MIN", "minute"),
            (3600, 48 * 3600, "H", "hour"),
            (86400, 1000 * 86400, "D", "day"),
        ]
        guard seconds > 0, let unit = units.first(where: { seconds < $0.limit }) else { return nil }
        let value = (seconds / unit.size * 10).rounded() / 10
        let number = value.rounded() == value ? String(format: "%.0f", value) : String(format: "%.1f", value)
        caption = "\(number) \(unit.caption)"
        spoken = "\(number) \(unit.word)\(value == 1 ? "" : "s")"
    }
}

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

/// Fleet-wide glance for the status item tooltip and the pet's speech bubble.
/// GPU and power aggregate only live, fully observed active jobs, so a job
/// with silent nodes never skews the fleet numbers. The GPU percentage is the
/// mean over GPUs, not over jobs: each job counts with its GPU count (as one
/// GPU while the count is unknown), so eight GPUs at 90 % and one at 10 %
/// read 81 %.
public struct FleetGlance: Equatable, Sendable {
    public let activeJobs: Int
    public let degradedJobs: Int
    /// Jobs that need operator action (failed or blocked).
    public let alerts: Int
    public let gpuUtilPct: Double?
    public let powerW: Double?
    /// Profiles of the clusters that run active jobs, sorted. The local
    /// machine (jobs without a profile) is not a cluster.
    public let activeClusters: [String]
    /// Whether an active job runs on the local machine.
    public let hasLocalJobs: Bool

    public init(snapshot: BarSnapshot?) {
        let jobs = snapshot?.jobs ?? []
        let active = jobs.filter { !$0.terminal }
        activeJobs = active.count
        degradedJobs = active.filter { $0.attention == .degraded }.count
        alerts = jobs.filter { $0.attention == .actionRequired }.count
        let observed = active.filter { $0.isFullyObserved && $0.freshness == .live }
        let gpus = observed.compactMap { job -> (pct: Double, count: Double)? in
            guard let pct = job.telemetry?.gpuUtilPct ?? job.gpuUtilPct else { return nil }
            return (pct, Double(job.telemetry?.gpuCount ?? 1))
        }
        gpuUtilPct = gpus.isEmpty
            ? nil
            : gpus.reduce(0) { $0 + $1.pct * $1.count } / gpus.reduce(0) { $0 + $1.count }
        let powers = observed.compactMap { $0.telemetry?.powerW }
        powerW = powers.isEmpty ? nil : powers.reduce(0, +)
        activeClusters = Set(active.compactMap(\.profile)).sorted()
        hasLocalJobs = active.contains { $0.profile == nil }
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

    /// `hpc-compose · 2 running (1 degraded) · 92% GPU · 1.14 kW · 1 alert`.
    public func tooltip(freshness: Freshness) -> String {
        var parts = ["hpc-compose"]
        if activeJobs == 0 {
            parts.append("no active jobs")
        } else {
            parts.append(
                degradedJobs > 0
                    ? "\(activeJobs) running (\(degradedJobs) degraded)"
                    : "\(activeJobs) running"
            )
            parts += utilizationParts
        }
        if alerts > 0 { parts.append(alerts == 1 ? "1 alert" : "\(alerts) alerts") }
        switch freshness {
        case .live: break
        case .stale: parts.append("data delayed")
        case .offline: parts.append("offline")
        case .authRequired: parts.append("sign-in needed")
        }
        return parts.joined(separator: " · ")
    }

    /// `2 active on haicore · 92% GPU · 1.14 kW — click to inspect!`
    /// (`7 active on 2 clusters + local · …`, `1 active, local only · …`).
    public var bubble: String {
        guard activeJobs > 0 else {
            if alerts > 0 {
                return alerts == 1
                    ? "1 job needs attention — click to inspect!"
                    : "\(alerts) jobs need attention — click to inspect!"
            }
            return "All quiet — no active jobs. Zzz…"
        }
        let place = activeClusters.isEmpty ? ", \(placement)" : " on \(placement)"
        let head = (["\(activeJobs) active\(place)"] + utilizationParts).joined(separator: " · ")
        return "\(head) — click to inspect!"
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

    public static func forScheme(_ scheme: ColorScheme) -> DesignPalette {
        if scheme == .dark {
            return DesignPalette(
                surfaceBase: Color(hex: 0x1C1C1E),
                surfaceCard: Color(hex: 0x2A2A2D),
                surfaceInset: Color(hex: 0x141416),
                borderHairline: Color(hex: 0x3A3A3F),
                borderControl: Color(hex: 0x7C7C82),
                textPrimary: Color(hex: 0xF5F5F7),
                textSecondary: Color(hex: 0xC7C7CC),
                textMuted: Color(hex: 0x98989D),
                actionFill: Color(hex: 0xD55E00),
                actionLabel: Color(hex: 0xFF7A33),
                actionTint: Color(hex: 0x453226),
                degradedFill: Color(hex: 0xE69F00),
                degradedLabel: Color(hex: 0xE69F00),
                degradedKeyline: .clear,
                degradedTint: Color(hex: 0x483D26),
                healthyFill: Color(hex: 0x2FC99F),
                healthyLabel: Color(hex: 0x2FC99F),
                healthyTint: Color(hex: 0x2B433F),
                authGlyph: Color(hex: 0x56B4E9),
                authBannerLabel: Color(hex: 0x56B4E9),
                authTint: Color(hex: 0x31404B)
            )
        }
        return DesignPalette(
            surfaceBase: Color(hex: 0xF5F5F7),
            surfaceCard: Color(hex: 0xFFFFFF),
            surfaceInset: Color(hex: 0xEBEBF0),
            borderHairline: Color(hex: 0xE2E2E7),
            borderControl: Color(hex: 0x8A8A8F),
            textPrimary: Color(hex: 0x1D1D1F),
            textSecondary: Color(hex: 0x515154),
            textMuted: Color(hex: 0x6E6E73),
            actionFill: Color(hex: 0xD55E00),
            actionLabel: Color(hex: 0xB34E00),
            actionTint: Color(hex: 0xFAECE0),
            degradedFill: Color(hex: 0xE69F00),
            degradedLabel: Color(hex: 0x7A4B00),
            degradedKeyline: Color(hex: 0x7A4B00),
            degradedTint: Color(hex: 0xFCF3E0),
            healthyFill: Color(hex: 0x007A59),
            healthyLabel: Color(hex: 0x007A59),
            healthyTint: Color(hex: 0xE0EFEB),
            authGlyph: Color(hex: 0x0072B2),
            authBannerLabel: Color(hex: 0x00669E),
            authTint: Color(hex: 0xE0EEF6)
        )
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
