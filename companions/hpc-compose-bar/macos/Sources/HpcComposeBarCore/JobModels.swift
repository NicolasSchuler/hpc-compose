import Foundation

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
        let maxDepDepth = deps.map { depth($0, visiting: visiting.union([name])) }.max()
        let value = maxDepDepth.map { 1 + $0 } ?? 0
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
