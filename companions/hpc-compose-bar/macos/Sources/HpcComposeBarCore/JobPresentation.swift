import Foundation

// MARK: One card per job

/// The job cards of one snapshot folded into one card per job (one per
/// `JobCardSnapshot.id`: settings profile, remote host, and job id, the key
/// the poller deduplicates by).
///
/// The poller already lists each job once; this guards against a snapshot
/// that does not (an older poller carrying a project's earlier cards
/// forward, or two tracked projects listing one job). The card kept for a
/// job is the one with the strongest evidence: a finished job over a running
/// one (a job that ended never runs again), then the freshest observation,
/// then the latest observation time, then the more urgent attention, then
/// snapshot order. A job that cards of two different projects list is
/// marked `targetAmbiguous`: which project submitted it is not known.
public struct ReconciledJobs: Sendable, Equatable {
    /// One card per job, in the order each job first appears.
    public let jobs: [JobCardSnapshot]
    /// Cards left out because another card described the same job.
    public let droppedDuplicates: Int
}

public func reconcileJobCards(_ cards: [JobCardSnapshot]) -> ReconciledJobs {
    var order: [String] = []
    var best: [String: (card: JobCardSnapshot, offset: Int)] = [:]
    var projects: [String: Set<String>] = [:]
    for (offset, card) in cards.enumerated() {
        let id = card.id
        if let kept = best[id] {
            if evidenceRank(card, offset: offset) > evidenceRank(kept.card, offset: kept.offset) {
                best[id] = (card, offset)
            }
        } else {
            order.append(id)
            best[id] = (card, offset)
        }
        projects[id, default: []].insert("\(card.projectRoot)|\(card.projectComposeFile ?? "")")
    }
    let jobs = order.compactMap { id -> JobCardSnapshot? in
        guard var card = best[id]?.card else { return nil }
        if (projects[id]?.count ?? 0) > 1 { card.targetAmbiguous = true }
        return card
    }
    return ReconciledJobs(jobs: jobs, droppedDuplicates: cards.count - order.count)
}

/// Larger is stronger evidence; see `ReconciledJobs`.
private func evidenceRank(_ card: JobCardSnapshot, offset: Int) -> (Int, Int, UInt64, Int, Int) {
    let freshness: Int = {
        switch card.freshness {
        case .live: return 3
        case .stale: return 2
        case .offline: return 1
        case .authRequired: return 0
        }
    }()
    return (card.terminal ? 1 : 0, freshness, card.observedAtUnix ?? 0, card.attention.urgency, -offset)
}

public extension VisualAttention {
    /// Higher is more urgent (`action_required` highest, `none` lowest).
    var urgency: Int {
        switch self {
        case .actionRequired: return 5
        case .degraded: return 4
        case .progressing: return 3
        case .healthy: return 2
        case .completed: return 1
        case .none: return 0
        }
    }
}

/// Mirrors `reduce_fleet` in `snapshot.rs` over already reconciled cards: a
/// finished job that was marked seen counts as nothing.
public func fleetCounts(of jobs: [JobCardSnapshot], authRequiredClusters: Int) -> (VisualAttention, FleetCounts) {
    var worst = VisualAttention.none
    var actionRequired = 0, degraded = 0, progressing = 0, healthy = 0, completed = 0
    for job in jobs {
        let attention = job.terminal && job.seen == true ? .none : job.attention
        if attention.urgency > worst.urgency { worst = attention }
        switch attention {
        case .actionRequired: actionRequired += 1
        case .degraded: degraded += 1
        case .progressing: progressing += 1
        case .healthy: healthy += 1
        case .completed: completed += 1
        case .none: break
        }
    }
    return (worst, FleetCounts(
        actionRequired: actionRequired,
        degraded: degraded,
        progressing: progressing,
        healthy: healthy,
        completedUnseen: completed,
        authRequiredClusters: authRequiredClusters
    ))
}

// MARK: Lifecycle, location, and outcome

/// Where a job is in its life, as far as the actions offered for it go.
public enum JobLifecycle: Equatable, Sendable {
    /// Waiting for an allocation; nothing of the job runs yet, so neither
    /// does its supervisor.
    case queued
    case running
    case finished
}

/// Scheduler states of a job that holds no running allocation yet
/// (`is_queued_scheduler_state` in `snapshot.rs`, aligned with core CLI
/// `JobState::is_queued()`).
let queuedSchedulerStates: Set<String> = [
    "PENDING",
    "CONFIGURING",
    "REQUEUED",
    "REQUEUE_HOLD",
    "REQUEUE_FED",
    "RESV_DEL_HOLD",
    "SPECIAL_EXIT",
]

/// Scheduler states of a finished job that ended well (`ended_in_failure`
/// in `snapshot.rs` treats every other end as a failure).
let successfulEndStates: Set<String> = ["COMPLETED", "CANCELLED"]

public extension JobCardSnapshot {
    /// `PENDING` of `PENDING (Resources)`: the scheduler state without
    /// detail (its first word, like `scheduler_state_word` in `snapshot.rs`).
    var schedulerStateName: String {
        let word = schedulerState.split(whereSeparator: \.isWhitespace).first ?? ""
        return String(word.prefix { $0.isLetter || $0 == "_" })
    }

    var lifecycle: JobLifecycle {
        if terminal { return .finished }
        return queuedSchedulerStates.contains(schedulerStateName) ? .queued : .running
    }

    /// The job runs on this machine (`hpc-compose up --local`), which has no
    /// Slurm allocation to open a shell step in. Such jobs are tracked as
    /// `local-<time>-<pid>`.
    var isLocalBackend: Bool { jobId.hasPrefix("local-") && (remote ?? "").isEmpty }

    /// Where the job runs: its settings profile, else its remote host; `nil`
    /// for a job on this machine.
    var clusterName: String? {
        if let profile, !profile.isEmpty { return profile }
        if let remote, !remote.isEmpty { return remote }
        return nil
    }

    /// `haicore · researcher@login1.example.org`: the profile and the login
    /// host the job is polled through, or `this machine`.
    var locationLine: String {
        var parts: [String] = []
        if let profile, !profile.isEmpty { parts.append(profile) }
        if let remote, !remote.isEmpty { parts.append(remote) }
        if parts.isEmpty { parts.append(isLocalBackend ? "this machine (local)" : "local") }
        return parts.joined(separator: " · ")
    }

    /// Why a queued job waits (`Resources`, `Priority`), read from the
    /// headline the poller writes (`PENDING (Resources)` or
    /// `PENDING · waiting for Resources`). `nil` unless queued.
    var queueReason: String? {
        guard lifecycle == .queued else { return nil }
        var text = headline.trimmingCharacters(in: .whitespaces)
        if text.uppercased().hasPrefix(schedulerStateName) {
            text = String(text.dropFirst(schedulerStateName.count))
        }
        text = text.trimmingCharacters(in: CharacterSet(charactersIn: " ·:-"))
        if text.hasPrefix("("), text.hasSuffix(")") { text = String(text.dropFirst().dropLast()) }
        if text.lowercased().hasPrefix("waiting for ") { text = String(text.dropFirst("waiting for ".count)) }
        text = text.trimmingCharacters(in: .whitespaces)
        return text.isEmpty || text.lowercased() == "none" ? nil : text
    }

    /// `Queued · waiting for free nodes`, or `Queued` without a known
    /// reason. A reason without plain words keeps Slurm's own name.
    var queueLine: String? {
        guard lifecycle == .queued else { return nil }
        guard let reason = queueReason else { return "Queued" }
        switch reason.lowercased() {
        case "priority": return "Queued · other jobs have priority"
        case "resources": return "Queued · waiting for free nodes"
        case "dependency": return "Queued · waiting for another job to finish"
        case "begintime": return "Queued · waiting for its start time"
        case "jobhelduser": return "Queued · held by you"
        case "jobheldadmin": return "Queued · held by an administrator"
        default: return "Queued · Slurm reason: \(reason)"
        }
    }

    /// The job finished and did not end well (`ended_in_failure` in
    /// `snapshot.rs`): it has failure evidence, or it ended other than
    /// `COMPLETED` or `CANCELLED`. Stays true after the failure was
    /// acknowledged (marked seen), so its evidence is never hidden.
    var hasFailedOutcome: Bool {
        guard terminal else { return false }
        return postMortem != nil || attention == .actionRequired || !successfulEndStates.contains(schedulerStateName)
    }

    /// A finished failure that was acknowledged: it no longer counts as an
    /// alert, but it is still drawn and explained as a failure.
    var isAcknowledgedFailure: Bool { hasFailedOutcome && attention != .actionRequired }

    /// A running job that needs action because its time limit is near, not
    /// because anything failed.
    var isNearWalltime: Bool {
        guard !terminal, firstFailure == nil, attention == .actionRequired || attention == .degraded else { return false }
        if let kind = reasonKind?.lowercased() {
            return kind.contains("walltime") || kind == "approaching_limit"
        }
        return walltimePressure == .critical
    }

    /// The few words a one-line row has room for: what ended a finished job,
    /// what a queued one is, and where a running one runs or what is wrong.
    var compactStatus: String {
        switch lifecycle {
        case .queued: return attention == .actionRequired ? "blocked" : "queued"
        case .finished:
            let state = schedulerStateName
            if state == "TIMEOUT" || state == "DEADLINE" { return "time limit" }
            return (plainEndState(state) ?? state).lowercased()
        case .running:
            if isNearWalltime {
                guard let elapsed = wallElapsedSeconds, let limit = wallLimitSeconds, limit > elapsed else {
                    return "time limit near"
                }
                return "\(shortAge(limit - elapsed)) left"
            }
            if attention == .actionRequired { return "needs action" }
            if attention == .degraded {
                return observedNodes < expectedNodes ? "\(observedNodes) of \(expectedNodes) nodes" : "degraded"
            }
            let nodes = Set(serviceRows.compactMap(\.node))
            if expectedNodes > 1 { return "\(expectedNodes) nodes" }
            return nodes.count == 1 ? nodes.first! : "running"
        }
    }
}

/// `Out of memory` for `OUT_OF_MEMORY`: how a finished job ended, in plain
/// words; `nil` for a state this version has no words for.
func plainEndState(_ state: String) -> String? {
    switch state {
    case "OUT_OF_MEMORY": return "Out of memory"
    case "TIMEOUT", "DEADLINE": return "Time limit reached"
    case "FAILED": return "Failed"
    case "NODE_FAIL": return "Node failed"
    case "BOOT_FAIL": return "Node did not start"
    case "PREEMPTED": return "Preempted"
    case "CANCELLED": return "Cancelled"
    case "COMPLETED": return "Completed"
    default: return nil
    }
}

// MARK: One bucket per job

/// How many jobs are in each state, every job counted once: a job that needs
/// you is not also degraded, and a degraded one is not also healthy, so the
/// five counts always add up to the number of jobs.
public struct JobTally: Equatable, Sendable {
    public enum Bucket: String, CaseIterable, Sendable {
        case needsYou = "needs-you"
        case degraded
        case healthy
        /// Queued or starting: the `◐` of the tmux and SwiftBar text.
        case waiting
        case finished

        /// Caption under the count.
        public var title: String {
            switch self {
            case .needsYou: return "Need you"
            case .degraded: return "Degraded"
            case .healthy: return "Healthy"
            case .waiting: return "Waiting"
            case .finished: return "Finished"
            }
        }

        public init(_ job: JobCardSnapshot) {
            // As in `fleetCounts`: a finished job marked seen asks for nothing.
            let settled = job.terminal && job.seen == true
            switch job.attention {
            case .actionRequired where !settled: self = .needsYou
            case .degraded where !settled: self = .degraded
            default:
                switch job.lifecycle {
                case .finished: self = .finished
                case .queued: self = .waiting
                case .running: self = job.attention == .progressing ? .waiting : .healthy
                }
            }
        }
    }

    private let counts: [Bucket: Int]
    private let lastKnown: [Bucket: Int]
    /// Finished jobs that completed and were not looked at yet.
    public let unseenCompletions: Int

    /// `isLive` tells whether a job is observed live now; every job counts
    /// as live without it.
    public init(_ jobs: [JobCardSnapshot], isLive: (JobCardSnapshot) -> Bool = { _ in true }) {
        counts = Dictionary(jobs.map { (Bucket($0), 1) }, uniquingKeysWith: +)
        lastKnown = Dictionary(
            jobs.filter { !$0.terminal && !isLive($0) }.map { (Bucket($0), 1) },
            uniquingKeysWith: +
        )
        unseenCompletions = jobs.filter { $0.terminal && $0.attention == .completed && $0.seen != true }.count
    }

    public subscript(bucket: Bucket) -> Int { counts[bucket] ?? 0 }
    /// How many jobs of `bucket` are only last known; their state may have
    /// changed since.
    public func lastKnown(_ bucket: Bucket) -> Int { lastKnown[bucket] ?? 0 }

    /// The tooltip and spoken value of a count: `3 jobs, 1 last known`.
    public func detail(_ bucket: Bucket) -> String {
        let count = self[bucket]
        let old = lastKnown(bucket)
        return (["\(count) job\(count == 1 ? "" : "s")"]
            + (old > 0 ? ["\(old) last known"] : [])
            + (bucket == .finished && unseenCompletions > 0 ? ["\(unseenCompletions) new"] : []))
            .joined(separator: ", ")
    }

    public var total: Int { counts.values.reduce(0, +) }
}

// MARK: Failure explanations

public extension JobCardSnapshot {
    /// What tripped the alert, in words, from the hpc-compose rule behind it
    /// (`a service exited with an error` for `service_failed`); `nil` for a
    /// rule without words, whose identifier would explain nothing.
    var triggerText: String? {
        switch reasonKind {
        case "service_failed": return "a service exited with an error"
        case "assertion_failed": return "a check after the run failed"
        case "service_restarting": return "a service is waiting to restart"
        case "scheduler_failed": return "Slurm reported that the job failed"
        case "walltime_imminent": return "over 90% of the time limit is used"
        case "queue_blocked": return "Slurm is holding the job in the queue"
        case "phase_overrun": return "a phase ran longer than expected"
        case "phase_too_short": return "a phase ended sooner than expected"
        case "watchdog_warning": return "the watchdog raised a warning"
        default: return nil
        }
    }

    /// The one alert line of the card: `failureHeadline`, or why a running job
    /// needs action, without the exit code, which the drawer gives. `nil`
    /// for a job that asks for nothing.
    var cardAlertLine: String? {
        let line = usesFailureLayout || isAcknowledgedFailure ? failureHeadline : liveActionLine
        guard firstFailure != nil else { return line }
        return line?.replacing(#/ \(exit \d+\)/#, with: "")
    }

    /// What to change before the next run: hpc-compose's own recommendation
    /// (or a `fix` that is advice, not a command), else guidance for how the
    /// job ended. `nil` when there is nothing useful to say.
    var suggestedRemedy: String? {
        if let recommendation = postMortem?.recommendation { return recommendation }
        if let fix = postMortem?.fix, postMortem?.resolvedNextCommand == nil, !fix.hasPrefix("hpc-compose ") { return fix }
        if isNearWalltime || ["TIMEOUT", "DEADLINE"].contains(schedulerStateName) {
            return "Raise slurm.time or enable checkpointing."
        }
        guard schedulerStateName == "OUT_OF_MEMORY" else { return nil }
        let used = postMortem?.likelyCause.flatMap(memoryPeak)
        return "Raise slurm.mem above \(used ?? "the current limit") or shrink the batch."
    }
}

/// `500 GiB` from evidence such as `MaxRSS 498/500 GiB`: the job's memory
/// limit when the evidence names it, else the peak it reached.
private func memoryPeak(_ evidence: String) -> String? {
    let pattern = #/MaxRSS[ =:]*([0-9.]+)(?: ?[KMGT]i?B?(?=/))?(?:/([0-9.]+))? ?([KMGT])(i?)B?/#.ignoresCase()
    guard let match = evidence.firstMatch(of: pattern) else { return nil }
    return "\(match.2 ?? match.1) \(match.3.uppercased())\(match.4)B"
}

public extension PostMortemSnapshot {
    /// `outcome` without the name of the accounting tool it was read from.
    var plainOutcome: String {
        let source = " · sacct"
        return outcome.hasSuffix(source) ? String(outcome.dropLast(source.count)) : outcome
    }

    /// `OK (1 warning)` for the verdict `consistent · 0 errors · 1 warning`:
    /// whether the job's records agree with each other. Clauses after the
    /// counts say what the warning is (`OK (1 warning: clock skew)`). A
    /// verdict of another shape is shown as it is.
    var recordsCheck: String? {
        guard let verdict = verifyVerdict else { return nil }
        let clauses = verdict.components(separatedBy: " · ")
        func count(_ word: String) -> Int? {
            clauses.lazy.compactMap { clause -> Int? in
                let parts = clause.split(separator: " ")
                return parts.count == 2 && parts[1].hasPrefix(word) ? Int(parts[0]) : nil
            }.first
        }
        guard clauses.first == "consistent", count("error") ?? 0 == 0 else { return verdict }
        guard let warnings = count("warning"), warnings > 0 else { return "OK" }
        let detail = clauses.dropFirst().filter { clause in
            !clause.hasSuffix("error") && !clause.hasSuffix("errors")
                && !clause.hasSuffix("warning") && !clause.hasSuffix("warnings")
        }
        return "OK (\(warnings) warning\(warnings == 1 ? "" : "s")"
            + (detail.isEmpty ? "" : ": \(detail.joined(separator: ", "))") + ")"
    }
}

public extension PatternFindingBrief {
    /// What to try about the pattern; `nil` for one that is only described.
    var suggestedRemedy: String? {
        switch id {
        case "periodic_dips", "io_starvation":
            return "Increase DataLoader workers or stage data on faster storage."
        case "gpu_never_used", "gpu_unused_devices":
            return "Request fewer GPUs, or check that the program uses every GPU it was given."
        case "gpu_imbalance":
            return "Check that work is split evenly across the GPUs."
        case "vram_growth":
            return "Look for tensors kept between steps before memory runs out."
        default: return nil
        }
    }
}

// MARK: Telemetry- and phase-reactive companion pet state

private func jobIsIdleWatchdogWarning(_ job: JobCardSnapshot) -> Bool {
    guard !job.terminal else { return false }
    if let kinds = job.reasonKinds, kinds.contains(where: { kind in
        switch kind.lowercased() {
        case "undeclared_idle", "gpu_idle", "idle_watchdog", "idle_gpu":
            return true
        default:
            return false
        }
    }) {
        return true
    }
    if let tel = job.telemetry, tel.patternFindings.contains(where: { finding in
        switch finding.id.lowercased() {
        case "undeclared_idle", "gpu_idle", "idle_watchdog", "sustained_idle":
            return true
        default:
            return false
        }
    }) {
        return true
    }
    return (job.reasons ?? []).contains { reason in
        let lower = reason.lowercased()
        return lower.contains("undeclared idle")
            || lower.contains("idle watchdog")
            || lower.contains("gpu idle")
    }
}

private func jobIsAlert(_ job: JobCardSnapshot) -> Bool {
    let unseen = !job.terminal || job.seen != true
    if unseen && job.attention == .actionRequired {
        return true
    }
    if job.terminal && job.seen != true && job.hasFailedOutcome {
        return true
    }
    if !job.terminal && job.attention == .degraded && !jobIsIdleWatchdogWarning(job) {
        return true
    }
    if !job.terminal, let uptime = job.telemetry?.telemetryUptimePct, uptime < 50.0 {
        return true
    }
    return false
}

private func jobIsSweating(
    _ job: JobCardSnapshot,
    nowUnix: UInt64,
    staleAfterSeconds: UInt64?
) -> Bool {
    guard !job.terminal, let tel = job.telemetry else { return false }
    if job.readingsAge(nowUnix: nowUnix, staleAfterSeconds: staleAfterSeconds).gpuExpired {
        return false
    }
    if let power = tel.powerW, let limit = tel.powerLimitW, limit > 0.0, power / limit >= 0.90 {
        return true
    }
    if let used = tel.vramUsedGib, let total = tel.vramTotalGib, total > 0.0, used / total >= 0.90 {
        return true
    }
    return tel.patternFindings.contains { finding in
        let id = finding.id.lowercased()
        return id.contains("thermal")
            || id.contains("power_cap")
            || id.contains("power_throttle")
            || id.contains("vram_pressure")
    }
}

private func jobIsLoading(_ job: JobCardSnapshot) -> Bool {
    guard !job.terminal else { return false }
    if job.lifecycle == .queued {
        return true
    }
    if let phase = job.activePhase?.lowercased() {
        let needles = ["load", "startup", "init", "stage", "staging", "warmup", "warm_up", "boot", "download"]
        if needles.contains(where: { phase.contains($0) }) {
            return true
        }
    }
    if let kinds = job.reasonKinds, kinds.contains(where: { kind in
        switch kind.lowercased() {
        case "expect_idle", "declared_idle", "starting":
            return true
        default:
            return false
        }
    }) {
        return true
    }
    let services = job.services ?? []
    return !services.isEmpty && services.contains { !$0.isSettled }
}

private func jobIsSprinting(
    _ job: JobCardSnapshot,
    nowUnix: UInt64,
    staleAfterSeconds: UInt64?
) -> Bool {
    guard !job.terminal else { return false }
    let gpuExpired = job.readingsAge(nowUnix: nowUnix, staleAfterSeconds: staleAfterSeconds).gpuExpired
    let telUtil = gpuExpired ? nil : job.telemetry?.gpuUtilPct
    let gpuUtil = telUtil ?? job.gpuUtilPct
    return (gpuUtil ?? 0.0) >= 75.0
}

/// Derives the single fleet-level `PetState` from `snapshot` at `nowUnix`:
/// prefers Rust-computed `snapshot.petState` when present and no active job's
/// GPU reading has newly expired since `snapshot.generatedAtUnix`, falling
/// back to local derivation for older snapshots or newly stale telemetry.
public func derivePetState(snapshot: BarSnapshot, nowUnix: UInt64) -> PetState {
    if let serialized = snapshot.petState {
        let baseNow = snapshot.generatedAtUnix
        let staleAfter = snapshot.telemetryStaleAfterSeconds
        let gpuExpiredSinceGeneration = nowUnix > baseNow && snapshot.jobs.contains { job in
            guard !job.terminal else { return false }
            let wasExpired = job.readingsAge(nowUnix: baseNow, staleAfterSeconds: staleAfter).gpuExpired
            let nowExpired = job.readingsAge(nowUnix: nowUnix, staleAfterSeconds: staleAfter).gpuExpired
            return !wasExpired && nowExpired
        }
        if !gpuExpiredSinceGeneration {
            return serialized
        }
    }
    if snapshot.worstAttention == .actionRequired || snapshot.jobs.contains(where: jobIsAlert) {
        return .alert
    }
    let active = snapshot.jobs.filter { !$0.terminal }
    let staleAfter = snapshot.telemetryStaleAfterSeconds
    if active.contains(where: jobIsIdleWatchdogWarning) {
        return .dozing
    }
    if active.contains(where: { jobIsSweating($0, nowUnix: nowUnix, staleAfterSeconds: staleAfter) }) {
        return .sweating
    }
    if active.contains(where: jobIsLoading) {
        return .loading
    }
    if active.contains(where: { jobIsSprinting($0, nowUnix: nowUnix, staleAfterSeconds: staleAfter) }) {
        return .sprinting
    }
    if !active.isEmpty {
        return .working
    }
    if snapshot.worstAttention == .completed {
        return .celebrating
    }
    return .sleeping
}

/// Good news between two polls, each shown once: a service that became ready,
/// a job that completed. The first poll after a start is no news.
public struct GoodNews: Equatable, Sendable {
    /// `serviceKey` of every service that became ready.
    public let readyServices: Set<String>
    /// Whether a job completed while no job needs action.
    public let jobCompleted: Bool

    public init(from old: BarSnapshot?, to new: BarSnapshot) {
        let before = Dictionary((old?.jobs ?? []).map { ($0.id, $0) }, uniquingKeysWith: { first, _ in first })
        var ready: Set<String> = []
        var completed = false
        for job in new.jobs {
            guard let was = before[job.id] else { continue }
            completed = completed || (job.terminal && !was.terminal && job.attention == .completed)
            guard !job.terminal else { continue }
            let waiting = Set((was.services ?? []).filter { !$0.ready }.map(\.name))
            for service in job.services ?? [] where service.ready && waiting.contains(service.name) {
                ready.insert(Self.serviceKey(job: job, service: service.name))
            }
        }
        readyServices = ready
        jobCompleted = completed && new.worstAttention != .actionRequired
    }

    public static func serviceKey(job: JobCardSnapshot, service: String) -> String {
        "\(job.id)|\(service)"
    }
}

/// The colour role of the pet, so that it never borrows a colour that means
/// something else: blue only for a needed sign-in, the failure colour only
/// for a job that needs action, amber for a degraded one.
public enum PetTintRole: Equatable, Sendable {
    case signIn
    case action
    case degraded
    case healthy
    case neutral

    public init(state: PetState, attention: VisualAttention, freshness: Freshness) {
        if freshness == .authRequired {
            self = .signIn
            return
        }
        switch state {
        case .alert: self = attention == .actionRequired ? .action : .degraded
        case .sweating, .dozing: self = .degraded
        case .sprinting, .working: self = attention == .degraded ? .degraded : .healthy
        case .celebrating: self = .healthy
        case .loading, .sleeping: self = .neutral
        }
    }
}

// MARK: Age of the telemetry readings

/// When a telemetry collector last produced a reading.
public enum ReadingTime: Equatable, Sendable {
    /// A reading was taken at this time.
    case at(UInt64)
    /// No reading since this time: the history ending at the newest sample
    /// of any collector holds none from this collector.
    case before(UInt64)

    public var unix: UInt64 {
        switch self {
        case .at(let unix), .before(let unix): return unix
        }
    }
}

public extension TelemetryBrief {
    /// When the GPU collector last produced a reading: its own sample time
    /// (`gpu_sampled_at_unix`), else inferred from the histories, else the
    /// end of the histories (`sampled_at_unix` in `snapshot.rs` takes the
    /// end directly; the inference is never later than it). `nil` without
    /// any of them.
    var gpuReadingTime: ReadingTime? {
        gpuSampledAtUnix.map(ReadingTime.at) ?? readingTime(of: gpuUtilHistory)
    }

    /// When the CPU collector last produced a reading; see `gpuReadingTime`.
    var cpuReadingTime: ReadingTime? {
        cpuSampledAtUnix.map(ReadingTime.at) ?? readingTime(of: cpuUtilHistory)
    }

    /// Whether the GPU collector has a reading to age (`gpu_util_pct` or
    /// `power_w`, as `is_reading_stale` in `snapshot.rs` checks).
    var hasGpuReading: Bool { gpuUtilPct != nil || powerW != nil }

    /// Whether the CPU collector has a reading to age (`cpu_util_pct`).
    var hasCpuReading: Bool { cpuUtilPct != nil }

    /// Age after which this job's readings are old: `base` (the snapshot's
    /// `telemetry_stale_after_seconds`, 300 s from a poller without it), or
    /// five history slots when the sampler is slower (`stale_after_seconds`
    /// in `snapshot.rs`).
    func staleAfterSeconds(base: UInt64? = nil) -> UInt64 {
        let floor = base ?? defaultTelemetryStaleAfterSeconds
        return max(floor, (historyIntervalSeconds ?? 0).saturatingMul(5))
    }

    /// Without a sample time of its own, a collector's last reading sits at
    /// its last non-empty history slot: both histories end at the newest
    /// sample of either collector (`history_end_unix`), one slot every
    /// `history_interval_seconds`. `hpc-compose` sends no history for a
    /// collector without a sample in the window of `utilizationHistorySlots`
    /// slots before that end, so an empty history beside the other
    /// collector's says that this one has been silent for at least the
    /// whole window. Without slot spacing the end of the histories is all
    /// that is known.
    private func readingTime(of history: [UInt8?]) -> ReadingTime? {
        guard let end = historyEndUnix else { return nil }
        guard let interval = historyIntervalSeconds else { return .at(end) }
        if let last = history.lastIndex(where: { $0 != nil }) {
            return .at(end.saturatingSub(UInt64(history.count - 1 - last).saturatingMul(interval)))
        }
        guard !gpuUtilHistory.isEmpty || !cpuUtilHistory.isEmpty else { return .at(end) }
        return .before(end.saturatingSub(UInt64(utilizationHistorySlots).saturatingMul(interval)))
    }
}

/// `TELEMETRY_STALE_AFTER_SECONDS` in `snapshot.rs`: a reading older than
/// five minutes is no longer current.
public let defaultTelemetryStaleAfterSeconds: UInt64 = 300

/// How current the telemetry of a running job is, per collector.
public struct ReadingsAge: Equatable, Sendable {
    /// The GPU reading is older than the job's threshold.
    public let gpuExpired: Bool
    /// The CPU reading is older than the job's threshold.
    public let cpuExpired: Bool
    /// When each collector last produced a reading; `nil` for a collector
    /// without a reading.
    public let gpu: ReadingTime?
    public let cpu: ReadingTime?
    /// The time the ages are taken at.
    public let nowUnix: UInt64

    /// Every collector the job reports is out of date.
    public var allExpired: Bool {
        (gpu == nil || gpuExpired) && (cpu == nil || cpuExpired) && (gpu != nil || cpu != nil)
    }

    /// `GPU 20s ago · CPU 14m ago`: the age of each collector's reading.
    public var summary: String? {
        let parts = [("GPU", gpu), ("CPU", cpu)].compactMap { metric, time in
            time.map { "\(metric) \(readingAge($0, nowUnix: nowUnix))" }
        }
        return parts.isEmpty ? nil : parts.joined(separator: " · ")
    }
}

public extension JobCardSnapshot {
    /// The age of this job's readings at `nowUnix`, per collector
    /// (`is_reading_stale` in `snapshot.rs`): a collector counts only with a
    /// reading, and is out of date once its own sample is older than
    /// `TelemetryBrief.staleAfterSeconds(base: staleAfterSeconds)`. A fresh
    /// CPU reading never makes an old GPU reading current, and the other way
    /// round.
    func readingsAge(nowUnix: UInt64, staleAfterSeconds: UInt64? = nil) -> ReadingsAge {
        guard let telemetry else {
            return ReadingsAge(gpuExpired: false, cpuExpired: false, gpu: nil, cpu: nil, nowUnix: nowUnix)
        }
        let threshold = telemetry.staleAfterSeconds(base: staleAfterSeconds)
        func expired(_ time: ReadingTime?) -> Bool {
            guard let time else { return false }
            return nowUnix.saturatingSub(time.unix) > threshold
        }
        let gpu = telemetry.hasGpuReading ? telemetry.gpuReadingTime : nil
        let cpu = telemetry.hasCpuReading ? telemetry.cpuReadingTime : nil
        return ReadingsAge(gpuExpired: expired(gpu), cpuExpired: expired(cpu), gpu: gpu, cpu: cpu, nowUnix: nowUnix)
    }
}

/// `45s`, `14m`, `2h`, `1d`: a short age (mirrors `format_age` in
/// `render_text.rs`).
public func shortAge(_ seconds: UInt64) -> String {
    if seconds < 60 { return "\(seconds)s" }
    if seconds < 3600 { return "\(seconds / 60)m" }
    if seconds < 86_400 { return "\(seconds / 3600)h" }
    return "\(seconds / 86_400)d"
}

/// `GPU last seen 2h ago`, or `no GPU reading in the last 15m` when the history
/// only says that none arrived since a time.
public func readingAgeLine(_ metric: String, _ time: ReadingTime, nowUnix: UInt64) -> String {
    let age = shortAge(nowUnix.saturatingSub(time.unix))
    switch time {
    case .at: return "\(metric) last seen \(age) ago"
    case .before: return "no \(metric) reading in the last \(age)"
    }
}

/// `20s ago`, or `none in 15m` when the history only says that none arrived
/// since a time.
public func readingAge(_ time: ReadingTime, nowUnix: UInt64) -> String {
    let age = shortAge(nowUnix.saturatingSub(time.unix))
    switch time {
    case .at: return "\(age) ago"
    case .before: return "none in \(age)"
    }
}

// MARK: Memory cell

/// The caption and value of the card's GPU memory cell. From 10000 GiB on
/// (where `158000/163840` would overflow the column) the value is given in
/// TiB (`154/160` under `VRAM TiB`), so a job on hundreds of nodes fits the
/// column like a single-node job does.
public func memoryCell(usedGib: Double, totalGib: Double?) -> (caption: String, value: String) {
    guard (totalGib ?? usedGib) >= 9999.5 else {
        return ("VRAM GiB", formatGiBValue(used: usedGib, total: totalGib))
    }
    func tib(_ gib: Double) -> String {
        let value = gib / 1024
        return value >= 99.95 || value.rounded() == value
            ? String(format: "%.0f", value)
            : String(format: "%.1f", value)
    }
    return ("VRAM TiB", totalGib.map { "\(tib(usedGib))/\(tib($0))" } ?? tib(usedGib))
}

// MARK: Menu bar

/// The short text right of the menu bar icon while the data about active
/// jobs is not live: the age of the last update (`12m`) when delayed, `off`
/// when offline. Live data, a needed sign-in (the key in the icon says it),
/// and an idle fleet (polling rests while nothing runs) get none.
public func menuBarSuffix(freshness: Freshness, ageSeconds: UInt64?, hasActiveJobs: Bool) -> String? {
    guard hasActiveJobs else { return nil }
    switch freshness {
    case .live, .authRequired: return nil
    case .stale: return ageSeconds.map(shortAge)
    case .offline: return "off"
    }
}

/// When the text of `menuBarSuffix` next changes for data `ageSeconds` old:
/// at the next whole minute within the first hour, then at the next hour,
/// then at the next day from 24 hours onward.
public func secondsUntilAgeLabelChanges(ageSeconds: UInt64) -> UInt64 {
    if ageSeconds < 3600 { return 60 - ageSeconds % 60 }
    if ageSeconds < 86_400 { return 3600 - ageSeconds % 3600 }
    return 86_400 - ageSeconds % 86_400
}

// MARK: Array jobs

/// `("501", "9")` for the Slurm array task `501_9` (or `501_[10-63]` for
/// the tasks still queued); `nil` for any other job id.
public func arrayTaskParts(_ jobId: String) -> (parent: String, task: String)? {
    guard let underscore = jobId.firstIndex(of: "_") else { return nil }
    let parent = jobId[..<underscore]
    let task = jobId[jobId.index(after: underscore)...]
    guard !parent.isEmpty, parent.allSatisfy(\.isASCIIDigit), !task.isEmpty else { return nil }
    let isRange = task.hasPrefix("[") && task.hasSuffix("]")
    guard isRange || task.allSatisfy(\.isASCIIDigit) else { return nil }
    return (String(parent), String(task))
}

extension Character {
    var isASCIIDigit: Bool { isASCII && isNumber }
}

/// The tasks of one Slurm array on one cluster, as listed in the snapshot.
public struct ArrayGroup: Identifiable, Sendable, Equatable {
    /// `<cluster scope>/<array job id>`.
    public let id: String
    /// `501` of the tasks `501_0`, `501_1`, ….
    public let parentId: String
    /// Every task of the array in the snapshot: failures first, then by task.
    public let tasks: [JobCardSnapshot]

    public var displayName: String { tasks.first?.displayName ?? parentId }
    public var locationLine: String { tasks.first?.locationLine ?? "" }

    public var failed: [JobCardSnapshot] { tasks.filter { $0.hasFailedOutcome || ($0.attention == .actionRequired) } }
    public var completedCount: Int { tasks.filter { $0.terminal && !$0.hasFailedOutcome }.count }
    public var runningCount: Int { tasks.filter { $0.lifecycle == .running }.count }
    public var queuedCount: Int { tasks.filter { $0.lifecycle == .queued }.count }

    /// `9 completed · 1 failed · task 9 ran out of memory`: the task outcomes
    /// in a fixed order, then what the first failure was.
    public var summary: String {
        var parts: [String] = []
        if completedCount > 0 { parts.append("\(completedCount) completed") }
        if !failed.isEmpty { parts.append("\(failed.count) failed") }
        if runningCount > 0 { parts.append("\(runningCount) running") }
        if queuedCount > 0 { parts.append("\(queuedCount) queued") }
        if let failure = firstFailureText { parts.append(failure) }
        return parts.joined(separator: " · ")
    }

    /// `1 failed, 3 done · task 3 ran out of memory`: the alert's version of
    /// `summary`, what went wrong first.
    public var alertSummary: String {
        let counts = [
            (failed.count, "failed"), (completedCount, "done"), (runningCount, "running"), (queuedCount, "queued"),
        ].filter { $0.0 > 0 }.map { "\($0.0) \($0.1)" }.joined(separator: ", ")
        return [counts, firstFailureText].compactMap { $0 }.joined(separator: " · ")
    }

    /// `task 9 ran out of memory`.
    private var firstFailureText: String? {
        guard let first = failed.first, let task = arrayTaskParts(first.jobId)?.task else { return nil }
        guard first.terminal else { return "task \(task) needs action" }
        let what: String
        switch first.schedulerStateName {
        case "OUT_OF_MEMORY": what = "ran out of memory"
        case "TIMEOUT", "DEADLINE": what = "reached its time limit"
        case "NODE_FAIL", "BOOT_FAIL": what = "lost its node"
        case "PREEMPTED": what = "was preempted"
        case "CANCELLED": what = "was cancelled"
        default: what = "failed"
        }
        return "task \(task) \(what)"
    }
}

/// The arrays among `jobs` with at least two tasks on one cluster, keyed by
/// `ArrayGroup.id`.
public func arrayGroups(_ jobs: [JobCardSnapshot]) -> [String: ArrayGroup] {
    var members: [String: (parent: String, tasks: [JobCardSnapshot])] = [:]
    for job in jobs {
        guard let parts = arrayTaskParts(job.jobId) else { continue }
        let key = arrayGroupKey(job, parent: parts.parent)
        members[key, default: (parts.parent, [])].tasks.append(job)
    }
    var groups: [String: ArrayGroup] = [:]
    for (key, member) in members where member.tasks.count > 1 {
        let ordered = member.tasks.enumerated().sorted { a, b in
            let fa = a.element.hasFailedOutcome || a.element.attention == .actionRequired
            let fb = b.element.hasFailedOutcome || b.element.attention == .actionRequired
            if fa != fb { return fa }
            return taskOrder(a.element.jobId, a.offset) < taskOrder(b.element.jobId, b.offset)
        }.map(\.element)
        groups[key] = ArrayGroup(id: key, parentId: member.parent, tasks: ordered)
    }
    return groups
}

private func arrayGroupKey(_ job: JobCardSnapshot, parent: String) -> String {
    "\(clusterScope(profile: job.profile, remote: job.remote))/\(parent)"
}

/// `ArrayGroup.id` of the array `job` is a task of; `nil` for other jobs.
public func arrayGroupId(of job: JobCardSnapshot) -> String? {
    arrayTaskParts(job.jobId).map { arrayGroupKey(job, parent: $0.parent) }
}

private func taskOrder(_ jobId: String, _ offset: Int) -> (Int, Int) {
    (arrayTaskParts(jobId).flatMap { Int($0.task) } ?? Int.max, offset)
}

/// The tasks of an array as the list draws them: those that need a look come
/// first, the others fold behind a disclosure.
public func splitArrayTasks(
    _ shown: [JobCardSnapshot]
) -> (flagged: [JobCardSnapshot], others: [JobCardSnapshot]) {
    func isFlagged(_ job: JobCardSnapshot) -> Bool { job.hasFailedOutcome || job.isAlert }
    return (shown.filter(isFlagged), shown.filter { !isFlagged($0) })
}

/// The jobs of the list from top to bottom as they are drawn: what the arrow
/// keys walk through and ⌘1–9 count.
public func navigableJobs(
    _ entries: [JobListEntry],
    expandedArrayIds: Set<String>
) -> [JobCardSnapshot] {
    entries.flatMap { entry -> [JobCardSnapshot] in
        switch entry {
        case .job(let job): return [job]
        case .array(let group, let shown):
            let (flagged, others) = splitArrayTasks(shown)
            return expandedArrayIds.contains(group.id) ? flagged + others : flagged
        }
    }
}

/// One entry of the job list: a job on its own, or the tasks of one array.
public enum JobListEntry: Identifiable, Sendable, Equatable {
    case job(JobCardSnapshot)
    /// An array and the tasks of it that the current filter shows, in list
    /// order.
    case array(ArrayGroup, shown: [JobCardSnapshot])

    public var id: String {
        switch self {
        case .job(let job): return job.id
        case .array(let group, _): return "array|\(group.id)"
        }
    }
}

/// `shown` (already filtered and sorted) with the tasks of each array of
/// `all` folded into one entry where the first of them appears.
public func groupedJobList(_ shown: [JobCardSnapshot], all: [JobCardSnapshot]) -> [JobListEntry] {
    let groups = arrayGroups(all)
    var entries: [JobListEntry] = []
    var slot: [String: Int] = [:]
    var folded: [String: [JobCardSnapshot]] = [:]
    for job in shown {
        guard let parts = arrayTaskParts(job.jobId),
              let group = groups[arrayGroupKey(job, parent: parts.parent)]
        else {
            entries.append(.job(job))
            continue
        }
        if slot[group.id] == nil {
            slot[group.id] = entries.count
            entries.append(.array(group, shown: []))
        }
        folded[group.id, default: []].append(job)
    }
    for (id, index) in slot {
        if case .array(let group, _) = entries[index] {
            entries[index] = .array(group, shown: folded[id] ?? [])
        }
    }
    return entries
}

/// Job transitions as the popover announces them: one per job, or one for
/// all transitions of the tasks of one array, so a failed task is never
/// hidden behind the completions of its siblings.
public enum TransitionGroup: Equatable, Sendable {
    case single(AlertTransition)
    /// The array and its transitions; the array's state (`ArrayGroup.summary`,
    /// `ArrayGroup.failed`) comes from the current cards.
    case array(ArrayGroup, [AlertTransition])
}

/// `transitions` in order, with those of tasks of one array folded into one
/// group where the first of them appears. A single transition of an array
/// stays on its own unless the array has a failed task it does not report.
public func groupTransitionsByArray(_ transitions: [AlertTransition], jobs: [JobCardSnapshot]) -> [TransitionGroup] {
    let groups = arrayGroups(jobs)
    var groupOf: [String: ArrayGroup] = [:]
    for group in groups.values {
        for task in group.tasks { groupOf[task.id] = group }
    }
    var result: [TransitionGroup] = []
    var slot: [String: Int] = [:]
    var members: [String: [AlertTransition]] = [:]
    for transition in transitions {
        guard let group = groupOf[transition.cardKey] else {
            result.append(.single(transition))
            continue
        }
        if slot[group.id] == nil {
            slot[group.id] = result.count
            result.append(.single(transition))
        }
        members[group.id, default: []].append(transition)
    }
    for (id, index) in slot {
        guard let group = groups[id], let list = members[id] else { continue }
        let firstFailure = group.failed.first
        let reportsFailure = list.contains { $0.cardKey == firstFailure?.id && $0.kind == .failed }
        if list.count == 1, firstFailure == nil || reportsFailure {
            result[index] = .single(list[0])
        } else {
            result[index] = .array(group, list)
        }
    }
    return result
}

// MARK: What can be done with a job

/// Hand-offs that change a job (`JOB_CHANGING_ACTIONS` in `snapshot.rs`).
public let jobChangingActions: Set<String> = ["restart", "cancel-graceful", "cancel-queued", "rerun", "down"]

public extension JobCardSnapshot {
    /// The hand-offs offered for the job, primary first: the poller's
    /// `actions`, or for a snapshot without them the same rule the poller
    /// applies (`job_actions` in `snapshot.rs`).
    var offeredActions: [String] {
        if let actions, !actions.isEmpty { return actions }
        let current = freshness == .live && !isTargetAmbiguous
        var offered: [String]
        switch lifecycle {
        case .finished:
            offered = hasFailedOutcome ? ["debug", "logs", "status"] : ["status", "logs"]
            if rerunFile != nil, !isTargetAmbiguous { offered.append("rerun") }
        case .queued:
            offered = ["watch", "status"]
            if current { offered.append("cancel-queued") }
        case .running:
            offered = ["watch", "logs", "status"]
            if current {
                if !(remote == nil && jobId.hasPrefix("local-")) { offered.append("shell") }
                offered += ["restart", "cancel-graceful"]
            }
        }
        return offered
    }
}

/// The actions offered for one job: the poller's `actions` for it, minus
/// what example data, an ambiguous target, or data that is no longer live
/// rules out.
public struct JobActions: Equatable, Sendable {
    /// The terminal hand-off of the primary button: `debug`, `status`,
    /// `watch`, or `logs`.
    public let primary: String
    /// Typed hand-off verb for `primary`.
    public var primaryAction: HandOffAction { HandOffAction(rawValue: primary) ?? .watch }
    public let primaryTitle: String
    public let primaryHelp: String
    /// `nil` when logs can be opened; otherwise why not.
    public let logsUnavailable: String?
    /// Whether any hand-off (open, copy) is allowed at all.
    public let handoffsAllowed: Bool
    /// The action that changes the job at its stage, whether or not it is
    /// offered right now (see `changeUnavailable`).
    public let change: Change?

    public enum Change: Equatable, Sendable {
        /// Ask a running job's supervisor to stop services and end the job
        /// (`cancel-graceful`: `hpc-compose cancel --graceful`).
        case requestStop
        /// Take a queued job out of the queue (`cancel-queued`:
        /// `hpc-compose cancel`).
        case withdraw
        /// Submit the job's current files again (`rerun`).
        case rerun

        /// Typed hand-off verb corresponding to this change.
        public var handoffAction: HandOffAction {
            switch self {
            case .requestStop: return .cancelGraceful
            case .withdraw: return .cancelQueued
            case .rerun: return .rerun
            }
        }

        /// The hand-off name in `JobCardSnapshot.actions`.
        public var action: String { handoffAction.rawValue }
    }

    /// `Stop…`, `Withdraw…`, or `Rerun…`; the dialog behind it says the rest.
    public var changeTitle: String? {
        switch change {
        case .requestStop: return "Stop…"
        case .withdraw: return "Withdraw…"
        case .rerun: return "Rerun…"
        case nil: return nil
        }
    }

    /// `nil` when the change can be started; otherwise why not.
    public let changeUnavailable: String?
    public let changeHelp: String

    /// Shell steps join a running service inside a Slurm allocation.
    public let shellAllowed: Bool
}

/// How the user can put an alert aside. Both change only what this app shows
/// and sends; nothing reaches Slurm.
public enum AlertDismissal: String, CaseIterable, Sendable {
    /// The outcome of a finished job was looked at (`hpc-compose-bar ack`).
    case markSeen = "mark-seen"
    /// Mute a live job's non-urgent alerts for an hour (`snooze`). The
    /// poller never mutes a failure, so this is not offered for one.
    case snooze

    public var title: String {
        switch self {
        case .markSeen: return "Mark as Seen"
        case .snooze: return "Snooze 1 Hour"
        }
    }

    /// The dismissal that fits an alert of `alertKind` (`job.failed`).
    public init?(alertKind: String) {
        switch alertKind {
        case "job.failed", "job.completed": self = .markSeen
        case "job.degraded", "job.recovered": self = .snooze
        default: return nil
        }
    }

    /// Typed `hpc-compose-bar` command that dismisses `job`'s alert.
    public func command(for job: JobCardSnapshot) -> BarCliCommand {
        switch self {
        case .markSeen: return .ack(job: job)
        case .snooze: return .snooze(job: job, minutes: 60)
        }
    }

    /// Arguments of `hpc-compose-bar` that dismiss `job`'s alert.
    public func arguments(for job: JobCardSnapshot) -> [String] {
        command(for: job).arguments
    }
}

public extension JobCardSnapshot {
    /// Whether the job's non-urgent alerts are muted now (never true for terminal jobs).
    func isSnoozed(nowUnix: UInt64) -> Bool { !terminal && (snoozedUntilUnix ?? 0) > nowUnix }

    /// The dismissal offered on the card: a finished job nobody looked at
    /// yet can be marked as seen, a live one snoozed unless it is muted
    /// already or needs action, which no snooze would silence.
    func dismissal(nowUnix: UInt64) -> AlertDismissal? {
        if terminal { return seen == true || attention == .none ? nil : .markSeen }
        return attention == .actionRequired || isSnoozed(nowUnix: nowUnix) ? nil : .snooze
    }
}

/// Whether dismissing `cardKey` with `dismissal` should also acknowledge
/// `transition` in the popover's toast list. Snoozing never silences urgent
/// transitions (failures or live jobs needing action).
public func shouldAcknowledgeTransition(
    _ transition: AlertTransition,
    forCardKey cardKey: String,
    dismissal: AlertDismissal
) -> Bool {
    guard transition.cardKey == cardKey else { return false }
    switch dismissal {
    case .markSeen: return true
    case .snooze: return !transition.urgent
    }
}

/// The words of the confirmation before a job is stopped or withdrawn. The
/// CLI asks again for a remote job, but acts at once on a tracked local one,
/// so for that one the dialog is the only confirmation and must say so.
public struct StopPrompt: Equatable, Sendable {
    public let title: String
    public let detail: String
    public let changeTitle: String

    /// `withdraw` asks about a queued job instead of a running one.
    public init(job: JobCardSnapshot, withdraw: Bool) {
        title = withdraw ? "Withdraw queued job \(job.jobId)?" : "Stop job \(job.jobId)?"
        let what = withdraw ? "It leaves the queue without running." : "Its services get time to shut down."
        let when = (job.remote ?? "").isEmpty
            ? "Sent as soon as Terminal opens."
            : "Terminal asks once more first."
        detail = "\(what) \(when)"
        changeTitle = withdraw ? "Withdraw" : "Stop Job"
    }
}

/// `freshness` is the job's effective freshness (a dead poller makes a card
/// written as live stale): nothing that changes or enters the job is offered
/// unless it is live.
public func jobActions(
    for job: JobCardSnapshot,
    freshness: Freshness? = nil,
    exampleData: Bool = false
) -> JobActions {
    let lifecycle = job.lifecycle
    let ambiguous = job.isTargetAmbiguous
    let current = (freshness ?? job.freshness) == .live
    var offered = job.offeredActions
    if ambiguous {
        offered.removeAll { jobChangingActions.contains($0) || $0 == "shell" }
    } else if !current {
        // A finished job can still be rerun; the live job cannot be entered
        // or stopped on data that is no longer current.
        offered.removeAll { $0 == "shell" || (jobChangingActions.contains($0) && $0 != "rerun") }
    }
    let remote = !(job.remote ?? "").isEmpty
    let primary = offered.first { ["debug", "status", "watch", "logs"].contains($0) }
        ?? (lifecycle == .finished ? "status" : "watch")
    let (title, help): (String, String) = {
        switch primary {
        case "debug":
            return ("Open Debug", "Open hpc-compose debug for job \(job.jobId) in Terminal")
        case "status":
            return ("Status", "Open hpc-compose status for job \(job.jobId) in Terminal")
        case "logs":
            return ("Logs", "Open the logs of job \(job.jobId) in Terminal")
        default:
            return remote
                ? ("Watch", "Open the interactive hpc-compose watch view for job \(job.jobId) on \(job.remote ?? "the login node") in Terminal")
                : ("Watch", "Open the interactive hpc-compose watch view for job \(job.jobId) in Terminal")
        }
    }()
    // Example data offers nothing. A job whose project is ambiguous keeps
    // the read-only hand-offs, but nothing that changes it or enters it:
    // which project's files and services it runs is not known.
    let blocked: String? = exampleData ? "Example data: actions are off" : nil
    let change: JobActions.Change = {
        switch lifecycle {
        case .finished: return .rerun
        case .running: return .requestStop
        case .queued: return .withdraw
        }
    }()
    let changeUnavailable: String? = {
        if let blocked { return blocked }
        if offered.contains(change.action) { return nil }
        if ambiguous {
            return "More than one tracked project lists job \(job.jobId); which one submitted it is not known"
        }
        if change == .rerun, job.rerunFile == nil {
            return "The original application file could not be mapped to this project"
        }
        if !current, change != .rerun {
            return "Job \(job.jobId) is not observed live right now; refresh first"
        }
        return "Not offered for job \(job.jobId)"
    }()
    let changeHelp: String = {
        if let changeUnavailable { return changeUnavailable }
        switch change {
        case .rerun: return "Preview and submit the current contents of \(job.rerunFile ?? "the job's files") again"
        case .requestStop: return "Ask the job's supervisor to stop its services and end job \(job.jobId)"
        case .withdraw: return "Take queued job \(job.jobId) out of the queue (hpc-compose cancel)"
        }
    }()
    let logsUnavailable: String? = {
        if let blocked { return blocked }
        if offered.contains("logs") { return nil }
        return lifecycle == .queued ? "No logs before the job starts" : "Logs are not offered for job \(job.jobId)"
    }()
    return JobActions(
        primary: primary,
        primaryTitle: title,
        primaryHelp: blocked ?? help,
        logsUnavailable: logsUnavailable,
        handoffsAllowed: blocked == nil,
        change: change,
        changeUnavailable: changeUnavailable,
        changeHelp: changeHelp,
        shellAllowed: blocked == nil && offered.contains("shell")
    )
}

public extension JobActions {
    /// Whether `service` of a job with these actions can get a shell step:
    /// the job runs in a Slurm allocation and the service is up.
    func canShell(_ service: ServiceBrief) -> Bool {
        shellAllowed && ["running", "ready", "starting"].contains(service.status)
    }
}

// MARK: Shell words

/// `arg` as one shell word, like `quote_shell_arg` in `launcher.rs`.
public func quoteShellArg(_ arg: String) -> String {
    let plain = !arg.isEmpty && arg.unicodeScalars.allSatisfy { scalar in
        scalar.isASCII && (CharacterSet.alphanumerics.contains(scalar) || "/._-=:@".unicodeScalars.contains(scalar))
    }
    return plain ? arg : "'" + arg.replacingOccurrences(of: "'", with: "'\\''") + "'"
}

/// Splits a shell command line into words: single and double quotes and
/// backslash escapes are resolved; `&&` is a word of its own.
public func shellWords(_ line: String) -> [String] {
    var words: [String] = []
    var current = ""
    var inWord = false
    var quote: Character?
    var escaped = false
    for ch in line {
        if escaped {
            current.append(ch)
            escaped = false
            inWord = true
            continue
        }
        if let open = quote {
            if ch == open {
                quote = nil
            } else if ch == "\\" && open == "\"" {
                escaped = true
            } else {
                current.append(ch)
            }
            continue
        }
        switch ch {
        case "'", "\"":
            quote = ch
            inWord = true
        case "\\":
            escaped = true
        case " ", "\t", "\n":
            if inWord { words.append(current) }
            current = ""
            inWord = false
        default:
            current.append(ch)
            inWord = true
        }
    }
    if inWord { words.append(current) }
    return words
}

/// What a rerun preview (`hpc-compose-bar open --action rerun --dry-run`)
/// will run: the folder it runs in, the Compose files in order (the primary
/// file first, then the overrides), and the cluster.
public struct RerunCommandSummary: Equatable, Sendable {
    public let projectDir: String?
    public let files: [String]
    public let profile: String?
    public let remote: String?
    public let local: Bool

    public init(command: String) {
        let words = shellWords(command)
        var dir: String?
        var body = words[...]
        if words.count >= 3, words[0] == "cd", words[2] == "&&" {
            dir = words[1]
            body = words[3...]
        }
        var files: [String] = []
        var profile: String?
        var remote: String?
        var local = false
        var iterator = body.makeIterator()
        while let word = iterator.next() {
            switch word {
            case "-f", "--file": if let file = iterator.next() { files.append(file) }
            case "--profile": profile = iterator.next()
            case "--local": local = true
            case "--remote": remote = ""
            default:
                if word.hasPrefix("--remote=") { remote = String(word.dropFirst("--remote=".count)) }
                if word.hasPrefix("--profile=") { profile = String(word.dropFirst("--profile=".count)) }
            }
        }
        projectDir = dir
        self.files = files
        self.profile = profile
        self.remote = remote
        self.local = local
    }

    /// `files` relative to `projectDir` where they lie inside it.
    public var displayFiles: [String] {
        guard let projectDir, !projectDir.isEmpty else { return files }
        let prefix = projectDir.hasSuffix("/") ? projectDir : projectDir + "/"
        return files.map { $0.hasPrefix(prefix) ? String($0.dropFirst(prefix.count)) : $0 }
    }
}

/// Read-only tracked-job subcommands of `hpc-compose` allowed in a `Next`
/// command (mirrors `safe_next_subcommand_spec` in `fetch_guard.rs`).
let allowedNextSubcommands: Set<String> = [
    "status", "logs", "stats", "debug", "events", "diff", "watch",
]

/// The `Next` command of a failure as it must run for `job`: in the job's
/// project folder and against its verified profile and login host. Fails
/// closed (`nil`) for non-`hpc-compose` commands, disallowed subcommands
/// (including `pull` and `ps`), any remote-supplied `--profile` or `--remote`
/// flag, or a `projectRoot` containing control characters (mirrors
/// `safe_next_subcommand_spec` in `fetch_guard.rs` and `resolved_fix_command`
/// in `launcher.rs`).
public func qualifiedNextCommand(_ command: String, for job: JobCardSnapshot) -> String? {
    let words = shellWords(command)
    guard words.count >= 2, words[0] == "hpc-compose", allowedNextSubcommands.contains(words[1]) else {
        return nil
    }
    for word in words.dropFirst(2) {
        if word == "--profile" || word == "--remote"
            || word.hasPrefix("--profile=") || word.hasPrefix("--remote=")
        {
            return nil
        }
    }
    var out = words
    if let profile = job.profile, !profile.isEmpty {
        out += ["--profile", profile]
    }
    if let remote = job.remote, !remote.isEmpty {
        out.append("--remote=\(remote)")
    }
    let line = out.map(quoteShellArg).joined(separator: " ")
    guard !job.projectRoot.isEmpty else { return line }
    if job.projectRoot.unicodeScalars.contains(where: { CharacterSet.controlCharacters.contains($0) }) {
        return nil
    }
    return "cd \(quoteShellArg(job.projectRoot)) && \(line)"
}

public extension PostMortemSnapshot {
    /// Returns the validated, target-qualified next command for `job`: uses
    /// Rust-computed `next_command` (or backwards-compatible `fix_command`)
    /// directly when present, falling back to `qualifiedNextCommand` only for
    /// older snapshots.
    func resolvedNextCommand(for job: JobCardSnapshot) -> String? {
        if let precomputed = resolvedNextCommand { return precomputed }
        return fix.flatMap { qualifiedNextCommand($0, for: job) }
    }
}

/// The launcher action (`hpc-compose-bar copy --action`) that produces the
/// same command as a `Next` command for `job`, when there is one: the copy
/// then takes the same route as the card's own Copy button.
public func launcherAction(forNextCommand command: String, job: JobCardSnapshot) -> String? {
    let words = shellWords(command)
    guard words.count >= 2, words[0] == "hpc-compose", ["debug", "status", "watch"].contains(words[1]) else { return nil }
    // Only `<verb> --job-id <this job>` with nothing else maps exactly.
    let rest = Array(words.dropFirst(2))
    guard rest == ["--job-id", job.jobId] else { return nil }
    return words[1]
}
