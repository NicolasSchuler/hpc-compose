import Foundation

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
