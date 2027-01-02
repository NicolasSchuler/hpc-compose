import Foundation

// MARK: Alert toasts, coalescing, urgency, and key memory

/// Transitions of several tasks of one Slurm array, shown as one toast that
/// states what the whole array did, so a failed task is never hidden behind
/// the completions of its siblings.
public struct ArrayToast: Equatable, Sendable {
    /// `ArrayGroup.id` of the array.
    public let groupId: String
    public let members: [AlertTransition]
    /// `501`.
    public let arrayId: String
    public let displayName: String
    /// `1 failed, 9 done · task 9 ran out of memory`.
    public let summary: String
    /// A task of the array failed or needs action.
    public let hasFailure: Bool
    /// The card Inspect opens: the first failed task, else the newest member.
    public let inspectKey: String

    public init(
        groupId: String,
        members: [AlertTransition],
        arrayId: String,
        displayName: String,
        summary: String,
        hasFailure: Bool,
        inspectKey: String
    ) {
        self.groupId = groupId
        self.members = members
        self.arrayId = arrayId
        self.displayName = displayName
        self.summary = summary
        self.hasFailure = hasFailure
        self.inspectKey = inspectKey
    }

    public var atUnix: UInt64 { members.map(\.atUnix).max() ?? 0 }
}

/// One in-popover alert: a job transition, the transitions of one array, or
/// a cluster sign-in change.
public enum AlertToast: Equatable, Identifiable, Sendable {
    case job(AlertTransition)
    case array(ArrayToast)
    case session(SessionTransition)

    /// How the toast is drawn: its glyph and accent colour.
    public enum Tone: Equatable, Sendable {
        case failure
        case needsAction
        case degraded
        case success
        case ready
        case recovered
        case signIn
    }

    public var id: String {
        switch self {
        case .job(let transition): return transition.id
        case .array(let toast): return "array|\(toast.groupId)|\(toast.members.map(\.id).joined(separator: ","))"
        case .session(let transition): return transition.id
        }
    }

    /// The line under the title. A failed job is explained by its card, in
    /// plain words, rather than by the raw outcome of the transition.
    public func detail(jobs: [JobCardSnapshot]) -> String {
        if case .job(let transition) = self, transition.kind == .failed,
           let job = jobs.first(where: { $0.id == transition.cardKey }), job.postMortem != nil
        {
            return job.cardAlertLine ?? job.failureHeadline
        }
        return summary
    }

    /// The transition keys a dismissal acknowledges.
    public var memberIds: [String] {
        switch self {
        case .job(let transition): return [transition.id]
        case .array(let toast): return toast.members.map(\.id)
        case .session(let transition): return [transition.id]
        }
    }

    /// Session changes are never urgent, matching the Rust ledger events.
    public var urgent: Bool {
        switch self {
        case .job(let transition): return transition.urgent
        case .array(let toast): return toast.hasFailure || toast.members.contains(where: \.urgent)
        case .session: return false
        }
    }

    public var atUnix: UInt64 {
        switch self {
        case .job(let transition): return transition.atUnix
        case .array(let toast): return toast.atUnix
        case .session(let transition): return transition.atUnix
        }
    }

    /// What happened (`Failed`, `Sign-in needed`), or the array it happened
    /// to: the part of the title that is never cut.
    public var verb: String {
        let label: String
        switch self {
        case .job(let transition): label = transition.label
        case .array(let toast): return "Array \(toast.arrayId)"
        case .session(let transition): label = transition.label
        }
        return label.prefix(1).uppercased() + label.dropFirst()
    }

    /// Whom it is about: the job, the array's name, or the cluster.
    public var subject: String {
        switch self {
        case .job(let transition): return transition.displayName
        case .array(let toast): return toast.displayName
        case .session(let transition): return transition.profile
        }
    }

    /// The line under the title; a session change drops the clause the title
    /// already carries.
    public var summary: String {
        switch self {
        case .job(let transition): return transition.summary
        case .array(let toast): return toast.summary
        case .session(let transition): return transition.detail
        }
    }

    public var tone: Tone {
        switch self {
        case .job(let transition):
            switch transition.kind {
            case .failed: return .failure
            case .degraded: return transition.urgent ? .needsAction : .degraded
            case .completed: return .success
            case .ready: return .ready
            case .recovered: return .recovered
            }
        case .array(let toast):
            if toast.hasFailure { return .failure }
            if toast.members.contains(where: { $0.kind == .degraded && $0.urgent }) { return .needsAction }
            if toast.members.contains(where: { $0.kind == .degraded }) { return .degraded }
            return .success
        case .session(let transition):
            return transition.kind == .signInRequired ? .signIn : .recovered
        }
    }
}

/// `transitions` as toasts: one per job, one per array (see
/// `groupTransitionsByArray`).
public func coalescedJobToasts(_ transitions: [AlertTransition], jobs: [JobCardSnapshot]) -> [AlertToast] {
    groupTransitionsByArray(transitions, jobs: jobs).map { group in
        switch group {
        case .single(let transition):
            return .job(transition)
        case .array(let array, let members):
            let firstFailure = array.failed.first
            return .array(ArrayToast(
                groupId: array.id,
                members: members,
                arrayId: array.parentId,
                displayName: array.displayName,
                summary: array.alertSummary,
                hasFailure: firstFailure != nil,
                inspectKey: firstFailure?.id ?? members.max { $0.atUnix < $1.atUnix }?.cardKey ?? ""
            ))
        }
    }
}

/// Computes the prioritized list of pending popover toasts for `snapshot`,
/// filtering out demo data, already-acknowledged transitions, and sign-in
/// toasts duplicated by an active `Sign in` button in the accounts footer.
public func buildPendingToasts(
    snapshot: BarSnapshot?,
    acknowledged: [String]
) -> [AlertToast] {
    guard let snap = snapshot, !snap.demo else { return [] }
    let jobs = snap.jobs
    let open = snap.transitions.filter { !acknowledged.contains($0.id) }
    let jobToasts = coalescedJobToasts(open, jobs: jobs)
    let needSignIn = Set(snap.sessions.filter { $0.freshness == .authRequired }.map(\.id))
    let sessionToasts = snap.sessionTransitions
        .filter { !($0.kind == .signInRequired && needSignIn.contains($0.sessionKey)) }
        .filter { !acknowledged.contains($0.id) }
        .map(AlertToast.session)
    let urgency = Dictionary(jobs.map { ($0.id, $0.attention.urgency) }, uniquingKeysWith: max)
    func cardUrgency(_ toast: AlertToast) -> Int {
        switch toast {
        case .job(let transition): return urgency[transition.cardKey] ?? 0
        case .array(let array): return array.hasFailure ? VisualAttention.actionRequired.urgency : 0
        case .session: return 0
        }
    }
    return (jobToasts + sessionToasts).sorted {
        ($0.urgent ? 1 : 0, cardUrgency($0), $0.atUnix) > ($1.urgent ? 1 : 0, cardUrgency($1), $1.atUnix)
    }
}

/// Appends `key` to `list` if absent, trimming the oldest entries to stay
/// within `maxCount`. Returns `true` when `list` changed.
@discardableResult
public func rememberKey(_ key: String, in list: inout [String], maxCount: Int) -> Bool {
    guard !list.contains(key) else { return false }
    list.append(key)
    if maxCount > 0, list.count > maxCount {
        list.removeFirst(list.count - maxCount)
    }
    return true
}

// MARK: Settings read from `hpc-compose-bar config --json`

/// Effective configuration decoded via `JSONDecoder` from
/// `hpc-compose-bar config --json` (`EffectiveConfigOutput` in `config.rs`).
public struct EffectiveConfig: Codable, Equatable, Sendable {
    public struct KeepalivePolicy: Codable, Equatable, Sendable {
        public let mode: String
        public let capHours: UInt64?

        enum CodingKeys: String, CodingKey {
            case mode
            case capHours = "cap_hours"
        }

        public init(mode: String, capHours: UInt64? = nil) {
            self.mode = mode
            self.capHours = capHours
        }
    }

    public struct QuietHours: Codable, Equatable, Sendable {
        public let enabled: Bool
        public let start: String
        public let end: String

        public init(enabled: Bool, start: String, end: String) {
            self.enabled = enabled
            self.start = start
            self.end = end
        }
    }

    public let schemaVersion: Int?
    public let configPath: String?
    public let pollIntervalSeconds: UInt64?
    public let glanceMode: String?
    public let petEnabled: Bool?
    public let keepalivePolicy: KeepalivePolicy?
    public let quietHours: QuietHours?
    public let hpcComposeBin: String?
    public let sshBin: String?
    public let terminal: String?

    enum CodingKeys: String, CodingKey {
        case schemaVersion = "schema_version"
        case configPath = "config_path"
        case pollIntervalSeconds = "poll_interval_seconds"
        case glanceMode = "glance_mode"
        case petEnabled = "pet_enabled"
        case keepalivePolicy = "keepalive_policy"
        case quietHours = "quiet_hours"
        case hpcComposeBin = "hpc_compose_bin"
        case sshBin = "ssh_bin"
        case terminal
    }

    public init(
        schemaVersion: Int? = 1,
        configPath: String? = nil,
        pollIntervalSeconds: UInt64? = BarTimings.defaultPollIntervalSeconds,
        glanceMode: String? = "counts",
        petEnabled: Bool? = false,
        keepalivePolicy: KeepalivePolicy? = KeepalivePolicy(mode: "while_jobs_active"),
        quietHours: QuietHours? = QuietHours(enabled: true, start: "22:00", end: "07:00"),
        hpcComposeBin: String? = "hpc-compose",
        sshBin: String? = "ssh",
        terminal: String? = nil
    ) {
        self.schemaVersion = schemaVersion
        self.configPath = configPath
        self.pollIntervalSeconds = pollIntervalSeconds
        self.glanceMode = glanceMode
        self.petEnabled = petEnabled
        self.keepalivePolicy = keepalivePolicy
        self.quietHours = quietHours
        self.hpcComposeBin = hpcComposeBin
        self.sshBin = sshBin
        self.terminal = terminal
    }

    /// Decodes `EffectiveConfig` from UTF-8 JSON emitted by `hpc-compose-bar config --json`.
    public static func decodeJSON(_ text: String) throws -> EffectiveConfig {
        try JSONDecoder().decode(EffectiveConfig.self, from: Data(text.utf8))
    }

    /// `Every 30 s while a job runs; stops when nothing runs.`
    public var pollingSummary: String {
        let seconds = effectivePollIntervalSeconds(
            configured: pollIntervalSeconds,
            lowPowerMode: false
        )
        let cadence = "Every \(shortAge(seconds)) while a job runs (at least 2m apart in Low Power Mode)"
        switch keepalivePolicy?.mode {
        case "manual": return "Clusters are polled only when you refresh; local projects refresh by themselves."
        case "cap_hours":
            let hours = keepalivePolicy?.capHours.map(String.init) ?? "a few"
            return "\(cadence), for up to \(hours) h after a sign-in."
        default: return "\(cadence); stops when nothing runs."
        }
    }

    /// `On, 22:00 to 07:00 (quiet now)`; `minuteOfDay` is the local time.
    public func quietHoursSummary(minuteOfDay: Int) -> String {
        guard let qh = quietHours, qh.enabled else { return "Off" }
        func minutes(_ clock: String) -> Int? {
            let parts = clock.split(separator: ":").compactMap { Int($0) }
            return parts.count == 2 ? parts[0] * 60 + parts[1] : nil
        }
        guard let from = minutes(qh.start), let until = minutes(qh.end) else {
            return "On, \(qh.start) to \(qh.end)"
        }
        let quiet = from <= until
            ? (from..<until).contains(minuteOfDay)
            : minuteOfDay >= from || minuteOfDay < until
        return "On, \(qh.start) to \(qh.end)\(quiet ? " (quiet now)" : "")"
    }
}

// MARK: Poll-interval scheduling & local project watching

/// Effective background poll interval (at least 30 s, stretched to 120 s in
/// Low Power Mode).
public func effectivePollIntervalSeconds(configured: UInt64?, lowPowerMode: Bool) -> UInt64 {
    let base = configured ?? BarTimings.defaultPollIntervalSeconds
    let floor = lowPowerMode ? BarTimings.lowPowerPollIntervalSeconds : BarTimings.defaultPollIntervalSeconds
    return max(base, floor)
}

/// Delay until the next background poll, or `nil` when idle (all jobs
/// terminal and no quiet-hours / flap-guard deferred alert waiting).
public func secondsUntilNextBackgroundPoll(
    snapshot: BarSnapshot?,
    nowSeconds: TimeInterval,
    lastPollAttemptSeconds: TimeInterval?,
    lowPowerMode: Bool
) -> TimeInterval? {
    guard let snap = snapshot else { return nil }
    let interval = TimeInterval(
        effectivePollIntervalSeconds(configured: snap.pollIntervalSeconds, lowPowerMode: lowPowerMode)
    )
    let lastData = TimeInterval(snap.generatedAtUnix)
    let lastTry = lastPollAttemptSeconds ?? 0
    let regularDelay = max(1, max(lastData, lastTry) + interval - nowSeconds)

    let hasActiveJobs = snap.jobs.contains { !$0.terminal }
    var deferredDelay: TimeInterval?
    if let releaseUnix = snap.nextDeferredReleaseUnix {
        let wakeAt = TimeInterval(releaseUnix.saturatingAdd(1))
        if wakeAt > nowSeconds {
            deferredDelay = max(1, wakeAt - nowSeconds)
        } else if max(lastData, lastTry) < wakeAt {
            deferredDelay = 1
        } else {
            deferredDelay = regularDelay
        }
    }

    switch (hasActiveJobs, deferredDelay) {
    case (true, let d?): return min(regularDelay, d)
    case (true, nil): return regularDelay
    case (false, let d?): return d
    case (false, nil): return nil
    }
}

/// Directories to watch with FSEvents (`SnapshotDirectoryWatcher`) for local
/// projects (projects with no `remote` host, requiring no SSH or 2FA) so newly
/// submitted local jobs refresh automatically even when idle.
///
/// Consumes `project.watchPaths` resolved by `hpc-compose-bar` from
/// `hpc-compose context --format json`, falling back to legacy metadata path
/// probing only when reading an older snapshot without `watch_paths`. Remote
/// projects are NEVER returned, preserving the 0-packet 2FA guard.
public func localProjectWatchPaths(
    from snapshot: BarSnapshot?,
    directoryExists: (String) -> Bool
) -> [String] {
    guard let snap = snapshot, !snap.demo else { return [] }
    var paths = Set<String>()
    for project in snap.projects {
        guard project.state != .misconfigured else { continue }
        guard (project.remote ?? "").trimmingCharacters(in: .whitespaces).isEmpty else { continue }
        let root = project.projectRoot.trimmingCharacters(in: .whitespaces)
        guard !root.isEmpty else { continue }
        if let explicit = project.watchPaths, !explicit.isEmpty {
            var matchedAny = false
            for raw in explicit {
                let trimmed = raw.trimmingCharacters(in: .whitespaces)
                if !trimmed.isEmpty, directoryExists(trimmed) {
                    paths.insert(trimmed)
                    matchedAny = true
                }
            }
            if !matchedAny {
                if let first = explicit.first?.trimmingCharacters(in: .whitespaces), !first.isEmpty {
                    let parent = URL(fileURLWithPath: first).deletingLastPathComponent().path
                    if directoryExists(parent) {
                        paths.insert(parent)
                        continue
                    }
                }
                if directoryExists(root) {
                    paths.insert(root)
                }
            }
        } else {
            // Legacy fallback for snapshots written before `watch_paths` existed.
            let meta = URL(fileURLWithPath: root).appendingPathComponent(".hpc-compose").path
            if directoryExists(meta) {
                paths.insert(meta)
                let jobsDir = URL(fileURLWithPath: meta).appendingPathComponent("jobs").path
                if directoryExists(jobsDir) {
                    paths.insert(jobsDir)
                }
            } else if directoryExists(root) {
                paths.insert(root)
            }
        }
    }
    return paths.sorted()
}

// MARK: Concurrent poll trigger coalescing

/// Coalesces concurrent `poll(manual:)` triggers while a poll is in flight so
/// manual refreshes (⌘R) and local FSEvents triggers are never silently dropped.
public struct PollCoalescer: Equatable, Sendable {
    public private(set) var isPolling: Bool = false
    public private(set) var pendingPollRequested: Bool = false
    public private(set) var pendingPollManual: Bool = false

    public init() {}

    /// Records a poll trigger. Returns `true` when the caller should start the
    /// poll loop immediately, or `false` if a poll is already in flight (queueing
    /// one coalesced follow-up poll and upgrading `pendingPollManual` if any
    /// queued trigger was manual).
    @discardableResult
    public mutating func request(manual: Bool) -> Bool {
        if isPolling {
            pendingPollRequested = true
            pendingPollManual = pendingPollManual || manual
            return false
        }
        isPolling = true
        return true
    }

    /// Consumes the coalesced follow-up poll's `manual` flag if one was queued
    /// while in flight; otherwise marks polling finished and returns `nil`.
    public mutating func consumeNextOrFinish() -> Bool? {
        if pendingPollRequested {
            let nextManual = pendingPollManual
            pendingPollRequested = false
            pendingPollManual = false
            return nextManual
        }
        isPolling = false
        return nil
    }

    /// Resets in-flight and queued state (for example on task cancellation).
    public mutating func cancelAll() {
        isPolling = false
        pendingPollRequested = false
        pendingPollManual = false
    }
}
