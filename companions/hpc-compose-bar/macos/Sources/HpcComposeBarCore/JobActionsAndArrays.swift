import Foundation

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
