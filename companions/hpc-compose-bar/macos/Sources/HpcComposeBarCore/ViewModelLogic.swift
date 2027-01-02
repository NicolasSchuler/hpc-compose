import Foundation

// MARK: Job filtering, searching, and ranking

/// What the job list shows: every job, or the jobs behind one count of the
/// tally. The counts are the filters, so a number and the list it opens can
/// never disagree.
public enum JobFilter: Equatable, Sendable {
    case all
    case bucket(JobTally.Bucket)

    public func includes(_ job: JobCardSnapshot) -> Bool {
        switch self {
        case .all: return true
        case .bucket(let bucket): return JobTally.Bucket(job) == bucket
        }
    }

    /// The filter after a click on `bucket`: that one, or every job again
    /// when it was already chosen.
    public func toggled(_ bucket: JobTally.Bucket) -> JobFilter {
        self == .bucket(bucket) ? .all : .bucket(bucket)
    }
}

/// What a key press does in the open popover.
public enum PopoverKey: Equatable, Sendable {
    /// ↑ and ↓: the job above or below.
    case move(Int)
    /// Space: open or close the selected job's details.
    case toggleDetails
    /// Return: the selected job's main action.
    case primaryAction
    /// ⌘L and ⌘C on the selected job.
    case logs
    case copyJobId
    /// ⌘1 to ⌘9: the nth job of the list.
    case jump(Int)
    /// Esc: step out of the search, the selection, then the filter.
    case leave

    /// Physical ANSI top-row digit keyCodes (`1`..`9`), so `⌘1`–`⌘9` work on
    /// non-US layouts (such as AZERTY) without pressing Shift.
    private static let digitKeyCodes: [UInt16: Int] = [
        18: 1, 19: 2, 20: 3, 21: 4, 23: 5, 22: 6, 26: 7, 28: 8, 25: 9,
    ]

    /// `nil` for a key that means nothing here, or one held with a modifier
    /// other than ⌘.
    public init?(keyCode: UInt16, characters: String?, command: Bool, otherModifiers: Bool) {
        guard !otherModifiers else { return nil }
        if command {
            switch characters?.lowercased() {
            case "l":
                self = .logs
                return
            case "c":
                self = .copyJobId
                return
            case let digit?:
                if let number = Int(digit), (1...9).contains(number) {
                    self = .jump(number)
                    return
                }
            case nil:
                break
            }
            if let number = Self.digitKeyCodes[keyCode] {
                self = .jump(number)
                return
            }
            return nil
        }
        switch keyCode {
        case 125: self = .move(1)
        case 126: self = .move(-1)
        case 49: self = .toggleDetails
        case 36, 76: self = .primaryAction
        case 53: self = .leave
        default: return nil
        }
    }
}

/// Result of pressing `Esc` (`.leave`) in the open popover.
public enum PopoverLeaveOutcome: Equatable, Sendable {
    case clearSearch
    case clearSelection
    case clearFilter
    case closePopover
}

/// Resolves the next step for `Esc` (`.leave`), reconciling any stale
/// `selectedJobId` that is no longer present in `visibleJobIds` so an
/// invisible selection never swallows a keypress before clearing `filter`
/// or closing the popover.
public func resolvePopoverLeave(
    searchText: String,
    selectedJobId: inout String?,
    visibleJobIds: [String],
    filter: JobFilter
) -> PopoverLeaveOutcome {
    if !searchText.isEmpty {
        return .clearSearch
    }
    if let current = selectedJobId, visibleJobIds.contains(current) {
        selectedJobId = nil
        return .clearSelection
    }
    selectedJobId = nil
    if filter != .all {
        return .clearFilter
    }
    return .closePopover
}

/// The id `step` places from `current` in `ids`, stopping at both ends; the
/// first (or, going up, the last) one when `current` is not listed.
public func movedSelection(in ids: [String], from current: String?, by step: Int) -> String? {
    guard let index = current.flatMap(ids.firstIndex) else { return step > 0 ? ids.first : ids.last }
    return ids[min(max(index + step, 0), ids.count - 1)]
}

/// Whether `job` matches a search of the job list: its name, job or task id,
/// project, profile, or login host contains `query` (case-insensitive).
public func jobMatches(_ job: JobCardSnapshot, query: String) -> Bool {
    let needle = query.trimmingCharacters(in: .whitespaces)
    guard !needle.isEmpty else { return true }
    return [job.displayName, job.jobId, job.projectAlias, job.profile ?? "", job.remote ?? ""]
        .contains { $0.localizedCaseInsensitiveContains(needle) }
}

/// List ordering rank: action-required first, then degraded, then active,
/// then terminal.
public func jobListRank(_ job: JobCardSnapshot) -> Int {
    switch job.attention {
    case .actionRequired: return 0
    case .degraded: return 1
    default: return job.terminal ? 3 : 2
    }
}

/// Filters, searches, and stably ranks job cards for the popover list.
public func filteredAndRankedJobs(
    from jobs: [JobCardSnapshot],
    filter: JobFilter,
    searchText: String = ""
) -> [JobCardSnapshot] {
    jobs.enumerated()
        .filter { filter.includes($0.element) && jobMatches($0.element, query: searchText) }
        .sorted { (jobListRank($0.element), $0.offset) < (jobListRank($1.element), $1.offset) }
        .map(\.element)
}

/// Up to this many jobs the list shows full cards; beyond it, one line per
/// job that opens into its card.
public let fullCardLimit = 3

/// Whether a list showing `entries` draws its jobs as one-line rows.
public func usesCompactRows(_ entries: [JobListEntry]) -> Bool {
    let jobs = entries.reduce(0) { total, entry in
        switch entry {
        case .job: return total + 1
        case .array(_, let shown): return total + shown.count
        }
    }
    return jobs > fullCardLimit
}

// MARK: Empty states

/// What the job list says when it has nothing to show, and the one or two
/// actions that help.
public struct EmptyListState: Equatable, Sendable {
    public enum Action: Equatable, Sendable {
        /// A manual poll, with the button's title.
        case refresh(String)
        case clearSearch
        /// Leave the filter and list every job.
        case showAll
        /// Open `projects.toml` in the user's editor.
        case openConfig
    }

    public let symbol: String
    public let title: String
    /// One sentence: what it means or what to do.
    public let detail: String
    /// What else is known, for the tooltip and assistive technology.
    public var note: String?
    /// At most one: the step that helps.
    public var actions: [Action]
    /// Tracked projects the last poll did not update, one line each.
    public var projects: [ProjectLine]

    public init(
        symbol: String,
        title: String,
        detail: String,
        note: String? = nil,
        actions: [Action] = [],
        projects: [ProjectLine] = []
    ) {
        self.symbol = symbol
        self.title = title
        self.detail = detail
        self.note = note
        self.actions = actions
        self.projects = projects
    }
}

/// One tracked project that did not update: `ml-train · cannot reach
/// hpc-compose`, where its jobs run and when it last updated, and why. Under
/// a title that already names the state (`titledState`) or the whole cause
/// (`sharedCause`), or a text that already gives the note (`sharedNote`),
/// only what sets the project apart remains.
public struct ProjectLine: Equatable, Hashable, Sendable {
    public let name: String
    public let status: String?
    public let facts: String
    public let note: String?

    public init(
        _ project: ProjectStatus,
        nowUnix: UInt64,
        titledState: ProjectPollState? = nil,
        sharedCause: UnreachableCause? = nil,
        sharedNote: String? = nil
    ) {
        name = project.label
        let repeats = sharedCause != nil && sharedCause == UnreachableCause(project)
        status = project.state == titledState ? nil : project.state.words
        var facts = repeats ? [] : [project.placement]
        facts.append(project.lastSuccessUnix.map { "updated \(shortAge(nowUnix.saturatingSub($0))) ago" } ?? "never updated")
        // A paused project says so in its state; a failed one that is not
        // retried on its own says that.
        if !project.automaticPolling, project.state != .live, project.state != .paused {
            facts.append("no automatic retry")
        }
        self.facts = facts.joined(separator: " · ")
        note = repeats ? nil : project.note.flatMap { $0.isEmpty || $0 == sharedNote ? nil : $0 }
    }
}

/// Why a project could not be polled, read from its state and note: what
/// failed (`Can't reach haicore`) and the reason in words.
public struct UnreachableCause: Equatable, Sendable {
    /// `Can't reach haicore: connection timed out. Check VPN.`
    public let title: String
    /// Whether changing `projects.toml` is what helps.
    public let isConfiguration: Bool

    /// `nil` for a project that is not unreachable or misconfigured.
    public init?(_ project: ProjectStatus) {
        let note = project.note ?? ""
        let missingFolder = "project folder not found: "
        if project.state == .misconfigured {
            isConfiguration = true
            title = note.hasPrefix(missingFolder)
                ? "Project folder not found: \(note.dropFirst(missingFolder.count))"
                : "Invalid projects.toml entry"
            return
        }
        guard project.state == .unreachable else { return nil }
        isConfiguration = false
        let lower = note.lowercased()
        if lower.contains("not found in path") {
            title = "hpc-compose is not installed, or not on PATH"
            return
        }
        let remote = !(project.remote ?? "").isEmpty
        let place = remote ? "Can't reach \(project.placement)" : "hpc-compose does not answer on this machine"
        // The poller's own limit (`hpc-compose timed out after 20s`) also
        // means that the login host was silent when the project is remote.
        let reason: String?
        if lower.contains("could not resolve") {
            reason = "host name not found. Check VPN."
        } else if lower.contains("timed out") {
            reason = remote ? "connection timed out. Check VPN." : "it timed out."
        } else if lower.contains("connection refused") {
            reason = "connection refused."
        } else if lower.contains("no route to host") || lower.contains("network is unreachable") {
            reason = "no network route. Check VPN."
        } else if lower.contains("permission denied") {
            reason = "permission denied."
        } else {
            reason = nil
        }
        title = reason.map { "\(place): \($0)" } ?? place
    }
}

/// `haicore, horeka +2`: the distinct profiles of `sessions`.
private func sessionProfileNames(_ sessions: [ClusterSessionSnapshot]) -> String {
    var seen: [String] = []
    for session in sessions where !seen.contains(session.profile) { seen.append(session.profile) }
    let shown = seen.prefix(2).joined(separator: ", ")
    return seen.count > 2 ? "\(shown) +\(seen.count - 2)" : shown
}

/// Pure resolver for what the job list shows when `filter` and `searchText`
/// leave no rows to render.
public func resolveEmptyListState(
    snapshot: BarSnapshot?,
    snapshotReadError: String?,
    filter: JobFilter,
    searchText: String,
    nowUnix: UInt64,
    pollIntervalOverride: UInt64?,
    willRetryAutomatically: Bool
) -> EmptyListState {
    guard let snap = snapshot else {
        if let snapshotReadError {
            return EmptyListState(
                symbol: "exclamationmark.triangle",
                title: "Status file unreadable",
                detail: "A refresh writes a new one.",
                note: "snapshot.json could not be read: \(snapshotReadError)",
                actions: [.refresh("Refresh now")]
            )
        }
        return EmptyListState(
            symbol: "hourglass",
            title: "Waiting for the first poll",
            detail: "Refresh to poll your tracked projects now.",
            actions: [.refresh("Refresh now")]
        )
    }
    if !searchText.trimmingCharacters(in: .whitespaces).isEmpty,
       !filteredAndRankedJobs(from: snap.jobs, filter: filter, searchText: "").isEmpty
    {
        return EmptyListState(
            symbol: "magnifyingglass",
            title: "No matching jobs",
            detail: "Nothing matches “\(searchText)”.",
            actions: [.clearSearch]
        )
    }
    if case .bucket(let bucket) = filter, !snap.jobs.isEmpty {
        let incomplete = !snap.projectsNotUpdating.isEmpty || !snap.everySessionLive(
            nowUnix: nowUnix,
            pollIntervalOverride: pollIntervalOverride
        )
        return EmptyListState(
            symbol: "line.3.horizontal.decrease",
            title: bucket == .needsYou ? "Nothing needs you" : "No \(bucket.title.lowercased()) jobs",
            detail: incomplete ? "Not every project is updating, so this may be incomplete." : "Jobs in other states are hidden.",
            actions: [.showAll]
        )
    }
    let checked = "Last poll \(shortAge(nowUnix.saturatingSub(snap.generatedAtUnix))) ago."
    if let state = snap.monitoringState {
        return resolveMonitoringEmptyState(
            monitoring: state,
            snap: snap,
            now: nowUnix,
            checked: checked,
            willRetryAutomatically: willRetryAutomatically
        )
    }
    // A snapshot from a poller that does not report its projects: what
    // the cluster sessions say.
    let sessions = snap.prioritizedSessions(
        nowUnix: nowUnix,
        pollIntervalOverride: pollIntervalOverride
    )
    func itemFreshness(_ session: ClusterSessionSnapshot) -> Freshness {
        snap.effectiveItemFreshness(
            session.freshness,
            nowUnix: nowUnix,
            pollIntervalOverride: pollIntervalOverride
        )
    }
    let needSignIn = sessions.filter { itemFreshness($0) == .authRequired }
    let paused = sessions.filter { snap.isPaused($0) }
    let unreachable = sessions.filter {
        let freshness = itemFreshness($0)
        return (freshness == .offline || freshness == .stale) && !snap.isPaused($0)
    }
    if snap.jobs.isEmpty {
        if !needSignIn.isEmpty {
            return EmptyListState(
                symbol: "key",
                title: "Sign in to see jobs on \(sessionProfileNames(needSignIn))",
                detail: "Jobs there are not polled until you sign in below.",
                note: checked
            )
        }
        if let first = unreachable.first {
            return EmptyListState(
                symbol: "wifi.exclamationmark",
                title: "Can't reach \(first.loginHost)",
                detail: "Jobs of \(first.profile) are unknown, not absent.",
                note: ([first.note.map { "\($0)." }].compactMap { $0 }
                    + ["No automatic retry until a job is known.", checked]).joined(separator: " "),
                actions: [.refresh("Retry")]
            )
        }
        if !paused.isEmpty {
            return EmptyListState(
                symbol: "pause.circle",
                title: "Polling paused",
                detail: "Nothing runs, so only a refresh (⌘R) finds new jobs.",
                note: "Automatic polling of \(sessionProfileNames(paused)) stopped to keep SSH closed. \(checked)",
                actions: [.refresh("Check now")]
            )
        }
        return EmptyListState(
            symbol: "tray",
            title: "No jobs in tracked projects",
            detail: "New jobs appear when you open this menu or refresh.",
            note: checked,
            actions: [.refresh("Check now")]
        )
    }
    return EmptyListState(symbol: "tray", title: "No jobs", detail: checked)
}

private func resolveMonitoringEmptyState(
    monitoring state: MonitoringState,
    snap: BarSnapshot,
    now: UInt64,
    checked: String,
    willRetryAutomatically: Bool
) -> EmptyListState {
    let notUpdating = snap.projectsNotUpdating
    let lines = notUpdating.map { ProjectLine($0, nowUnix: now) }
    /// How many projects are in `state`, and the cause when they share one.
    func failures(_ state: ProjectPollState) -> (count: Int, shared: UnreachableCause?) {
        let causes = notUpdating.filter { $0.state == state }.map(UnreachableCause.init)
        let first = causes.first ?? nil
        return (causes.count, causes.allSatisfy { $0 == first } ? first : nil)
    }
    let lastSuccess = snap.lastSuccessUnix
        .map { "Last successful poll \(shortAge(now.saturatingSub($0))) ago." } ?? "No poll has succeeded yet."
    let unknown = "Your jobs are unknown, not absent."
    let pollingNote = snap.projects.allSatisfy(\.automaticPolling)
        ? "New jobs appear when you open this menu or refresh."
        : "Nothing runs, so only a refresh (⌘R) finds new jobs."
    let notUpdatingCount = notUpdating.count == 1
        ? "1 of \(snap.projects.count) projects is not updating"
        : "\(notUpdating.count) of \(snap.projects.count) projects are not updating"
    if snap.jobs.isEmpty {
        switch state {
        case .firstSync:
            return EmptyListState(
                symbol: "hourglass",
                title: "Waiting for the first poll",
                detail: "Refresh to poll your tracked projects now.",
                actions: [.refresh("Refresh now")]
            )
        case .noProjects:
            return EmptyListState(
                symbol: "folder.badge.plus",
                title: "No projects tracked",
                detail: "Add the folder of a project to projects.toml.",
                note: "Or run hpc-compose-bar add in the project's folder.",
                actions: [.openConfig]
            )
        case .active, .connectedIdle:
            return EmptyListState(
                symbol: "checkmark.circle",
                title: "Connected · no running or queued jobs",
                detail: pollingNote,
                note: checked,
                actions: [.refresh("Check now")]
            )
        case .paused:
            return EmptyListState(
                symbol: "pause.circle",
                title: "Polling paused",
                detail: "Nothing runs, so only a refresh (⌘R) finds new jobs.",
                note: "Automatic polling stopped to keep SSH closed. \(lastSuccess)",
                actions: [.refresh("Check now")],
                projects: lines
            )
        case .authRequired:
            let note = notUpdating.first { $0.state == .authRequired }?.note.flatMap { $0.isEmpty ? nil : $0 }
            return EmptyListState(
                symbol: "key",
                title: "Sign in to see your jobs",
                detail: "\(note ?? "Nothing was polled: a cluster needs a sign-in").",
                note: "\(unknown) \(lastSuccess)",
                projects: notUpdating.map {
                    ProjectLine($0, nowUnix: now, titledState: .authRequired, sharedNote: note)
                }
            )
        case .unreachable:
            let retries = willRetryAutomatically
                && notUpdating.contains { $0.state == .unreachable && $0.automaticPolling }
            let (failed, shared) = failures(.unreachable)
            return EmptyListState(
                symbol: "wifi.exclamationmark",
                title: shared?.title ?? "Can't reach \(failed) projects",
                detail: unknown,
                note: (retries ? "Retrying with the next automatic poll. " : "No automatic retry while no job is known to run. ")
                    + lastSuccess,
                actions: [.refresh("Retry now")],
                projects: notUpdating.map { ProjectLine($0, nowUnix: now, titledState: .unreachable, sharedCause: shared) }
            )
        case .unreadable:
            return EmptyListState(
                symbol: "exclamationmark.triangle",
                title: "Job records unreadable",
                detail: "Install matching releases of hpc-compose and hpc-compose-bar.",
                note: "\(unknown) \(lastSuccess)",
                actions: [.refresh("Retry now")],
                projects: lines
            )
        case .misconfigured:
            let (failed, shared) = failures(.misconfigured)
            return EmptyListState(
                symbol: "exclamationmark.triangle",
                title: shared?.title ?? "\(failed) entries in projects.toml need fixing",
                detail: "Fix the entry in projects.toml, then refresh.",
                note: unknown,
                actions: [.openConfig],
                projects: notUpdating.map { ProjectLine($0, nowUnix: now, titledState: .misconfigured, sharedCause: shared) }
            )
        case .partial:
            return EmptyListState(
                symbol: "exclamationmark.circle",
                title: "No jobs in the projects that updated",
                detail: "\(notUpdatingCount), so jobs there are unknown.",
                note: checked,
                actions: [.refresh("Retry now")],
                projects: lines
            )
        }
    }
    return EmptyListState(symbol: "tray", title: "No jobs", detail: checked, projects: lines)
}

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
        pollIntervalSeconds: UInt64? = 30,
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
    let base = configured ?? 30
    let floor: UInt64 = lowPowerMode ? 120 : 30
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
