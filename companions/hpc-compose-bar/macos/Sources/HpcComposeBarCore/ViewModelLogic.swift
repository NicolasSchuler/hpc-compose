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
