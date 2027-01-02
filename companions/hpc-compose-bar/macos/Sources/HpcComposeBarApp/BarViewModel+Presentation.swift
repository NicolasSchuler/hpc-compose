import AppKit
import HpcComposeBarCore
import SwiftUI

extension BarViewModel {
    // MARK: Rows, cards, and the keyboard

    func animated(_ change: () -> Void) {
        withAnimation(motionAllowed ? .spring(response: 0.3, dampingFraction: 0.86) : nil, change)
    }

    func setOpen(_ job: JobCardSnapshot, _ open: Bool) {
        animated { selection.setOpen(job.id, open) }
    }

    func toggleDetails(of job: JobCardSnapshot) {
        animated { selection.toggleDetails(of: job.id) }
    }

    func toggleEvidence(of job: JobCardSnapshot) {
        animated { selection.toggleEvidence(of: job.id) }
    }

    func previewSelection(_ job: JobCardSnapshot) {
        guard mode == .preview else { return }
        selection.selectedJobId = job.id
    }

    func handle(_ key: PopoverKey) -> Bool {
        let entries = listEntries(for: selection.filter)
        let jobs = navigableJobs(entries, expandedArrayIds: selection.expandedArrayIds)
        let selected = jobs.first { $0.id == selection.selectedJobId }
        switch key {
        case .move(let step):
            guard let next = movedSelection(in: jobs.map(\.id), from: selected?.id, by: step) else { return false }
            if selection.selectedJobId != next {
                selection.selectedJobId = next
                if let nextJob = jobs.first(where: { $0.id == next }) {
                    announceKeyboardSelection(nextJob)
                }
            }
        case .jump(let number):
            guard number >= 1, number <= jobs.count else { return false }
            let nextJob = jobs[number - 1]
            if selection.selectedJobId != nextJob.id {
                selection.selectedJobId = nextJob.id
                announceKeyboardSelection(nextJob)
            }
        case .toggleDetails:
            guard let selected else { return false }
            if usesCompactRows(entries) {
                let open = !selection.openRowIds.contains(selected.id)
                animated {
                    selection.setOpen(selected.id, open)
                    if open { selection.expandedJobIds.insert(selected.id) }
                }
            } else {
                toggleDetails(of: selected)
            }
        case .primaryAction:
            guard let selected, actions(for: selected).handoffsAllowed else { return false }
            open(actions(for: selected).primaryAction, job: selected)
        case .logs:
            guard let selected, actions(for: selected).logsUnavailable == nil else { return false }
            open(.logs, job: selected)
        case .copyJobId:
            guard let selected else { return false }
            copyText(selected.jobId)
        case .leave:
            var selectedId = selection.selectedJobId
            let outcome = resolvePopoverLeave(
                searchText: selection.searchText,
                selectedJobId: &selectedId,
                visibleJobIds: jobs.map(\.id),
                filter: selection.filter
            )
            selection.selectedJobId = selectedId
            switch outcome {
            case .clearSearch:
                selection.searchText = ""
            case .clearSelection:
                break
            case .clearFilter:
                animated { selection.filter = .all }
            case .closePopover:
                return false
            }
        }
        return true
    }

    private func announceKeyboardSelection(_ job: JobCardSnapshot) {
        guard mode == .interactive, let app = NSApp else { return }
        let element: Any = app.keyWindow ?? app
        let announcement = "\(job.displayName), \(job.compactStatus), job \(job.jobId)"
        NSAccessibility.post(
            element: element,
            notification: .announcementRequested,
            userInfo: [
                .announcement: announcement,
                .priority: NSAccessibilityPriorityLevel.high.rawValue,
            ]
        )
    }

    func clearSelection() { selection.clearSelection() }

    // MARK: Empty states, queries, and freshness

    /// Current Unix timestamp for time-dependent card state: deterministic
    /// (`snapshot?.generatedAtUnix`) in `.preview` mode, wall clock otherwise.
    var currentNowUnix: UInt64 {
        _ = clock.clockTick
        if mode == .preview, let generated = snapshot?.generatedAtUnix {
            return generated
        }
        return unixTimestamp()
    }

    /// Whether `job` currently has an active snooze (never true for terminal jobs).
    func isSnoozed(_ job: JobCardSnapshot) -> Bool {
        !job.terminal && job.isSnoozed(nowUnix: currentNowUnix)
    }

    /// Whether the pet hops now; asking uses the hop up.
    func takeHop() -> Bool {
        snapshots.takeHop(motionAllowed: motionAllowed)
    }

    var menuBarIconStyle: MenuBarIconStyle {
        MenuBarIconStyle(rawValue: defaults.string(forKey: BarDefaults.menuBarIcon) ?? "") ?? .chip
    }

    /// Freshness of what the popover shows.
    var effectiveFreshness: Freshness {
        _ = clock.clockTick
        return snapshot?.effectiveFreshness(
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? .offline
    }

    /// Freshness of the user's own jobs, for the menu bar icon (example data
    /// never changes it).
    var monitoredFreshness: Freshness {
        _ = clock.clockTick
        return monitoredSnapshot?.effectiveFreshness(
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: monitoredSnapshot)
        ) ?? .offline
    }

    /// Seconds since the user's own snapshot data was observed; `nil` before
    /// any poll succeeds.
    var monitoredAge: UInt64? {
        _ = clock.clockTick
        return monitoredSnapshot?.fleetDataAge(nowUnix: unixTimestamp())
    }

    /// The actions offered for `job`.
    func actions(for job: JobCardSnapshot) -> JobActions {
        jobActions(for: job, freshness: effectiveFreshness(for: job), exampleData: isShowingExample)
    }

    /// The age of `job`'s readings now, per collector.
    func readingsAge(for job: JobCardSnapshot) -> ReadingsAge {
        _ = clock.clockTick
        let now = max(unixTimestamp(), snapshot?.generatedAtUnix ?? 0)
        return job.readingsAge(nowUnix: now, staleAfterSeconds: snapshot?.telemetryStaleAfterSeconds)
    }

    func emptyState(for filter: JobFilter) -> EmptyListState {
        _ = clock.clockTick
        return resolveEmptyListState(
            snapshot: snapshot,
            snapshotReadError: snapshotReadError,
            filter: filter,
            searchText: selection.searchText,
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot),
            willRetryAutomatically: secondsUntilNextPoll() != nil
        )
    }

    func effectiveFreshness(for job: JobCardSnapshot) -> Freshness {
        _ = clock.clockTick
        return snapshot?.effectiveItemFreshness(
            job.freshness,
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? job.freshness
    }

    func effectiveFreshness(for session: ClusterSessionSnapshot) -> Freshness {
        _ = clock.clockTick
        return snapshot?.effectiveItemFreshness(
            session.freshness,
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? session.freshness
    }

    var everySessionEffectivelyLive: Bool {
        _ = clock.clockTick
        return snapshot?.everySessionLive(
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? true
    }

    func headerFreshnessLabel(_ freshness: Freshness, now: Date) -> String {
        guard let snapshot else {
            return snapshotReadError == nil ? "Waiting for the first poll" : "Status file unreadable"
        }
        return snapshot.freshnessLabel(
            freshness,
            nowUnix: unixTimestamp(now),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        )
    }

    var petState: PetState {
        _ = clock.clockTick
        guard let snapshot else { return .sleeping }
        return derivePetState(snapshot: snapshot, nowUnix: unixTimestamp())
    }

    var monitoredPetState: PetState {
        _ = clock.clockTick
        guard let monitoredSnapshot else { return .sleeping }
        return derivePetState(snapshot: monitoredSnapshot, nowUnix: unixTimestamp())
    }

    var tally: JobTally {
        JobTally(snapshot?.jobs ?? []) { effectiveFreshness(for: $0) == .live }
    }

    func jobs(for filter: JobFilter, searching: Bool = true) -> [JobCardSnapshot] {
        filteredAndRankedJobs(
            from: snapshot?.jobs ?? [],
            filter: filter,
            searchText: searching ? selection.searchText : ""
        )
    }

    func listEntries(for filter: JobFilter) -> [JobListEntry] {
        groupedJobList(jobs(for: filter), all: snapshot?.jobs ?? [])
    }

    var offersSearch: Bool {
        (snapshot?.jobs.count ?? 0) >= Self.searchThreshold || !selection.searchText.isEmpty
    }

    /// Cluster sessions stably prioritized with `.authRequired` first, then
    /// `.stale`/`.offline`, then `.live`.
    var sortedSessions: [ClusterSessionSnapshot] {
        _ = clock.clockTick
        return snapshot?.prioritizedSessions(
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? []
    }

    /// Cluster sessions the accounts list shows: the first
    /// `Self.listedSessions` that are not live, or every one once expanded.
    var listedSessions: [ClusterSessionSnapshot] {
        selection.accountsExpanded
            ? sortedSessions
            : Array(sortedSessions.filter { effectiveFreshness(for: $0) != .live }.prefix(Self.listedSessions))
    }

    /// Every cluster session is live, so the accounts list folds into one line.
    var everyAccountHealthy: Bool {
        sortedSessions.allSatisfy { effectiveFreshness(for: $0) == .live }
    }

    /// Clusters that need a sign-in; the accounts list has a button for each.
    var signInSessions: [ClusterSessionSnapshot] {
        sortedSessions.filter { $0.freshness == .authRequired }
    }

    func fleetGlance(of snap: BarSnapshot?) -> FleetGlance {
        _ = clock.clockTick
        return FleetGlance(snapshot: snap, nowUnix: unixTimestamp(), pollIntervalOverride: effectivePollInterval(for: snap))
    }
}
