import AppKit
import HpcComposeBarCore
import ServiceManagement
import SwiftUI

enum MenuBarIconStyle: String, CaseIterable, Identifiable {
    case chip
    case pet

    var id: String { rawValue }

    var title: String {
        switch self {
        case .chip: return "GPU waveform"
        case .pet: return "Batch the lynx"
        }
    }
}

enum BarDefaults {
    /// In-popover companion pet (on by default).
    static let petEnabled = "hpcComposeBar.petEnabled"
    /// Fleet summary strip under the header (on by default, independent of
    /// the pet).
    static let fleetSummary = "hpcComposeBar.fleetSummary"
    /// Project folder last seen for each cluster session
    /// (`ClusterSessionSnapshot.id`), so a sign-in started while no job is
    /// listed still runs where the project's settings profile resolves.
    static let knownProjectRoots = "hpcComposeBar.knownProjectRoots"
    /// Menu bar icon style, a `MenuBarIconStyle` raw value.
    static let menuBarIcon = "hpcComposeBar.menuBarIcon"
    /// Only urgent alerts play a sound (on by default).
    static let soundForUrgentOnly = "hpcComposeBar.soundForUrgentOnly"
    static let acknowledgedTransitions = "hpcComposeBar.acknowledgedTransitions"
    static let announcedTransitions = "hpcComposeBar.announcedTransitions"
    /// Keys remembered per list: the transitions whose toast was
    /// acknowledged, and the released alerts (or, for a snapshot without
    /// them, the transitions) whose banner was announced. snapshot.json
    /// keeps at most 8 job transitions, 8 session transitions, and 8
    /// released alerts for 10 minutes, so this comfortably covers every
    /// live one.
    static let rememberedKeys = 64
}

@MainActor
final class BarViewModel: ObservableObject {
    enum Mode {
        /// Menu bar app: watches snapshot.json, polls, and posts the alerts
        /// the ledger released as native banners.
        case interactive
        /// Offscreen rendering of one fixed snapshot without any other I/O.
        case preview
    }

    /// The snapshot of the user's own jobs (snapshot.json). Polling, banners,
    /// and the menu bar icon follow it even while example data is shown.
    @Published private(set) var monitoredSnapshot: BarSnapshot?
    /// Example data shown in place of `monitoredSnapshot` until the user
    /// leaves it. It is never written to the state folder, posts no alerts,
    /// and offers no actions.
    @Published private(set) var exampleSnapshot: BarSnapshot?
    @Published private(set) var isLoadingExample = false
    /// Why snapshot.json could not be read (it exists but does not decode).
    @Published private(set) var snapshotReadError: String?
    @Published var filter: JobFilter = .all
    @Published var searchText = ""
    @Published var expandedJobIds: Set<String> = []
    /// Jobs of a compact list shown as their full card (`JobCardSnapshot.id`).
    @Published var openRowIds: Set<String> = []
    /// Arrays whose finished tasks are shown (`ArrayGroup.id`).
    @Published var expandedArrayIds: Set<String> = []
    /// Failures whose further evidence is shown (`JobCardSnapshot.id`).
    @Published var evidenceJobIds: Set<String> = []
    /// The job the keyboard acts on (`JobCardSnapshot.id`).
    @Published private(set) var selectedJobId: String?
    /// Whether the accounts list shows every cluster session.
    @Published var accountsExpanded = false
    @Published var scrollTargetJobId: String?
    @Published private(set) var pendingToasts: [AlertToast] = []
    @Published var isPopoverShown = false {
        didSet { if isPopoverShown != oldValue { popoverVisibilityChanged() } }
    }
    var isHoveringStatusIcon = false {
        didSet { if isHoveringStatusIcon != oldValue { iconInputsChanged?() } }
    }
    private(set) var blinkFrame: PetBlinkFrame? {
        didSet { iconInputsChanged?() }
    }
    @Published private(set) var clockTick: UInt64 = 0
    @Published private(set) var isPolling = false
    @Published private(set) var rerunningJobIds: Set<String> = []
    @Published private(set) var lastError: String?
    @Published private(set) var motionAllowed = true
    @Published private(set) var notificationsDenied = false
    @Published private(set) var launchAtLogin = LaunchAtLogin.unavailable
    /// What the Settings window shows about the tools behind the app.
    @Published private(set) var toolInfo = ToolInfo()
    /// Why a settings file could not be opened.
    @Published private(set) var settingsError: String?
    /// The line of GPU and power totals; on by default.
    @Published var showFleetSummary: Bool {
        didSet {
            if mode == .interactive, showFleetSummary != oldValue {
                defaults.set(showFleetSummary, forKey: BarDefaults.fleetSummary)
            }
        }
    }
    /// Services that became ready a moment ago (`GoodNews.serviceKey`).
    @Published private(set) var freshlyReady: Set<String> = []
    /// A job completed and the pet has not hopped for it yet.
    @Published private(set) var hopDue = false
    /// Preview mode only: draw the companion as if hovered.
    @Published var previewPetHover = false

    /// What the popover shows: the example data while it is open, else the
    /// user's own jobs.
    var snapshot: BarSnapshot? { exampleSnapshot ?? monitoredSnapshot }

    /// The popover shows example data: opened here, or written to
    /// snapshot.json by `hpc-compose-bar poll --demo`.
    var isShowingExample: Bool { exampleSnapshot != nil || monitoredSnapshot?.demo == true }

    /// snapshot.json itself holds example data (`poll --demo`); the next
    /// ordinary poll brings the user's own snapshot back.
    var monitoredIsExample: Bool { monitoredSnapshot?.demo == true }

    /// No toast covers the example data; the user's own toasts wait for it
    /// to close.
    var toast: AlertToast? { isShowingExample ? nil : pendingToasts.first }

    /// How many cluster sessions the accounts list shows before it is
    /// expanded.
    static let listedSessions = 3
    /// The job list offers a search field from this many jobs on.
    static let searchThreshold = 10
    /// Ignore banners older than 15 min so a stale cached snapshot loaded on
    /// launch never replays yesterday's alerts.
    static let maxBannerAgeSeconds: UInt64 = 15 * 60
    /// Cluster sessions stably prioritized with `.authRequired` first, then
    /// `.stale`/`.offline`, then `.live`.
    var sortedSessions: [ClusterSessionSnapshot] {
        _ = clockTick
        return snapshot?.prioritizedSessions(
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? []
    }

    /// Cluster sessions the accounts list shows: the first
    /// `Self.listedSessions` that are not live, or every one once expanded.
    /// The list's header counts the others.
    var listedSessions: [ClusterSessionSnapshot] {
        accountsExpanded
            ? sortedSessions
            : Array(sortedSessions.filter { effectiveFreshness(for: $0) != .live }.prefix(Self.listedSessions))
    }

    /// Every cluster session is live, so the accounts list has nothing to
    /// ask for and folds into one line.
    var everyAccountHealthy: Bool {
        sortedSessions.allSatisfy { effectiveFreshness(for: $0) == .live }
    }

    /// Clusters that need a sign-in; the accounts list has a button for each.
    var signInSessions: [ClusterSessionSnapshot] {
        sortedSessions.filter { $0.freshness == .authRequired }
    }

    /// Called whenever the menu bar icon or tooltip may need redrawing.
    var iconInputsChanged: (() -> Void)?
    /// Asks the app delegate to show the popover (banner clicks).
    var onRequestPopover: (() -> Void)?
    /// Asks the app delegate to show the Settings window.
    var onRequestSettings: (() -> Void)?

    let mode: Mode
    let defaults: UserDefaults
    let stateDir: URL
    private var acknowledged: [String]
    private var announced: [String]
    /// See `BarDefaults.knownProjectRoots`.
    private var knownProjectRoots: [String: String]
    private let notifier: BannerNotifier?
    private var watcher: SnapshotDirectoryWatcher?
    private var localProjectWatchers: [String: SnapshotDirectoryWatcher] = [:]
    private var localWatchDebounce: Task<Void, Never>?
    private var freshlyReadyTasks: [String: Task<Void, Never>] = [:]
    private var observers: [NSObjectProtocol] = []
    private var pollLoop: Task<Void, Never>?
    private var pollCoalescer = PollCoalescer()
    private var staleExpiry: Task<Void, Never>?
    private var toastDismissal: Task<Void, Never>?
    private var lastPollAttempt: Date?
    private var lastAttention: VisualAttention?
    private var lastBlinkAt = Date.distantPast

    init() {
        mode = .interactive
        defaults = .standard
        stateDir = Self.defaultStateDir()
        acknowledged = UserDefaults.standard.stringArray(forKey: BarDefaults.acknowledgedTransitions) ?? []
        announced = UserDefaults.standard.stringArray(forKey: BarDefaults.announcedTransitions) ?? []
        knownProjectRoots = UserDefaults.standard.dictionary(forKey: BarDefaults.knownProjectRoots)
            as? [String: String] ?? [:]
        showFleetSummary = UserDefaults.standard.object(forKey: BarDefaults.fleetSummary) as? Bool ?? true
        notifier = BannerNotifier()
        refreshMotionAllowed()
    }

    /// Offscreen rendering of `previewSnapshot`; `readError` renders the
    /// state of a snapshot.json that exists but cannot be read, and a `nil`
    /// snapshot the state before the first poll.
    init(previewSnapshot: BarSnapshot?, readError: String? = nil) {
        mode = .preview
        // A separate suite keeps renders independent of the user's settings;
        // nothing is written to it unless a toggle is flipped.
        defaults = UserDefaults(suiteName: "io.github.nicolasschuler.hpc-compose-bar.preview") ?? .standard
        stateDir = URL(fileURLWithPath: NSTemporaryDirectory())
        acknowledged = []
        announced = []
        knownProjectRoots = [:]
        showFleetSummary = true
        notifier = nil
        motionAllowed = false
        if let readError {
            snapshotReadError = readError
        }
        if let previewSnapshot { apply(previewSnapshot) }
    }

    /// Picks up settings changed elsewhere (the Settings window).
    func syncSettingsFromDefaults() {
        guard mode == .interactive else { return }
        let summary = defaults.object(forKey: BarDefaults.fleetSummary) as? Bool ?? true
        if summary != showFleetSummary { showFleetSummary = summary }
        if !petEnabled { hopDue = false }
    }

    /// Preview mode only: show `snapshot` as example data, as the Show
    /// example data action does.
    func previewAsExample(_ snapshot: BarSnapshot) {
        guard mode == .preview else { return }
        exampleSnapshot = snapshot
    }

    /// Mirrors `default_state_dir` in `src/config.rs`.
    static func defaultStateDir() -> URL {
        let env = ProcessInfo.processInfo.environment
        if let dir = env["HPC_COMPOSE_BAR_STATE_DIR"], !dir.trimmingCharacters(in: .whitespaces).isEmpty {
            return URL(fileURLWithPath: dir)
        }
        if let xdg = env["XDG_STATE_HOME"], !xdg.trimmingCharacters(in: .whitespaces).isEmpty {
            return URL(fileURLWithPath: xdg).appendingPathComponent("hpc-compose-bar")
        }
        return FileManager.default.homeDirectoryForCurrentUser
            .appendingPathComponent(".local/state/hpc-compose-bar")
    }

    func start() {
        guard mode == .interactive else { return }
        try? FileManager.default.createDirectory(
            at: stateDir,
            withIntermediateDirectories: true,
            attributes: [.posixPermissions: 0o700]
        )
        notifier?.onInspect = { [weak self] key in
            self?.onRequestPopover?()
            if !key.isEmpty {
                self?.inspect(cardKey: key)
            }
        }
        notifier?.onDismissAlert = { [weak self] key, dismissal in
            guard let self,
                  !self.monitoredIsExample,
                  let job = self.monitoredSnapshot?.jobs.first(where: { $0.id == key }),
                  job.dismissal(nowUnix: unixTimestamp()) == dismissal
            else { return }
            await self.dismissAlert(of: job, dismissal)
        }
        notifier?.onDelivered = { [weak self] id in
            guard let self else { return }
            self.remember(id, in: &self.announced, defaultsKey: BarDefaults.announcedTransitions)
        }
        notifier?.onAuthorizationDeniedChanged = { [weak self] denied in
            self?.notificationsDenied = denied
        }
        notifier?.activate()
        refreshLaunchAtLogin()
        reloadSnapshot()
        watcher = SnapshotDirectoryWatcher(directory: stateDir) { [weak self] in
            MainActor.assumeIsolated { self?.reloadSnapshot() }
        }
        let motionChanged: @Sendable (Notification) -> Void = { [weak self] _ in
            MainActor.assumeIsolated { self?.refreshMotionAllowed() }
        }
        observers.append(NSWorkspace.shared.notificationCenter.addObserver(
            forName: NSWorkspace.accessibilityDisplayOptionsDidChangeNotification,
            object: nil,
            queue: .main,
            using: motionChanged
        ))
        observers.append(NotificationCenter.default.addObserver(
            forName: .NSProcessInfoPowerStateDidChange,
            object: nil,
            queue: .main,
            using: motionChanged
        ))
    }

    func openNotificationSettings() {
        BannerNotifier.openNotificationSettings()
    }

    // MARK: Snapshot

    func reloadSnapshot() {
        let file = stateDir.appendingPathComponent("snapshot.json")
        guard let data = try? Data(contentsOf: file) else { return }
        do {
            let decoded = try JSONDecoder().decode(BarSnapshot.self, from: data)
            lastError = nil
            snapshotReadError = nil
            apply(decoded)
        } catch {
            snapshotReadError = error.localizedDescription
            // Without an earlier snapshot the empty list already says so.
            if monitoredSnapshot != nil {
                lastError = "snapshot.json could not be read: \(error.localizedDescription)"
            }
        }
    }

    private func apply(_ snap: BarSnapshot) {
        guard snap != monitoredSnapshot else { return }
        let previousAttention = lastAttention
        let news = GoodNews(from: monitoredSnapshot, to: snap)
        monitoredSnapshot = snap
        lastAttention = snap.worstAttention
        rememberProjectRoots(in: snap)
        updateLocalProjectWatchers(for: snap)
        scheduleStaleExpiry(for: snap)
        refreshToasts()
        announceNewTransitions(in: snap)
        updatePollLoop()
        if let previousAttention, previousAttention != snap.worstAttention, menuBarIconStyle == .pet {
            triggerOneShotBlink()
        }
        if snap.worstAttention == .actionRequired || snap.demo || !motionAllowed || !petEnabled {
            hopDue = false
        }
        if !motionAllowed {
            clearFreshlyReady()
        }
        show(news, isDemo: snap.demo)
        iconInputsChanged?()
    }

    /// Whether Batch the lynx is enabled in the popover (`BarDefaults.petEnabled`).
    var petEnabled: Bool {
        defaults.object(forKey: BarDefaults.petEnabled) as? Bool ?? true
    }

    private func clearFreshlyReady() {
        for task in freshlyReadyTasks.values { task.cancel() }
        freshlyReadyTasks.removeAll()
        if !freshlyReady.isEmpty { freshlyReady = [] }
    }

    /// Ready services glow for two seconds while the popover is open; the hop
    /// waits until it is opened. Neither happens while motion is off or on
    /// example data.
    private func show(_ news: GoodNews, isDemo: Bool) {
        guard motionAllowed, !isDemo else { return }
        if petEnabled, news.jobCompleted {
            hopDue = true
        }
        guard isPopoverShown, !news.readyServices.isEmpty else { return }
        freshlyReady.formUnion(news.readyServices)
        for key in news.readyServices {
            freshlyReadyTasks[key]?.cancel()
            freshlyReadyTasks[key] = Task { @MainActor [weak self] in
                try? await Task.sleep(for: .seconds(2))
                guard !Task.isCancelled, let self else { return }
                self.freshlyReadyTasks.removeValue(forKey: key)
                guard self.freshlyReady.contains(key) else { return }
                if self.motionAllowed {
                    withAnimation(.easeOut(duration: 0.6)) {
                        _ = self.freshlyReady.remove(key)
                    }
                } else {
                    self.freshlyReady.remove(key)
                }
            }
        }
    }

    /// Current Unix timestamp for time-dependent card state: deterministic
    /// (`snapshot?.generatedAtUnix`) in `.preview` mode, wall clock otherwise.
    var currentNowUnix: UInt64 {
        _ = clockTick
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
        guard hopDue else { return false }
        hopDue = false
        return motionAllowed && !isShowingExample
    }

    var menuBarIconStyle: MenuBarIconStyle {
        MenuBarIconStyle(rawValue: defaults.string(forKey: BarDefaults.menuBarIcon) ?? "") ?? .chip
    }

    /// Freshness of what the popover shows.
    var effectiveFreshness: Freshness {
        _ = clockTick
        return snapshot?.effectiveFreshness(
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? .offline
    }

    /// Freshness of the user's own jobs, for the menu bar icon (example data
    /// never changes it).
    var monitoredFreshness: Freshness {
        _ = clockTick
        return monitoredSnapshot?.effectiveFreshness(
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: monitoredSnapshot)
        ) ?? .offline
    }

    /// Seconds since the user's own snapshot data was observed; `nil` before
    /// any poll succeeds.
    var monitoredAge: UInt64? {
        _ = clockTick
        return monitoredSnapshot?.fleetDataAge(nowUnix: unixTimestamp())
    }

    /// The actions offered for `job`: the poller's `actions`, minus what
    /// example data, an ambiguous project, or data that is no longer live
    /// rules out.
    func actions(for job: JobCardSnapshot) -> JobActions {
        jobActions(for: job, freshness: effectiveFreshness(for: job), exampleData: isShowingExample)
    }

    /// The age of `job`'s readings now, per collector.
    func readingsAge(for job: JobCardSnapshot) -> ReadingsAge {
        _ = clockTick
        let now = max(unixTimestamp(), snapshot?.generatedAtUnix ?? 0)
        return job.readingsAge(nowUnix: now, staleAfterSeconds: snapshot?.telemetryStaleAfterSeconds)
    }

    // MARK: Rows, cards, and the keyboard

    private func animated(_ change: () -> Void) {
        withAnimation(motionAllowed ? .spring(response: 0.3, dampingFraction: 0.86) : nil, change)
    }

    /// Shows a job of a compact list as its card, or as one line again.
    func setOpen(_ job: JobCardSnapshot, _ open: Bool) {
        animated {
            if open {
                openRowIds.insert(job.id)
            } else {
                openRowIds.remove(job.id)
                expandedJobIds.remove(job.id)
            }
        }
    }

    func toggleDetails(of job: JobCardSnapshot) {
        animated { expandedJobIds.formSymmetricDifference([job.id]) }
    }

    func toggleEvidence(of job: JobCardSnapshot) {
        animated { evidenceJobIds.formSymmetricDifference([job.id]) }
    }

    /// Preview mode only: draw `job` as selected with the keyboard.
    func previewSelection(_ job: JobCardSnapshot) {
        guard mode == .preview else { return }
        selectedJobId = job.id
    }

    /// Runs `key` on the open popover; `false` when it has nothing to do, so
    /// that the key keeps its ordinary meaning (Esc closes the popover).
    /// Space and Return act only on a job chosen with the arrow keys, which
    /// leaves them to a button focused with Tab.
    func handle(_ key: PopoverKey) -> Bool {
        let entries = listEntries(for: filter)
        let jobs = navigableJobs(entries, expandedArrayIds: expandedArrayIds)
        let selected = jobs.first { $0.id == selectedJobId }
        switch key {
        case .move(let step):
            guard let next = movedSelection(in: jobs.map(\.id), from: selected?.id, by: step) else { return false }
            if selectedJobId != next {
                selectedJobId = next
                if let nextJob = jobs.first(where: { $0.id == next }) {
                    announceKeyboardSelection(nextJob)
                }
            }
        case .jump(let number):
            guard number >= 1, number <= jobs.count else { return false }
            let nextJob = jobs[number - 1]
            if selectedJobId != nextJob.id {
                selectedJobId = nextJob.id
                announceKeyboardSelection(nextJob)
            }
        case .toggleDetails:
            guard let selected else { return false }
            if usesCompactRows(entries) {
                // One line, or the card with its details: no step between.
                let open = !openRowIds.contains(selected.id)
                animated {
                    if open {
                        openRowIds.insert(selected.id)
                        expandedJobIds.insert(selected.id)
                    } else {
                        openRowIds.remove(selected.id)
                        expandedJobIds.remove(selected.id)
                    }
                }
            } else {
                toggleDetails(of: selected)
            }
        case .primaryAction:
            guard let selected, actions(for: selected).handoffsAllowed else { return false }
            open(actions(for: selected).primary, job: selected)
        case .logs:
            guard let selected, actions(for: selected).logsUnavailable == nil else { return false }
            open("logs", job: selected)
        case .copyJobId:
            guard let selected else { return false }
            copyText(selected.jobId)
        case .leave:
            switch resolvePopoverLeave(
                searchText: searchText,
                selectedJobId: &selectedJobId,
                visibleJobIds: jobs.map(\.id),
                filter: filter
            ) {
            case .clearSearch:
                searchText = ""
            case .clearSelection:
                break
            case .clearFilter:
                animated { filter = .all }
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

    /// The pointer or Tab took over from the arrow keys.
    func clearSelection() { selectedJobId = nil }

    private func resetListPresentationState() {
        filter = .all
        searchText = ""
        selectedJobId = nil
        expandedJobIds = []
        openRowIds = []
        expandedArrayIds = []
        evidenceJobIds = []
    }

    // MARK: Example data

    /// Shows example data from `hpc-compose-bar poll --demo`, run against a
    /// throwaway state folder so the user's snapshot.json, alert history,
    /// and polling stay untouched.
    func showExampleData() {
        guard mode == .interactive, !isLoadingExample else { return }
        isLoadingExample = true
        Task {
            defer { isLoadingExample = false }
            let folder = FileManager.default.temporaryDirectory
                .appendingPathComponent("hpc-compose-bar-example-\(ProcessInfo.processInfo.processIdentifier)")
            defer { try? FileManager.default.removeItem(at: folder) }
            let result = await BarCli.run(
                ["--state-dir", folder.path, "poll", "--demo", "--json"],
                timeoutSeconds: 15
            )
            if let diagnostic = result.diagnostic {
                lastError = "Example data unavailable: \(diagnostic)"
                return
            }
            do {
                let example = try JSONDecoder().decode(BarSnapshot.self, from: Data(result.stdout.utf8))
                withAnimation(motionAllowed ? .easeInOut(duration: 0.2) : nil) {
                    exampleSnapshot = example
                    resetListPresentationState()
                }
            } catch {
                lastError = "Example data unavailable: \(error.localizedDescription)"
            }
        }
    }

    /// Back to the user's own jobs. Example data in snapshot.json (`poll
    /// --demo`) is replaced by an ordinary poll.
    func exitExampleData() {
        if exampleSnapshot == nil, monitoredIsExample {
            withAnimation(motionAllowed ? .easeInOut(duration: 0.2) : nil) {
                resetListPresentationState()
            }
            refreshNow()
            return
        }
        guard exampleSnapshot != nil else { return }
        withAnimation(motionAllowed ? .easeInOut(duration: 0.2) : nil) {
            exampleSnapshot = nil
            resetListPresentationState()
        }
        refreshToasts()
    }

    // MARK: Empty states

    /// What the list says when `filter` (and the search) leave nothing:
    /// first launch, an unreadable status file, a cluster that cannot be
    /// reached or needs a sign-in, polling paused, or simply nothing to show.
    func emptyState(for filter: JobFilter) -> EmptyListState {
        _ = clockTick
        return resolveEmptyListState(
            snapshot: snapshot,
            snapshotReadError: snapshotReadError,
            filter: filter,
            searchText: searchText,
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot),
            willRetryAutomatically: secondsUntilNextPoll() != nil
        )
    }

    func effectiveFreshness(for job: JobCardSnapshot) -> Freshness {
        _ = clockTick
        return snapshot?.effectiveItemFreshness(
            job.freshness,
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? job.freshness
    }

    func effectiveFreshness(for session: ClusterSessionSnapshot) -> Freshness {
        _ = clockTick
        return snapshot?.effectiveItemFreshness(
            session.freshness,
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? session.freshness
    }

    var everySessionEffectivelyLive: Bool {
        _ = clockTick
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
        _ = clockTick
        guard let snapshot else { return .sleeping }
        return derivePetState(snapshot: snapshot, nowUnix: unixTimestamp())
    }

    var monitoredPetState: PetState {
        _ = clockTick
        guard let monitoredSnapshot else { return .sleeping }
        return derivePetState(snapshot: monitoredSnapshot, nowUnix: unixTimestamp())
    }

    /// How many jobs are in each state, and how many of them are only last
    /// known.
    var tally: JobTally {
        JobTally(snapshot?.jobs ?? []) { effectiveFreshness(for: $0) == .live }
    }

    /// Alerts first (failures, then degradations), then active, then finished
    /// jobs; snapshot order within each group. Each job appears once (the
    /// snapshot is reconciled on decoding), and `searching` applies the
    /// search field.
    func jobs(for filter: JobFilter, searching: Bool = true) -> [JobCardSnapshot] {
        filteredAndRankedJobs(
            from: snapshot?.jobs ?? [],
            filter: filter,
            searchText: searching ? searchText : ""
        )
    }

    /// The list for `filter`: jobs, with the tasks of each Slurm array
    /// gathered into one entry.
    func listEntries(for filter: JobFilter) -> [JobListEntry] {
        groupedJobList(jobs(for: filter), all: snapshot?.jobs ?? [])
    }

    /// Whether the list offers its search field.
    var offersSearch: Bool {
        (snapshot?.jobs.count ?? 0) >= Self.searchThreshold || !searchText.isEmpty
    }

    /// Zero repeating timers at rest: at most one cancellable wakeup at
    /// `generatedAtUnix + max(10, 2 * effectivePollInterval) + 1` so a dead
    /// poller flips the menu bar icon and cards hollow promptly. Once the
    /// data about active jobs is delayed, one wakeup each time the menu bar's
    /// age text changes (from `fleetDataAge`, every minute in the first hour,
    /// then hourly), with no minute wakeups for `.offline` or `.authRequired`.
    private func scheduleStaleExpiry(for snap: BarSnapshot) {
        staleExpiry?.cancel()
        staleExpiry = nil
        guard mode == .interactive else { return }
        let now = unixTimestamp()
        guard let delay = snap.nextFreshnessTickDelay(
            nowUnix: now,
            pollIntervalOverride: effectivePollInterval(for: snap)
        ) else {
            return
        }
        let clampedDelay = min(max(1, delay), UInt64(365 * 86_400))
        staleExpiry = Task { @MainActor [weak self] in
            try? await Task.sleep(for: .seconds(Int64(clampedDelay)))
            guard !Task.isCancelled, let self else { return }
            self.clockTick &+= 1
            self.iconInputsChanged?()
            if let current = self.monitoredSnapshot, current == snap {
                self.scheduleStaleExpiry(for: current)
            }
        }
    }

    // MARK: Toasts and banners

    /// Toasts from the user's own snapshot (never from example data):
    /// transitions not yet acknowledged, the tasks of one array folded into
    /// one toast, urgent ones first, then the job most in need of attention,
    /// then the newest.
    private func refreshToasts() {
        let pending = buildPendingToasts(
            snapshot: monitoredIsExample ? nil : monitoredSnapshot,
            acknowledged: acknowledged
        )
        if pending != pendingToasts {
            withAnimation(motionAllowed ? .spring(response: 0.30, dampingFraction: 0.82) : nil) {
                pendingToasts = pending
            }
        }
        scheduleToastAutoDismiss()
    }

    /// Non-urgent toasts dismiss themselves after 6 s, counted only while
    /// the popover is open.
    private func scheduleToastAutoDismiss() {
        toastDismissal?.cancel()
        toastDismissal = nil
        guard mode == .interactive, isPopoverShown, let toast, !toast.urgent else { return }
        let id = toast.id
        toastDismissal = Task { @MainActor [weak self] in
            try? await Task.sleep(for: .seconds(6))
            guard !Task.isCancelled, let self, self.toast?.id == id else { return }
            self.dismissToast()
        }
    }

    /// Dismisses the toast: acknowledges the transitions it shows (only
    /// those; a later failure of the same job is a new transition and gets
    /// its own toast). The job card and its evidence stay as they are.
    func dismissToast() {
        guard let toast else { return }
        for id in toast.memberIds {
            remember(id, in: &acknowledged, defaultsKey: BarDefaults.acknowledgedTransitions)
        }
        refreshToasts()
    }

    /// The toast's primary action: a job toast expands and scrolls to its
    /// card (an array toast to its failed task), a sign-in toast opens the
    /// cluster's SSH sign-in.
    func inspectToast() {
        guard let toast else { return }
        for id in toast.memberIds {
            remember(id, in: &acknowledged, defaultsKey: BarDefaults.acknowledgedTransitions)
        }
        switch toast {
        case .job(let transition):
            inspect(cardKey: transition.cardKey)
        case .array(let array):
            inspect(cardKey: array.inspectKey)
        case .session(let transition):
            if transition.kind == .signInRequired {
                signIn(profile: transition.profile, loginHost: transition.loginHost)
            }
        }
        refreshToasts()
    }

    /// Expands the job's card (and its array's finished tasks, if the card
    /// is one of them) and scrolls to it. Banner clicks are about the user's
    /// own jobs, so example data closes first.
    func inspect(cardKey: String) {
        if isShowingExample, monitoredSnapshot?.jobs.contains(where: { $0.id == cardKey }) == true {
            exitExampleData()
        }
        guard let job = snapshot?.jobs.first(where: { $0.id == cardKey }) else { return }
        if !filter.includes(job) { filter = .all }
        if !jobMatches(job, query: searchText) { searchText = "" }
        if let group = arrayGroupId(of: job) { expandedArrayIds.insert(group) }
        openRowIds.insert(job.id)
        expandedJobIds.insert(job.id)
        scrollTargetJobId = job.id
    }

    /// Posts the native banners `snap` calls for and remembers each once
    /// delivered (or immediately when the popover is already open). Banners
    /// older than `maxBannerAgeSeconds` are ignored so a stale cached snapshot
    /// on launch never replays old alerts.
    private func announceNewTransitions(in snap: BarSnapshot) {
        // Example data (`poll --demo`) never reaches an alert sink.
        guard mode == .interactive, !snap.demo else { return }
        let banners = snap.bannersToPost(
            announced: announced,
            acknowledged: acknowledged,
            nowUnix: unixTimestamp(),
            maxAgeSeconds: Self.maxBannerAgeSeconds
        )
        let everyAlertSounds = defaults.object(forKey: BarDefaults.soundForUrgentOnly) as? Bool == false
        for var banner in banners {
            if everyAlertSounds { banner.sound = true }
            if isPopoverShown && !isShowingExample {
                // No banner over an open popover showing the user's own jobs;
                // the alert still counts as announced, so closing the popover
                // does not post it later. While viewing example data, real
                // toasts are hidden so native banners keep posting.
                remember(banner.id, in: &announced, defaultsKey: BarDefaults.announcedTransitions)
            } else {
                notifier?.post(banner)
            }
        }
    }

    private func remember(_ key: String, in list: inout [String], defaultsKey: String) {
        guard rememberKey(key, in: &list, maxCount: BarDefaults.rememberedKeys) else { return }
        if mode == .interactive { defaults.set(list, forKey: defaultsKey) }
    }

    // MARK: Polling & local project directory watching (BAR-9)

    /// Watches `<project>/.hpc-compose/` (and `jobs/`, or `<project>` before
    /// the first submission) for local projects without a `remote` host so
    /// newly submitted local jobs refresh automatically while idle. Remote
    /// projects are never watched or polled here, preserving the 0-packet
    /// 2FA guard.
    private func updateLocalProjectWatchers(for snap: BarSnapshot) {
        guard mode == .interactive else { return }
        let desired = Set(localProjectWatchPaths(from: snap) { path in
            var isDir: ObjCBool = false
            return FileManager.default.fileExists(atPath: path, isDirectory: &isDir) && isDir.boolValue
        })
        for existing in Array(localProjectWatchers.keys) where !desired.contains(existing) {
            localProjectWatchers.removeValue(forKey: existing)
        }
        for path in desired where localProjectWatchers[path] == nil {
            localProjectWatchers[path] = SnapshotDirectoryWatcher(
                directory: URL(fileURLWithPath: path)
            ) { [weak self] in
                MainActor.assumeIsolated { self?.scheduleLocalWatchRefresh() }
            }
        }
    }

    private func scheduleLocalWatchRefresh() {
        guard mode == .interactive else { return }
        localWatchDebounce?.cancel()
        localWatchDebounce = Task { @MainActor [weak self] in
            try? await Task.sleep(for: .milliseconds(750))
            guard !Task.isCancelled, let self else { return }
            self.localWatchDebounce = nil
            // Non-manual poll: refreshes local projects immediately while
            // keeping remote projects behind the 0-packet 2FA + keepalive guard.
            await self.poll(manual: false)
        }
    }

    /// The fleet at a glance for `snap` as of now.
    func fleetGlance(of snap: BarSnapshot?) -> FleetGlance {
        _ = clockTick
        return FleetGlance(snapshot: snap, nowUnix: unixTimestamp(), pollIntervalOverride: effectivePollInterval(for: snap))
    }

    /// Effective poll interval (at least 30 s, stretched to 120 s in Low Power
    /// Mode), shared by background polling and staleness clamping so LPM or
    /// short `poll_interval_seconds` configs never flap to `Delayed`.
    private func effectivePollInterval(for snap: BarSnapshot?) -> UInt64 {
        effectivePollIntervalSeconds(
            configured: snap?.pollIntervalSeconds,
            lowPowerMode: ProcessInfo.processInfo.isLowPowerModeEnabled
        )
    }

    /// Delay until the next background poll, or `nil` when idle (all jobs
    /// terminal and no quiet-hours / flap-guard deferred alert waiting).
    private func secondsUntilNextPoll() -> TimeInterval? {
        secondsUntilNextBackgroundPoll(
            snapshot: monitoredSnapshot,
            nowSeconds: Date().timeIntervalSince1970,
            lastPollAttemptSeconds: lastPollAttempt?.timeIntervalSince1970,
            lowPowerMode: ProcessInfo.processInfo.isLowPowerModeEnabled
        )
    }

    /// Arms a single cancellable background wake while any job is active or a
    /// deferred quiet-hours/flap-guard alert is scheduled to release.
    private func updatePollLoop() {
        pollLoop?.cancel()
        pollLoop = nil
        guard mode == .interactive, !isPolling else { return }
        guard let delay = secondsUntilNextPoll() else { return }
        let clamped = min(max(1, delay), TimeInterval(365 * 86_400))
        pollLoop = Task { @MainActor [weak self] in
            try? await Task.sleep(for: .seconds(clamped))
            guard !Task.isCancelled, let self else { return }
            self.pollLoop = nil
            await self.poll(manual: false)
        }
    }

    /// Runs `hpc-compose-bar poll --no-desktop-notify`: this app posts the
    /// alerts the poll releases (`banner_alerts` in snapshot.json) as native
    /// banners itself, so the desktop sink would show each of them twice.
    /// `manual` bypasses the keepalive pause like the refresh button.
    ///
    /// Concurrent triggers while a poll is in flight are coalesced into one
    /// follow-up poll (preserving `manual = true` if any queued trigger was
    /// manual) so manual refreshes and FSEvents triggers are never silently
    /// dropped.
    func poll(manual: Bool) async {
        guard mode == .interactive else { return }
        guard pollCoalescer.request(manual: manual) else { return }
        isPolling = true
        pollLoop?.cancel()
        pollLoop = nil
        defer {
            pollCoalescer.cancelAll()
            isPolling = false
            updatePollLoop()
        }
        var currentManual = manual
        while true {
            lastPollAttempt = Date()
            var args = ["poll", "--no-desktop-notify"]
            if currentManual { args.append("--manual") }
            let result = await BarCli.run(args, timeoutSeconds: 45)
            guard !Task.isCancelled else { return }
            if result.succeeded {
                lastError = nil
            }
            reloadSnapshot()
            if let diagnostic = result.diagnostic {
                lastError = "Refresh failed: \(diagnostic)"
            }
            guard let nextManual = pollCoalescer.consumeNextOrFinish() else {
                return
            }
            currentManual = nextManual
        }
    }

    func refreshNow() {
        Task { await poll(manual: true) }
    }

    private func popoverVisibilityChanged() {
        if isPopoverShown {
            notifier?.refreshAuthorizationStatus()
            let now = unixTimestamp()
            let generated = monitoredSnapshot?.generatedAtUnix ?? 0
            if now.saturatingSub(generated) > 5 {
                Task { await poll(manual: false) }
            }
        }
        scheduleToastAutoDismiss()
    }

    // MARK: Actions

    /// Opens a validated `hpc-compose` command in the user's terminal. Example
    /// data opens nothing.
    func open(
        _ action: String,
        job: JobCardSnapshot? = nil,
        service: String? = nil,
        profile: String? = nil,
        remote: String? = nil
    ) {
        guard !isShowingExample else { return }
        let args = ["open", "--action", action]
            + handoffTarget(job: job, service: service, profile: profile, remote: remote)
        runAction(args)
    }

    /// Starts the action that changes the job at its stage; each one asks
    /// first.
    func change(_ job: JobCardSnapshot) {
        switch actions(for: job).change {
        case .rerun: rerun(job)
        case .requestStop, .withdraw: requestStop(job)
        case nil: break
        }
    }

    /// Preview the actual files and cluster, then pin the approved command
    /// while the CLI rechecks the submission before opening Terminal.
    func rerun(_ job: JobCardSnapshot) {
        guard mode == .interactive,
              !isShowingExample,
              !rerunningJobIds.contains(job.id),
              let file = job.rerunFile,
              actions(for: job).changeUnavailable == nil
        else { return }
        rerunningJobIds.insert(job.id)
        let args = ["open", "--action", "rerun", "--compose-file", file]
            + handoffTarget(job: job, service: nil, profile: nil, remote: nil)
        Task {
            defer { rerunningJobIds.remove(job.id) }
            let result = await BarCli.run(args + ["--dry-run"], timeoutSeconds: 10)
            guard !isShowingExample else { return }
            if let diagnostic = result.diagnostic {
                lastError = "Cannot rerun job \(job.jobId). \(diagnostic)"
                return
            }
            let command = result.stdout.trimmingCharacters(in: .newlines)
            guard !command.isEmpty else {
                lastError = "No rerun command was available for job \(job.jobId)."
                return
            }
            let alert = RerunConfirmation.makeAlert(job: job, command: command)
            NSApp.activate()
            guard alert.runModal() == ConfirmationDialog.changeResponse else { return }
            guard !isShowingExample else { return }
            runAction(args + ["--expect-command", command])
        }
    }

    /// After a confirmation naming the job, its cluster, and its folder,
    /// opens Terminal on `hpc-compose cancel --graceful` for a running job,
    /// or on `hpc-compose cancel` for a queued one. Never passes `--yes`, so
    /// Terminal asks again for a remote job; a local one is sent at once.
    func requestStop(_ job: JobCardSnapshot) {
        let actions = actions(for: job)
        guard mode == .interactive, let change = actions.change, change != .rerun,
              actions.changeUnavailable == nil
        else { return }
        let alert = StopConfirmation.makeAlert(job: job, withdraw: change == .withdraw)
        NSApp.activate()
        guard alert.runModal() == ConfirmationDialog.changeResponse else { return }
        open(change.action, job: job)
    }

    /// The dismissal to offer for `job` now; `nil` when there is none.
    func dismissal(for job: JobCardSnapshot) -> AlertDismissal? {
        return isShowingExample ? nil : job.dismissal(nowUnix: currentNowUnix)
    }

    /// Marks `job` as seen or mutes it. The CLI rewrites snapshot.json, which
    /// updates the card, the counts, and the menu bar icon.
    func dismissAlert(of job: JobCardSnapshot) {
        guard let dismissal = dismissal(for: job) else { return }
        Task { await dismissAlert(of: job, dismissal) }
    }

    /// Runs `ack` or `snooze` first; only on success acknowledges matching
    /// transitions (for `.snooze`, non-urgent transitions only so failures and
    /// urgent alerts remain visible), removes matching Notification Center
    /// banners, and reloads `snapshot.json`.
    private func dismissAlert(of job: JobCardSnapshot, _ dismissal: AlertDismissal) async {
        guard mode == .interactive else { return }
        let args = dismissal.arguments(for: job)
        let result = await BarCli.run(args, timeoutSeconds: 10)
        if let diagnostic = result.diagnostic {
            lastError = "\(args.first ?? "Action") failed: \(diagnostic)"
            return
        }
        lastError = nil
        for transition in monitoredSnapshot?.transitions ?? [] where shouldAcknowledgeTransition(
            transition,
            forCardKey: job.id,
            dismissal: dismissal
        ) {
            remember(transition.id, in: &acknowledged, defaultsKey: BarDefaults.acknowledgedTransitions)
        }
        refreshToasts()
        notifier?.removeDeliveredNotifications(forCardKey: job.id, matching: dismissal)
        reloadSnapshot()
    }

    /// Opens an interactive SSH sign-in for a cluster session, preserving
    /// `--remote <loginHost>` and omitting `--profile` for profile-less
    /// projects. It runs in the session's project folder (`project_root`),
    /// so a settings profile defined there resolves.
    func signIn(session: ClusterSessionSnapshot) {
        signIn(displayProfile: session.profile, loginHost: session.loginHost, session: session)
    }

    func signIn(profile: String, loginHost: String) {
        signIn(displayProfile: profile, loginHost: loginHost, session: nil)
    }

    private func signIn(displayProfile: String, loginHost: String, session: ClusterSessionSnapshot?) {
        guard !isShowingExample else { return }
        let target = monitoredSnapshot?.signInTarget(
            profile: displayProfile,
            loginHost: loginHost,
            session: session
        ) ?? SignInTarget(
            profile: session?.effectiveSettingsProfile
                ?? (displayProfile != loginHost && !displayProfile.isEmpty ? displayProfile : nil),
            projectRoot: session?.projectRoot.flatMap { $0.isEmpty ? nil : $0 }
        )
        let resolvedRemote: String? = loginHost.isEmpty ? nil : loginHost
        var args = ["open", "--action", "remote-login"]
            + handoffTarget(job: nil, service: nil, profile: target.profile, remote: resolvedRemote)
        let projectRoot = target.projectRoot ?? knownProjectRoots["\(displayProfile)|\(loginHost)"]
        if let projectRoot, !projectRoot.isEmpty {
            args += ["--project-root", projectRoot]
        }
        runAction(args)
    }

    /// The folder a sign-in for a session runs in, so a settings profile
    /// defined by the project resolves: the session's own `project_root`,
    /// else a listed job's project folder, else the one last seen for the
    /// session. `nil` when none is known.
    func signInProjectRoot(profile displayProfile: String, loginHost: String, settingsProfile: String?) -> String? {
        if let root = monitoredSnapshot?.signInTarget(
            profile: displayProfile,
            loginHost: loginHost
        ).projectRoot, !root.isEmpty {
            return root
        }
        return knownProjectRoots["\(displayProfile)|\(loginHost)"]
    }

    /// Remembers each session's project folder from the jobs polled through
    /// it (see `BarDefaults.knownProjectRoots`).
    private func rememberProjectRoots(in snap: BarSnapshot) {
        guard !snap.demo else { return }
        var changed = false
        for session in snap.sessions {
            let root = snap.projectRoot(for: session)
            if let root, knownProjectRoots[session.id] != root {
                knownProjectRoots[session.id] = root
                changed = true
            }
        }
        if changed, mode == .interactive {
            defaults.set(knownProjectRoots, forKey: BarDefaults.knownProjectRoots)
        }
    }

    /// Copies the validated `hpc-compose` command for `action` to the
    /// clipboard: the same command `open` runs for the same job.
    func copyCommand(_ action: String, job: JobCardSnapshot, service: String? = nil) {
        guard !isShowingExample else { return }
        runAction(
            ["copy", "--action", action]
                + handoffTarget(job: job, service: service, profile: nil, remote: nil)
        )
    }

    /// Copies the `Next` command of a failure so it reaches the same job as
    /// the card's buttons: as the poller resolved it (`fix_command`), else
    /// through the CLI's copy route when the command is one of its
    /// hand-offs, else qualified with the job's folder, profile, and login
    /// host.
    func copyNextCommand(_ postMortem: PostMortemSnapshot, job: JobCardSnapshot) {
        guard !isShowingExample else { return }
        if let resolved = postMortem.fixCommand {
            copyText(resolved)
            return
        }
        guard let command = postMortem.fix else { return }
        if let action = launcherAction(forNextCommand: command, job: job) {
            copyCommand(action, job: job)
        } else if let qualified = qualifiedNextCommand(command, for: job) {
            copyText(qualified)
        }
    }

    func copyText(_ text: String) {
        NSPasteboard.general.clearContents()
        NSPasteboard.general.setString(text, forType: .string)
    }

    private func handoffTarget(
        job: JobCardSnapshot?,
        service: String?,
        profile: String?,
        remote: String?
    ) -> [String] {
        var args: [String] = []
        if let job {
            args += ["--job", job.jobId]
            if !job.projectRoot.isEmpty { args += ["--project-root", job.projectRoot] }
            if let jobProfile = job.profile, !jobProfile.isEmpty {
                args += ["--profile", jobProfile]
            }
            if let jobRemote = job.remote, !jobRemote.isEmpty {
                args += ["--remote", jobRemote]
            }
        } else {
            if let profile, !profile.isEmpty { args += ["--profile", profile] }
            if let remote, !remote.isEmpty { args += ["--remote", remote] }
        }
        if let service, !service.isEmpty { args += ["--service", service] }
        return args
    }

    private func runAction(_ args: [String]) {
        guard mode == .interactive else { return }
        Task {
            let result = await BarCli.run(args, timeoutSeconds: 10)
            if let diagnostic = result.diagnostic {
                lastError = "\(args.first ?? "Action") failed: \(diagnostic)"
            }
        }
    }

    // MARK: Settings

    /// Mirrors `default_config_dir` in `src/config.rs`.
    static var projectsFile: URL {
        let env = ProcessInfo.processInfo.environment
        func set(_ name: String) -> URL? {
            env[name].flatMap { $0.trimmingCharacters(in: .whitespaces).isEmpty ? nil : URL(fileURLWithPath: $0) }
        }
        let folder = set("HPC_COMPOSE_BAR_CONFIG_DIR")
            ?? set("XDG_CONFIG_HOME")?.appendingPathComponent("hpc-compose-bar")
            ?? FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent(".config/hpc-compose-bar")
        return folder.appendingPathComponent("projects.toml")
    }

    /// Opens `projects.toml`, or a new one that says how to add a project.
    func openProjectsFile() {
        guard mode == .interactive else { return }
        openOrCreate(Self.projectsFile) {
            """
            # Projects the menu bar app watches. Add one from its folder with:
            #   hpc-compose-bar add
            #
            # [[projects]]
            # alias = "my-project"
            # project_root = "/path/to/project"

            """
        }
    }

    /// Opens `config.toml`, or a new one with every option commented out.
    func openConfigFile() {
        guard mode == .interactive else { return }
        let file = Self.projectsFile.deletingLastPathComponent().appendingPathComponent("config.toml")
        openOrCreate(file) {
            let result = await BarCli.run(["config", "--print-defaults"], timeoutSeconds: 10)
            if let diagnostic = result.diagnostic { throw ConfigFileError(message: diagnostic) }
            return result.stdout
        }
    }

    private struct ConfigFileError: LocalizedError {
        let message: String
        var errorDescription: String? { message }
    }

    private func openOrCreate(_ file: URL, contents: @escaping @MainActor () async throws -> String) {
        settingsError = nil
        if FileManager.default.fileExists(atPath: file.path) { return openInEditor(file) }
        Task {
            do {
                let text = try await contents()
                try FileManager.default.createDirectory(
                    at: file.deletingLastPathComponent(),
                    withIntermediateDirectories: true
                )
                try Data(text.utf8).write(to: file, options: .withoutOverwriting)
                openInEditor(file)
            } catch {
                settingsError = "Could not create \(file.lastPathComponent): \(error.localizedDescription)"
                lastError = settingsError
            }
        }
    }

    /// Opens `file` in the user's editor for it, else in TextEdit.
    private func openInEditor(_ file: URL) {
        if NSWorkspace.shared.urlForApplication(toOpen: file) != nil, NSWorkspace.shared.open(file) { return }
        NSWorkspace.shared.open(
            [file],
            withApplicationAt: URL(fileURLWithPath: "/System/Applications/TextEdit.app"),
            configuration: NSWorkspace.OpenConfiguration()
        )
    }

    /// The login item as macOS has it now; the user can also change it in
    /// System Settings.
    func refreshLaunchAtLogin() {
        guard mode == .interactive else { return }
        launchAtLogin = .current
    }

    /// Adds or removes the login item. A failure is shown beside the toggle,
    /// which keeps showing what macOS has.
    func setLaunchAtLogin(_ enabled: Bool) {
        guard mode == .interactive, launchAtLogin.canChange else { return }
        do {
            if enabled {
                try SMAppService.mainApp.register()
            } else {
                try SMAppService.mainApp.unregister()
            }
            launchAtLogin = .current
        } catch {
            launchAtLogin = .current
            launchAtLogin.note = "macOS refused the change: \(error.localizedDescription)"
        }
    }

    /// Reads the effective config and the versions of both tools, locally.
    func loadToolInfo() async {
        guard mode == .interactive else { return }
        var info = ToolInfo()
        info.barPath = BarCli.executable()?.path
        async let config = BarCli.run(["config"], timeoutSeconds: 10)
        async let barVersion = BarCli.run(["--version"], timeoutSeconds: 10)
        let printed = await config
        if printed.succeeded { info.config = EffectiveConfig(toml: printed.stdout) }
        info.configError = printed.diagnostic
        info.barVersion = await barVersion.versionText
        if let tool = BarCli.resolve(info.config?.hpcComposeBin ?? "hpc-compose") {
            info.hpcComposePath = tool.path
            info.hpcComposeVersion = await BarCli.runProcess(
                tool, ["--version"], environment: BarCli.environment(), timeoutSeconds: 10
            ).versionText
        }
        toolInfo = info
    }

    /// Preview mode only: what the Settings window shows about the tools.
    func previewToolInfo(_ info: ToolInfo) {
        guard mode == .preview else { return }
        toolInfo = info
    }

    // MARK: Motion

    private func triggerOneShotBlink() {
        // WCAG 2.2.2 + battery guard: no timers at rest, skipped under Reduce
        // Motion or Low Power Mode, and at most one blink every 10 s.
        guard motionAllowed, Date().timeIntervalSince(lastBlinkAt) >= 10 else { return }
        lastBlinkAt = Date()
        Task { @MainActor [weak self] in
            for frame in [PetBlinkFrame.squashOld, .closedNew, .squashNew] {
                guard let self, self.motionAllowed else {
                    self?.blinkFrame = nil
                    return
                }
                self.blinkFrame = frame
                try? await Task.sleep(for: .milliseconds(30))
            }
            self?.blinkFrame = nil
        }
    }

    private func refreshMotionAllowed() {
        motionAllowed = !NSWorkspace.shared.accessibilityDisplayShouldReduceMotion
            && !ProcessInfo.processInfo.isLowPowerModeEnabled
        if !motionAllowed {
            hopDue = false
            clearFreshlyReady()
        }
        if let snap = monitoredSnapshot {
            scheduleStaleExpiry(for: snap)
            updatePollLoop()
            clockTick &+= 1
            iconInputsChanged?()
        }
    }
}

/// Whether macOS starts the app at login (`SMAppService`, macOS 13 and later;
/// the app itself needs macOS 14).
struct LaunchAtLogin: Equatable {
    var isEnabled = false
    /// Only a packaged app can be a login item, not a bare executable from
    /// `.build/`.
    var canChange = false
    /// Why the toggle is off or cannot be used.
    var note: String?

    static let unavailable = LaunchAtLogin(note: "Available in the packaged app (scripts/bundle-app.sh).")

    static var current: LaunchAtLogin {
        guard Bundle.main.bundleURL.pathExtension == "app", Bundle.main.bundleIdentifier != nil else {
            return .unavailable
        }
        switch SMAppService.mainApp.status {
        case .enabled: return LaunchAtLogin(isEnabled: true, canChange: true)
        case .requiresApproval:
            return LaunchAtLogin(
                isEnabled: true,
                canChange: true,
                note: "Waiting for your approval in System Settings › General › Login Items."
            )
        case .notRegistered, .notFound: return LaunchAtLogin(canChange: true)
        @unknown default: return LaunchAtLogin(canChange: true)
        }
    }
}

/// The two command line tools behind the app, and their settings.
struct ToolInfo: Equatable {
    var config: EffectiveConfig?
    var configError: String?
    var barPath: String?
    var barVersion: String?
    var hpcComposePath: String?
    var hpcComposeVersion: String?
}
