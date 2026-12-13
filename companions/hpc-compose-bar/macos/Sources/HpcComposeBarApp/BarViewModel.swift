import AppKit
import HpcComposeBarCore
import SwiftUI

enum JobFilter: String, CaseIterable, Identifiable {
    case all = "All"
    case active = "Active"
    case alerts = "Alerts"

    var id: String { rawValue }

    func includes(_ job: JobCardSnapshot) -> Bool {
        switch self {
        case .all: return true
        case .active: return !job.terminal
        case .alerts: return job.isAlert
        }
    }
}

/// Whether `job` matches a search of the job list: its name, job or task id,
/// project, profile, or login host contains `query` (case-insensitive).
func jobMatches(_ job: JobCardSnapshot, query: String) -> Bool {
    let needle = query.trimmingCharacters(in: .whitespaces)
    guard !needle.isEmpty else { return true }
    return [job.displayName, job.jobId, job.projectAlias, job.profile ?? "", job.remote ?? ""]
        .contains { $0.localizedCaseInsensitiveContains(needle) }
}

/// What the job list says when it has nothing to show, and the one or two
/// actions that help.
struct EmptyListState: Equatable {
    enum Action: Equatable {
        /// A manual poll, with the button's title.
        case refresh(String)
        case showExample
        case clearSearch
    }

    let symbol: String
    let title: String
    let detail: String
    var actions: [Action] = []
    /// Tracked projects the last poll did not update, one line each.
    var projects: [ProjectLine] = []
}

/// One tracked project that did not update: `ml-train · cannot reach
/// hpc-compose`, where its jobs run and when it last updated, and why.
struct ProjectLine: Equatable, Hashable {
    let name: String
    let status: String
    let facts: String
    let note: String?

    init(_ project: ProjectStatus, nowUnix: UInt64) {
        name = project.label
        status = project.state.words
        var facts = [project.placement]
        facts.append(project.lastSuccessUnix.map { "updated \(shortAge(nowUnix.saturatingSub($0))) ago" } ?? "never updated")
        // A paused project says so in its state; a failed one that is not
        // retried on its own says that.
        if !project.automaticPolling, project.state != .live, project.state != .paused {
            facts.append("no automatic retry")
        }
        self.facts = facts.joined(separator: " · ")
        note = project.note.flatMap { $0.isEmpty ? nil : $0 }
    }
}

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

/// Transitions of several tasks of one Slurm array, shown as one toast that
/// states what the whole array did, so a failed task is never hidden behind
/// the completions of its siblings.
struct ArrayToast: Equatable {
    /// `ArrayGroup.id` of the array.
    let groupId: String
    let members: [AlertTransition]
    /// `sweep · array 501`.
    let title: String
    /// `9 completed · 1 failed · task 9 out of memory`.
    let summary: String
    /// A task of the array failed or needs action.
    let hasFailure: Bool
    /// The card Inspect opens: the first failed task, else the newest member.
    let inspectKey: String

    var atUnix: UInt64 { members.map(\.atUnix).max() ?? 0 }
}

/// One in-popover alert: a job transition, the transitions of one array, or
/// a cluster sign-in change.
enum AlertToast: Equatable, Identifiable {
    case job(AlertTransition)
    case array(ArrayToast)
    case session(SessionTransition)

    /// How the toast is drawn: its glyph and accent colour.
    enum Tone: Equatable {
        case failure
        case needsAction
        case degraded
        case success
        case ready
        case recovered
        case signIn
    }

    var id: String {
        switch self {
        case .job(let transition): return transition.id
        case .array(let toast): return "array|\(toast.groupId)|\(toast.members.map(\.id).joined(separator: ","))"
        case .session(let transition): return transition.id
        }
    }

    /// The transition keys a dismissal acknowledges.
    var memberIds: [String] {
        switch self {
        case .job(let transition): return [transition.id]
        case .array(let toast): return toast.members.map(\.id)
        case .session(let transition): return [transition.id]
        }
    }

    /// Session changes are never urgent, matching the Rust ledger events.
    var urgent: Bool {
        switch self {
        case .job(let transition): return transition.urgent
        case .array(let toast): return toast.hasFailure || toast.members.contains(where: \.urgent)
        case .session: return false
        }
    }

    var atUnix: UInt64 {
        switch self {
        case .job(let transition): return transition.atUnix
        case .array(let toast): return toast.atUnix
        case .session(let transition): return transition.atUnix
        }
    }

    var title: String {
        switch self {
        case .job(let transition): return transition.title
        case .array(let toast): return toast.title
        case .session(let transition): return transition.title
        }
    }

    /// The line under the title; a session change drops the clause the title
    /// already carries.
    var summary: String {
        switch self {
        case .job(let transition): return transition.summary
        case .array(let toast): return toast.summary
        case .session(let transition): return transition.detail
        }
    }

    var tone: Tone {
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
func coalescedJobToasts(_ transitions: [AlertTransition], jobs: [JobCardSnapshot]) -> [AlertToast] {
    groupTransitionsByArray(transitions, jobs: jobs).map { group in
        switch group {
        case .single(let transition):
            return .job(transition)
        case .array(let array, let members):
            let firstFailure = array.failed.first
            return .array(ArrayToast(
                groupId: array.id,
                members: members,
                title: "\(array.displayName) · array \(array.parentId)",
                summary: array.summary,
                hasFailure: firstFailure != nil,
                inspectKey: firstFailure?.id ?? members.max { $0.atUnix < $1.atUnix }?.cardKey ?? ""
            ))
        }
    }
}

/// What the in-popover companion is doing, from the fleet's worst state.
enum PetMood: Equatable {
    case working
    case alert
    case celebrating
    case sleeping

    /// Two-frame loop (0.6 s per frame) shown while motion is allowed.
    var frames: [PetPose] {
        switch self {
        case .working: return [.workingA, .workingB]
        case .alert: return [.alertBounce, .rest]
        case .celebrating: return [.celebrateHop, .rest]
        case .sleeping: return [.sleepingZ]
        }
    }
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
    /// Arrays whose finished tasks are shown (`ArrayGroup.id`).
    @Published var expandedArrayIds: Set<String> = []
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
    /// The fleet summary strip; on by default and independent of the pet.
    @Published var showFleetSummary: Bool {
        didSet {
            if mode == .interactive, showFleetSummary != oldValue {
                defaults.set(showFleetSummary, forKey: BarDefaults.fleetSummary)
            }
        }
    }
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
    /// `Self.listedSessions` unless expanded.
    var listedSessions: [ClusterSessionSnapshot] {
        accountsExpanded ? sortedSessions : Array(sortedSessions.prefix(Self.listedSessions))
    }

    /// Cluster sessions the collapsed accounts list leaves out.
    var hiddenSessions: [ClusterSessionSnapshot] {
        accountsExpanded ? [] : Array(sortedSessions.dropFirst(Self.listedSessions))
    }

    /// Clusters that need a sign-in; the accounts list has a button for each.
    var signInSessions: [ClusterSessionSnapshot] {
        sortedSessions.filter { $0.freshness == .authRequired }
    }

    /// Called whenever the menu bar icon or tooltip may need redrawing.
    var iconInputsChanged: (() -> Void)?
    /// Asks the app delegate to show the popover (banner clicks).
    var onRequestPopover: (() -> Void)?

    let mode: Mode
    let defaults: UserDefaults
    let stateDir: URL
    private var acknowledged: [String]
    private var announced: [String]
    /// See `BarDefaults.knownProjectRoots`.
    private var knownProjectRoots: [String: String]
    private let notifier: BannerNotifier?
    private var watcher: SnapshotDirectoryWatcher?
    private var observers: [NSObjectProtocol] = []
    private var pollLoop: Task<Void, Never>?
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
            lastError = "snapshot.json could not be read: \(readError)"
        }
        if let previewSnapshot { apply(previewSnapshot) }
    }

    /// Picks up settings changed elsewhere (the Settings window).
    func syncSettingsFromDefaults() {
        guard mode == .interactive else { return }
        let summary = defaults.object(forKey: BarDefaults.fleetSummary) as? Bool ?? true
        if summary != showFleetSummary { showFleetSummary = summary }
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
        notifier?.onDelivered = { [weak self] id in
            guard let self else { return }
            self.remember(id, in: &self.announced, defaultsKey: BarDefaults.announcedTransitions)
        }
        notifier?.onAuthorizationDeniedChanged = { [weak self] denied in
            self?.notificationsDenied = denied
        }
        notifier?.activate()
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
            lastError = "snapshot.json could not be read: \(error.localizedDescription)"
        }
    }

    private func apply(_ snap: BarSnapshot) {
        guard snap != monitoredSnapshot else { return }
        let previousAttention = lastAttention
        monitoredSnapshot = snap
        lastAttention = snap.worstAttention
        rememberProjectRoots(in: snap)
        scheduleStaleExpiry(for: snap)
        refreshToasts()
        announceNewTransitions(in: snap)
        updatePollLoop()
        if let previousAttention, previousAttention != snap.worstAttention, menuBarIconStyle == .pet {
            triggerOneShotBlink()
        }
        iconInputsChanged?()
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
                    filter = .all
                    searchText = ""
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
            refreshNow()
            return
        }
        guard exampleSnapshot != nil else { return }
        withAnimation(motionAllowed ? .easeInOut(duration: 0.2) : nil) {
            exampleSnapshot = nil
            expandedJobIds = []
            expandedArrayIds = []
            searchText = ""
        }
        refreshToasts()
    }

    // MARK: Empty states

    /// What the list says when `filter` (and the search) leave nothing:
    /// first launch, an unreadable status file, a cluster that cannot be
    /// reached or needs a sign-in, polling paused, or simply nothing to show.
    func emptyState(for filter: JobFilter) -> EmptyListState {
        guard let snap = snapshot else {
            if let snapshotReadError {
                return EmptyListState(
                    symbol: "exclamationmark.triangle",
                    title: "Status file unreadable",
                    detail: "snapshot.json could not be read (\(snapshotReadError)). A refresh writes a new one.",
                    actions: [.refresh("Refresh now")]
                )
            }
            return EmptyListState(
                symbol: "hourglass",
                title: "Waiting for the first poll",
                detail: "No status has been written yet. Refresh to poll your tracked projects now.",
                actions: [.refresh("Refresh now"), .showExample]
            )
        }
        if !searchText.trimmingCharacters(in: .whitespaces).isEmpty, !jobs(for: filter, searching: false).isEmpty {
            return EmptyListState(
                symbol: "magnifyingglass",
                title: "No matching jobs",
                detail: "No job, task, project, or cluster matches “\(searchText)”.",
                actions: [.clearSearch]
            )
        }
        let now = unixTimestamp()
        let checked = "Last poll \(shortAge(now.saturatingSub(snap.generatedAtUnix))) ago."
        if let state = snap.monitoringState {
            return emptyState(for: filter, monitoring: state, snap: snap, now: now, checked: checked)
        }
        // A snapshot from a poller that does not report its projects: what
        // the cluster sessions say.
        let sessions = sortedSessions
        let needSignIn = sessions.filter { effectiveFreshness(for: $0) == .authRequired }
        let paused = sessions.filter { snap.isPaused($0) }
        let unreachable = sessions.filter {
            let freshness = effectiveFreshness(for: $0)
            return (freshness == .offline || freshness == .stale) && !snap.isPaused($0)
        }
        if snap.jobs.isEmpty {
            if !needSignIn.isEmpty {
                return EmptyListState(
                    symbol: "key",
                    title: "Sign in to see jobs on \(names(needSignIn))",
                    detail: "Jobs there are not polled until you sign in (below). \(checked)"
                )
            }
            if let first = unreachable.first {
                let why = first.note.map { " \($0)." } ?? ""
                return EmptyListState(
                    symbol: "wifi.exclamationmark",
                    title: "Cannot reach \(first.loginHost)",
                    detail: "Jobs of \(first.profile) are unknown, not absent.\(why) \(checked) "
                        + "No automatic retry until a job is known.",
                    actions: [.refresh("Retry")]
                )
            }
            if !paused.isEmpty {
                return EmptyListState(
                    symbol: "pause.circle",
                    title: "Polling paused",
                    detail: "No job runs, so automatic polling of \(names(paused)) stopped to keep SSH closed. "
                        + "Only a manual refresh (⌘R) finds new jobs. \(checked)",
                    actions: [.refresh("Check now")]
                )
            }
            return EmptyListState(
                symbol: "tray",
                title: "No jobs in tracked projects",
                detail: "Automatic polling stops while nothing runs: refresh or reopen this menu to see new jobs. "
                    + "Projects are tracked in projects.toml. \(checked)",
                actions: [.refresh("Check now")]
            )
        }
        switch filter {
        case .alerts:
            let notUpdating = needSignIn + unreachable
            if !notUpdating.isEmpty {
                return EmptyListState(
                    symbol: "checkmark.seal",
                    title: "No job alerts in the data shown",
                    detail: "\(notUpdating.count == 1 ? "1 cluster is" : "\(notUpdating.count) clusters are") not updating "
                        + "(\(names(notUpdating))); alerts from there are unknown until it reconnects."
                )
            }
            return EmptyListState(
                symbol: "checkmark.seal",
                title: "No job alerts",
                detail: "No listed job has failed or is degraded."
            )
        case .active:
            return EmptyListState(
                symbol: "moon.zzz",
                title: "No active jobs",
                detail: "Automatic polling stops while nothing runs; refresh to see new jobs. \(checked)",
                actions: [.refresh("Check now")]
            )
        case .all:
            return EmptyListState(symbol: "tray", title: "No jobs", detail: checked)
        }
    }

    /// The empty list for a snapshot that says what monitoring can say as a
    /// whole (`monitoring_state`) and how each project fared: an empty list
    /// is never presented as an empty installation, and a project that did
    /// not update is named with why and since when.
    private func emptyState(
        for filter: JobFilter,
        monitoring state: MonitoringState,
        snap: BarSnapshot,
        now: UInt64,
        checked: String
    ) -> EmptyListState {
        let notUpdating = snap.projectsNotUpdating
        let lines = notUpdating.map { ProjectLine($0, nowUnix: now) }
        let lastSuccess = snap.lastSuccessUnix
            .map { "Last successful poll \(shortAge(now.saturatingSub($0))) ago." } ?? "No poll has succeeded yet."
        let configFile = "~/.config/hpc-compose-bar/projects.toml"
        let unknown = "Your jobs are unknown, not absent."
        // Whether new jobs show up without a manual refresh: this app polls
        // on its own only while a job is active, and polls again when the
        // menu opens, but a project the keepalive policy paused is queried
        // by a manual refresh only.
        let pollingNote = snap.projects.allSatisfy(\.automaticPolling)
            ? "While nothing runs, new jobs appear when you open this menu or refresh."
            : "Polling is paused while nothing runs: only a manual refresh (⌘R) finds new jobs."
        let notUpdatingCount = notUpdating.count == 1
            ? "1 of \(snap.projects.count) projects is not updating"
            : "\(notUpdating.count) of \(snap.projects.count) projects are not updating"
        if snap.jobs.isEmpty {
            switch state {
            case .firstSync:
                return EmptyListState(
                    symbol: "hourglass",
                    title: "Waiting for the first poll",
                    detail: "No poll has completed yet. Refresh to poll your tracked projects now.",
                    actions: [.refresh("Refresh now"), .showExample]
                )
            case .noProjects:
                return EmptyListState(
                    symbol: "folder.badge.plus",
                    title: "No projects tracked",
                    detail: "Add a project to \(configFile), then refresh.",
                    actions: [.refresh("Refresh now"), .showExample]
                )
            case .active, .connectedIdle:
                return EmptyListState(
                    symbol: "checkmark.circle",
                    title: "Connected · no running or queued jobs",
                    detail: "\(snap.projects.count == 1 ? "The project" : "All \(snap.projects.count) projects") "
                        + "updated in the last poll. \(pollingNote) \(checked)",
                    actions: [.refresh("Check now")]
                )
            case .paused:
                return EmptyListState(
                    symbol: "pause.circle",
                    title: "Polling paused",
                    detail: "No job runs, so automatic polling stopped to keep SSH closed. "
                        + "Only a manual refresh (⌘R) finds new jobs. \(lastSuccess)",
                    actions: [.refresh("Check now")],
                    projects: lines
                )
            case .authRequired:
                return EmptyListState(
                    symbol: "key",
                    title: "Sign in to see your jobs",
                    detail: "Nothing was polled: a cluster needs a sign-in (below). \(unknown) \(lastSuccess)",
                    projects: lines
                )
            case .unreachable:
                let retries = secondsUntilNextPoll() != nil
                    && notUpdating.contains { $0.state == .unreachable && $0.automaticPolling }
                return EmptyListState(
                    symbol: "wifi.exclamationmark",
                    title: "Cannot reach hpc-compose",
                    detail: "\(unknown) "
                        + (retries ? "Retrying with the next automatic poll. " : "No automatic retry while no job is known to run. ")
                        + lastSuccess,
                    actions: [.refresh("Retry now")],
                    projects: lines
                )
            case .unreadable:
                return EmptyListState(
                    symbol: "exclamationmark.triangle",
                    title: "Job records unreadable",
                    detail: "hpc-compose answered in a form this hpc-compose-bar cannot read; "
                        + "install matching releases of both. \(unknown) \(lastSuccess)",
                    actions: [.refresh("Retry now")],
                    projects: lines
                )
            case .misconfigured:
                return EmptyListState(
                    symbol: "exclamationmark.triangle",
                    title: "Invalid projects.toml entry",
                    detail: "Fix the entry in \(configFile), then refresh. \(unknown)",
                    actions: [.refresh("Refresh now")],
                    projects: lines
                )
            case .partial:
                return EmptyListState(
                    symbol: "exclamationmark.circle",
                    title: "No jobs in the projects that updated",
                    detail: "\(notUpdatingCount); jobs there are unknown, not absent. \(checked)",
                    actions: [.refresh("Retry now")],
                    projects: lines
                )
            }
        }
        switch filter {
        case .alerts:
            if !notUpdating.isEmpty {
                return EmptyListState(
                    symbol: "checkmark.seal",
                    title: "No job alerts in the projects that updated",
                    detail: "\(notUpdatingCount); alerts from there are unknown until "
                        + (notUpdating.count == 1 ? "it updates." : "they update."),
                    projects: lines
                )
            }
            return EmptyListState(
                symbol: "checkmark.seal",
                title: "No job alerts",
                detail: "No listed job has failed or is degraded."
            )
        case .active:
            if !notUpdating.isEmpty {
                return EmptyListState(
                    symbol: "moon.zzz",
                    title: "No active jobs in the projects that updated",
                    detail: "\(notUpdatingCount); jobs there are unknown, not absent. \(checked)",
                    actions: [.refresh("Retry now")],
                    projects: lines
                )
            }
            return EmptyListState(
                symbol: "moon.zzz",
                title: "No running or queued jobs",
                detail: "\(pollingNote) \(checked)",
                actions: [.refresh("Check now")]
            )
        case .all:
            return EmptyListState(symbol: "tray", title: "No jobs", detail: checked, projects: lines)
        }
    }

    /// `haicore, horeka +2`: the distinct profiles of `sessions`.
    private func names(_ sessions: [ClusterSessionSnapshot]) -> String {
        var seen: [String] = []
        for session in sessions where !seen.contains(session.profile) { seen.append(session.profile) }
        let shown = seen.prefix(2).joined(separator: ", ")
        return seen.count > 2 ? "\(shown) +\(seen.count - 2)" : shown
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

    var petMood: PetMood {
        switch snapshot?.worstAttention ?? .none {
        case .actionRequired: return .alert
        case .degraded, .healthy, .progressing: return .working
        case .completed: return .celebrating
        case .none: return .sleeping
        }
    }

    /// Alerts first (failures, then degradations), then active, then finished
    /// jobs; snapshot order within each group. Each job appears once (the
    /// snapshot is reconciled on decoding), and `searching` applies the
    /// search field.
    func jobs(for filter: JobFilter, searching: Bool = true) -> [JobCardSnapshot] {
        func rank(_ job: JobCardSnapshot) -> Int {
            switch job.attention {
            case .actionRequired: return 0
            case .degraded: return 1
            default: return job.terminal ? 3 : 2
            }
        }
        let query = searching ? searchText : ""
        return (snapshot?.jobs ?? []).enumerated()
            .filter { filter.includes($0.element) && jobMatches($0.element, query: query) }
            .sorted { (rank($0.element), $0.offset) < (rank($1.element), $1.offset) }
            .map(\.element)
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
        // Example data in snapshot.json (`poll --demo`) raises no toasts.
        let snap = monitoredIsExample ? nil : monitoredSnapshot
        let jobs = snap?.jobs ?? []
        let open = (snap?.transitions ?? []).filter { !acknowledged.contains($0.id) }
        let jobToasts = coalescedJobToasts(open, jobs: jobs)
        // The accounts list has a Sign in button for every cluster that
        // needs one, so a toast saying the same would only repeat it.
        let needSignIn = Set((snap?.sessions ?? []).filter { $0.freshness == .authRequired }.map(\.id))
        let sessionToasts = (snap?.sessionTransitions ?? [])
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
        let pending = (jobToasts + sessionToasts).sorted {
            ($0.urgent ? 1 : 0, cardUrgency($0), $0.atUnix) > ($1.urgent ? 1 : 0, cardUrgency($1), $1.atUnix)
        }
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
        for banner in banners {
            if isPopoverShown {
                // No banner over an open popover; the alert still counts as
                // announced, so closing the popover does not post it later.
                remember(banner.id, in: &announced, defaultsKey: BarDefaults.announcedTransitions)
            } else {
                notifier?.post(banner)
            }
        }
    }

    private func remember(_ key: String, in list: inout [String], defaultsKey: String) {
        guard !list.contains(key) else { return }
        list.append(key)
        if list.count > BarDefaults.rememberedKeys {
            list.removeFirst(list.count - BarDefaults.rememberedKeys)
        }
        if mode == .interactive { defaults.set(list, forKey: defaultsKey) }
    }

    // MARK: Polling

    /// Effective poll interval (at least 30 s, stretched to 120 s in Low Power
    /// Mode), shared by background polling and staleness clamping so LPM or
    /// short `poll_interval_seconds` configs never flap to `Delayed`.
    /// The fleet at a glance for `snap` as of now.
    func fleetGlance(of snap: BarSnapshot?) -> FleetGlance {
        _ = clockTick
        return FleetGlance(snapshot: snap, nowUnix: unixTimestamp(), pollIntervalOverride: effectivePollInterval(for: snap))
    }

    private func effectivePollInterval(for snap: BarSnapshot?) -> UInt64 {
        let configured = snap?.pollIntervalSeconds ?? 30
        let floor: UInt64 = ProcessInfo.processInfo.isLowPowerModeEnabled ? 120 : 30
        return max(configured, floor)
    }

    private var backgroundPollInterval: TimeInterval {
        TimeInterval(effectivePollInterval(for: monitoredSnapshot))
    }

    /// Delay until the next background poll, or `nil` when idle (all jobs
    /// terminal and no quiet-hours / flap-guard deferred alert waiting).
    private func secondsUntilNextPoll() -> TimeInterval? {
        guard let snap = monitoredSnapshot else { return nil }
        let now = Date().timeIntervalSince1970
        let lastData = TimeInterval(snap.generatedAtUnix)
        let lastTry = lastPollAttempt?.timeIntervalSince1970 ?? 0
        let regularDelay = max(1, max(lastData, lastTry) + backgroundPollInterval - now)

        let hasActiveJobs = snap.jobs.contains { !$0.terminal }
        var deferredDelay: TimeInterval?
        if let releaseUnix = snap.nextDeferredReleaseUnix {
            let wakeAt = TimeInterval(releaseUnix.saturatingAdd(1))
            if wakeAt > now {
                deferredDelay = max(1, wakeAt - now)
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
    func poll(manual: Bool) async {
        guard mode == .interactive, !isPolling else { return }
        isPolling = true
        pollLoop?.cancel()
        pollLoop = nil
        defer {
            isPolling = false
            updatePollLoop()
        }
        lastPollAttempt = Date()
        var args = ["poll", "--no-desktop-notify"]
        if manual { args.append("--manual") }
        let result = await BarCli.run(args, timeoutSeconds: 45)
        guard !Task.isCancelled else { return }
        if result.succeeded {
            lastError = nil
        }
        reloadSnapshot()
        if let diagnostic = result.diagnostic {
            lastError = "Refresh failed: \(diagnostic)"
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
            guard alert.runModal() == RerunConfirmation.rerunResponse else { return }
            guard !isShowingExample else { return }
            runAction(args + ["--expect-command", command])
        }
    }

    /// After a confirmation naming the job, its cluster, and its folder,
    /// opens Terminal on `hpc-compose cancel --graceful` for a running job,
    /// or on `hpc-compose cancel` for a queued one (without `--yes`, so
    /// Terminal asks again).
    func requestStop(_ job: JobCardSnapshot) {
        let actions = actions(for: job)
        guard mode == .interactive, let change = actions.change, change != .rerun,
              actions.changeUnavailable == nil
        else { return }
        let alert = StopConfirmation.makeAlert(job: job, withdraw: change == .withdraw)
        guard alert.runModal() == StopConfirmation.stopResponse else { return }
        open(change.action, job: job)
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
        } else {
            copyText(qualifiedNextCommand(command, for: job))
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

    // MARK: Motion

    private func triggerOneShotBlink() {
        // WCAG 2.2.2 + battery guard: no timers at rest, skipped under Reduce
        // Motion or Low Power Mode, and at most one blink every 10 s.
        guard motionAllowed, Date().timeIntervalSince(lastBlinkAt) >= 10 else { return }
        lastBlinkAt = Date()
        Task { @MainActor [weak self] in
            for frame in [PetBlinkFrame.squashOld, .closedNew, .squashNew] {
                self?.blinkFrame = frame
                try? await Task.sleep(for: .milliseconds(30))
            }
            self?.blinkFrame = nil
        }
    }

    private func refreshMotionAllowed() {
        motionAllowed = !NSWorkspace.shared.accessibilityDisplayShouldReduceMotion
            && !ProcessInfo.processInfo.isLowPowerModeEnabled
        if let snap = monitoredSnapshot {
            scheduleStaleExpiry(for: snap)
            updatePollLoop()
            clockTick &+= 1
            iconInputsChanged?()
        }
    }
}
