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

enum MenuBarIconStyle: String, CaseIterable, Identifiable {
    case chip
    case pet

    var id: String { rawValue }

    var title: String {
        switch self {
        case .chip: return "GPU waveform"
        case .pet: return "Cluster pet"
        }
    }
}

enum BarDefaults {
    /// In-popover companion pet (on by default).
    static let petEnabled = "hpcComposeBar.petEnabled"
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

/// One in-popover alert: a job transition or a cluster sign-in change.
enum AlertToast: Equatable, Identifiable {
    case job(AlertTransition)
    case session(SessionTransition)

    var id: String {
        switch self {
        case .job(let transition): return transition.id
        case .session(let transition): return transition.id
        }
    }

    /// Session changes are never urgent, matching the Rust ledger events.
    var urgent: Bool {
        switch self {
        case .job(let transition): return transition.urgent
        case .session: return false
        }
    }

    var atUnix: UInt64 {
        switch self {
        case .job(let transition): return transition.atUnix
        case .session(let transition): return transition.atUnix
        }
    }

    var title: String {
        switch self {
        case .job(let transition): return transition.title
        case .session(let transition): return transition.title
        }
    }

    /// The line under the title; a session change drops the clause the title
    /// already carries.
    var summary: String {
        switch self {
        case .job(let transition): return transition.summary
        case .session(let transition): return transition.detail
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

    @Published private(set) var snapshot: BarSnapshot?
    @Published var filter: JobFilter = .all
    @Published var expandedJobIds: Set<String> = []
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
    @Published private(set) var lastError: String?
    @Published private(set) var motionAllowed = true
    @Published private(set) var notificationsDenied = false
    @Published var showFleetSummary = false
    /// Preview mode only: draw the companion as if hovered.
    @Published var previewPetHover = false

    var toast: AlertToast? { pendingToasts.first }

    /// How many cluster sessions the popover lists.
    static let listedSessions = 3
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

    /// Cluster sessions listed in the popover footer.
    var listedSessions: [ClusterSessionSnapshot] {
        Array(sortedSessions.prefix(Self.listedSessions))
    }

    /// Cluster sessions omitted beyond `Self.listedSessions`.
    var hiddenSessions: [ClusterSessionSnapshot] {
        Array(sortedSessions.dropFirst(Self.listedSessions))
    }

    /// Listed clusters that need a sign-in; each gets a banner above the jobs.
    var signInSessions: [ClusterSessionSnapshot] {
        listedSessions.filter { $0.freshness == .authRequired }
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
        notifier = BannerNotifier()
        refreshMotionAllowed()
    }

    init(previewSnapshot: BarSnapshot) {
        mode = .preview
        // A separate suite keeps renders independent of the user's settings;
        // nothing is written to it unless a toggle is flipped.
        defaults = UserDefaults(suiteName: "io.github.nicolasschuler.hpc-compose-bar.preview") ?? .standard
        stateDir = URL(fileURLWithPath: NSTemporaryDirectory())
        acknowledged = []
        announced = []
        notifier = nil
        motionAllowed = false
        apply(previewSnapshot)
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
        try? FileManager.default.createDirectory(at: stateDir, withIntermediateDirectories: true)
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
            apply(decoded)
        } catch {
            lastError = "snapshot.json could not be read: \(error.localizedDescription)"
        }
    }

    private func apply(_ snap: BarSnapshot) {
        guard snap != snapshot else { return }
        let previousAttention = lastAttention
        snapshot = snap
        lastAttention = snap.worstAttention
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

    var effectiveFreshness: Freshness {
        _ = clockTick
        return snapshot?.effectiveFreshness(
            nowUnix: unixTimestamp(),
            pollIntervalOverride: effectivePollInterval(for: snapshot)
        ) ?? .offline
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
    /// jobs; snapshot order within each group.
    func jobs(for filter: JobFilter) -> [JobCardSnapshot] {
        func rank(_ job: JobCardSnapshot) -> Int {
            switch job.attention {
            case .actionRequired: return 0
            case .degraded: return 1
            default: return job.terminal ? 3 : 2
            }
        }
        return (snapshot?.jobs ?? []).enumerated()
            .filter { filter.includes($0.element) }
            .sorted { (rank($0.element), $0.offset) < (rank($1.element), $1.offset) }
            .map(\.element)
    }

    /// Zero repeating timers at rest: at most one cancellable wakeup at
    /// `generatedAtUnix + max(10, 2 * effectivePollInterval) + 1` so a dead
    /// poller flips the menu bar icon and cards hollow promptly.
    private func scheduleStaleExpiry(for snap: BarSnapshot) {
        staleExpiry?.cancel()
        staleExpiry = nil
        guard mode == .interactive else { return }
        let now = unixTimestamp()
        let deadline = snap.staleDeadlineUnix(pollIntervalOverride: effectivePollInterval(for: snap))
        guard deadline > now else { return }
        let clampedDelay = min(deadline - now, UInt64(365 * 86_400))
        staleExpiry = Task { @MainActor [weak self] in
            try? await Task.sleep(for: .seconds(Int64(clampedDelay)))
            guard !Task.isCancelled, let self else { return }
            self.clockTick &+= 1
            self.iconInputsChanged?()
        }
    }

    // MARK: Toasts and banners

    private func refreshToasts() {
        let jobToasts = (snapshot?.transitions ?? []).map(AlertToast.job)
        // A cluster's sign-in banner states the same notice with the same
        // button, so a toast above it would only repeat it.
        let bannered = Set(signInSessions.map(\.id))
        let sessionToasts = (snapshot?.sessionTransitions ?? [])
            .filter { !($0.kind == .signInRequired && bannered.contains($0.sessionKey)) }
            .map(AlertToast.session)
        let pending = (jobToasts + sessionToasts)
            .filter { !acknowledged.contains($0.id) }
            .sorted { ($0.urgent ? 1 : 0, $0.atUnix) > ($1.urgent ? 1 : 0, $1.atUnix) }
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

    func dismissToast() {
        guard let toast else { return }
        remember(toast.id, in: &acknowledged, defaultsKey: BarDefaults.acknowledgedTransitions)
        refreshToasts()
    }

    /// The toast's primary action: a job toast expands and scrolls to its
    /// card, a sign-in toast opens the cluster's SSH sign-in.
    func inspectToast() {
        guard let toast else { return }
        remember(toast.id, in: &acknowledged, defaultsKey: BarDefaults.acknowledgedTransitions)
        switch toast {
        case .job(let transition):
            inspect(cardKey: transition.cardKey)
        case .session(let transition):
            if transition.kind == .signInRequired {
                signIn(profile: transition.profile, loginHost: transition.loginHost)
            }
        }
        refreshToasts()
    }

    /// Expands the job's card and scrolls to it.
    func inspect(cardKey: String) {
        guard let job = snapshot?.jobs.first(where: { $0.id == cardKey }) else { return }
        if !filter.includes(job) { filter = .all }
        expandedJobIds.insert(job.id)
        scrollTargetJobId = job.id
    }

    /// Posts the native banners `snap` calls for and remembers each once
    /// delivered (or immediately when the popover is already open). Banners
    /// older than `maxBannerAgeSeconds` are ignored so a stale cached snapshot
    /// on launch never replays old alerts.
    private func announceNewTransitions(in snap: BarSnapshot) {
        guard mode == .interactive else { return }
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
    private func effectivePollInterval(for snap: BarSnapshot?) -> UInt64 {
        let configured = snap?.pollIntervalSeconds ?? 30
        let floor: UInt64 = ProcessInfo.processInfo.isLowPowerModeEnabled ? 120 : 30
        return max(configured, floor)
    }

    private var backgroundPollInterval: TimeInterval {
        TimeInterval(effectivePollInterval(for: snapshot))
    }

    /// Delay until the next background poll, or `nil` when idle (all jobs
    /// terminal and no quiet-hours / flap-guard deferred alert waiting).
    private func secondsUntilNextPoll() -> TimeInterval? {
        guard let snap = snapshot else { return nil }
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
            let generated = snapshot?.generatedAtUnix ?? 0
            if now.saturatingSub(generated) > 5 {
                Task { await poll(manual: false) }
            }
        }
        scheduleToastAutoDismiss()
    }

    // MARK: Actions

    /// Opens a validated `hpc-compose` command in the user's terminal.
    func open(
        _ action: String,
        job: JobCardSnapshot? = nil,
        service: String? = nil,
        profile: String? = nil,
        remote: String? = nil
    ) {
        var args = ["open", "--action", action]
            + handoffTarget(job: job, service: service, profile: profile, remote: remote)
        if let job, !job.projectRoot.isEmpty { args += ["--project-root", job.projectRoot] }
        runAction(args)
    }

    /// Opens an interactive SSH sign-in for a cluster session, preserving
    /// `--remote <loginHost>` and omitting `--profile` for profile-less projects.
    func signIn(session: ClusterSessionSnapshot) {
        signIn(
            profile: session.effectiveSettingsProfile,
            displayProfile: session.profile,
            loginHost: session.loginHost
        )
    }

    func signIn(profile: String, loginHost: String) {
        let matchedSession = snapshot?.sessions.first {
            $0.profile == profile && $0.loginHost == loginHost
        }
        let candidateProfile = matchedSession?.effectiveSettingsProfile
            ?? (profile != loginHost && !profile.isEmpty ? profile : nil)
        signIn(profile: candidateProfile, displayProfile: profile, loginHost: loginHost)
    }

    private func signIn(profile: String?, displayProfile: String, loginHost: String) {
        let jobs = snapshot?.jobs ?? []
        let matchingJobs = jobs.filter { job in
            job.remote == loginHost
                && (job.profile == nil || job.profile == profile || job.projectAlias == displayProfile)
        }
        let isProfilelessProject = !matchingJobs.isEmpty && matchingJobs.allSatisfy { $0.profile == nil }
        let resolvedProfile: String? = isProfilelessProject ? nil : profile
        let resolvedRemote: String? = loginHost.isEmpty ? nil : loginHost
        var args = ["open", "--action", "remote-login"]
            + handoffTarget(job: nil, service: nil, profile: resolvedProfile, remote: resolvedRemote)
        if let projectRoot = matchingJobs.first(where: { !$0.projectRoot.isEmpty })?.projectRoot {
            args += ["--project-root", projectRoot]
        }
        runAction(args)
    }

    /// Copies the validated `hpc-compose` command for `action` to the clipboard.
    func copyCommand(_ action: String, job: JobCardSnapshot, service: String? = nil) {
        runAction(
            ["copy", "--action", action]
                + handoffTarget(job: job, service: service, profile: nil, remote: nil)
        )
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
        if let snap = snapshot {
            scheduleStaleExpiry(for: snap)
            updatePollLoop()
            clockTick &+= 1
            iconInputsChanged?()
        }
    }
}
