import AppKit
import HpcComposeBarCore
import SwiftUI

/// Coordinator wiring focused `@Observable` state stores (`snapshots`, `clock`,
/// `polling`, `selection`, `toasts`, `settings`) to file watching, CLI polling,
/// notification banners, keyboard navigation, and user actions.
///
/// Because `BarViewModel` does not broadcast via `ObservableObject`, each view
/// observes only the specific store properties it reads (e.g., `clockTick`,
/// `searchText`, `isPolling`, and `pendingToasts` invalidate only their
/// direct consumers).
@MainActor
final class BarViewModel {
    enum Mode {
        /// Menu bar app: watches snapshot.json, polls, and posts the alerts
        /// the ledger released as native banners.
        case interactive
        /// Offscreen rendering of one fixed snapshot without any other I/O.
        case preview
    }

    // MARK: Focused @Observable state stores

    let snapshots: SnapshotStore
    let clock: FreshnessClock
    let polling: PollScheduler
    let selection: SelectionState
    let toasts: ToastCenter
    let settings: AppSettingsStore

    // MARK: Forwarding accessors (preserving granular @Observable property tracking)

    var monitoredSnapshot: BarSnapshot? { snapshots.monitoredSnapshot }
    var exampleSnapshot: BarSnapshot? {
        get { snapshots.exampleSnapshot }
        set { snapshots.exampleSnapshot = newValue }
    }
    var isLoadingExample: Bool {
        get { snapshots.isLoadingExample }
        set { snapshots.isLoadingExample = newValue }
    }
    var snapshotReadError: String? {
        get { snapshots.snapshotReadError }
        set { snapshots.snapshotReadError = newValue }
    }
    var freshlyReady: Set<String> { snapshots.freshlyReady }
    var hopDue: Bool {
        get { snapshots.hopDue }
        set { snapshots.hopDue = newValue }
    }
    var previewPetHover: Bool {
        get { snapshots.previewPetHover }
        set { snapshots.previewPetHover = newValue }
    }
    var snapshot: BarSnapshot? { snapshots.snapshot }
    var isShowingExample: Bool { snapshots.isShowingExample }
    var monitoredIsExample: Bool { snapshots.monitoredIsExample }

    var filter: JobFilter {
        get { selection.filter }
        set { selection.filter = newValue }
    }
    var searchText: String {
        get { selection.searchText }
        set { selection.searchText = newValue }
    }
    var expandedJobIds: Set<String> {
        get { selection.expandedJobIds }
        set { selection.expandedJobIds = newValue }
    }
    var openRowIds: Set<String> {
        get { selection.openRowIds }
        set { selection.openRowIds = newValue }
    }
    var expandedArrayIds: Set<String> {
        get { selection.expandedArrayIds }
        set { selection.expandedArrayIds = newValue }
    }
    var evidenceJobIds: Set<String> {
        get { selection.evidenceJobIds }
        set { selection.evidenceJobIds = newValue }
    }
    var selectedJobId: String? { selection.selectedJobId }
    var accountsExpanded: Bool {
        get { selection.accountsExpanded }
        set { selection.accountsExpanded = newValue }
    }
    var scrollTargetJobId: String? {
        get { selection.scrollTargetJobId }
        set { selection.scrollTargetJobId = newValue }
    }

    var pendingToasts: [AlertToast] { toasts.pendingToasts }
    var toast: AlertToast? { toasts.currentToast(isShowingExample: isShowingExample) }

    var isPolling: Bool { polling.isPolling }
    var rerunningJobIds: Set<String> {
        get { polling.rerunningJobIds }
        set { polling.rerunningJobIds = newValue }
    }
    var lastError: String? {
        get { polling.lastError }
        set { polling.lastError = newValue }
    }

    var isPopoverShown: Bool {
        get { settings.isPopoverShown }
        set {
            let oldValue = settings.isPopoverShown
            settings.isPopoverShown = newValue
            if newValue != oldValue { popoverVisibilityChanged() }
        }
    }
    var motionAllowed: Bool { settings.motionAllowed }
    var notificationsDenied: Bool { settings.notificationsDenied }
    var launchAtLogin: LaunchAtLogin {
        get { settings.launchAtLogin }
        set { settings.launchAtLogin = newValue }
    }
    var toolInfo: ToolInfo {
        get { settings.toolInfo }
        set { settings.toolInfo = newValue }
    }
    var settingsError: String? {
        get { settings.settingsError }
        set { settings.settingsError = newValue }
    }
    var showFleetSummary: Bool {
        get { settings.showFleetSummary }
        set { settings.showFleetSummary = newValue }
    }

    var isHoveringStatusIcon = false {
        didSet { if isHoveringStatusIcon != oldValue { iconInputsChanged?() } }
    }
    private(set) var blinkFrame: PetBlinkFrame? {
        didSet { iconInputsChanged?() }
    }

    /// How many cluster sessions the accounts list shows before it is expanded.
    static let listedSessions = 3
    /// The job list offers a search field from this many jobs on.
    static let searchThreshold = 10

    /// Called whenever the menu bar icon or tooltip may need redrawing.
    var iconInputsChanged: (() -> Void)?
    /// Asks the app delegate to show the popover (banner clicks).
    var onRequestPopover: (() -> Void)?
    /// Asks the app delegate to show the Settings window.
    var onRequestSettings: (() -> Void)?

    let mode: Mode
    let defaults: UserDefaults
    let stateDir: URL
    let confirmationPresenter: any ConfirmationPresenting
    var announced: [String]
    /// See `BarDefaults.knownProjectRoots`.
    var knownProjectRoots: [String: String]
    let notifier: BannerNotifier?

    // Thread-safe resource holders enabling clean teardown in both `stop()` and `nonisolated deinit`.
    private let stateWatcherSlot = WatcherSlot()
    private let observerBag = ObserverBag()
    private let blinkTaskSlot = TaskSlot()
    let exampleLoadTaskSlot = TaskSlot()
    private let manualPollTaskSlot = TaskSlot()
    private var isStarted = false
    private var lastAttention: VisualAttention?
    private var lastBlinkAt = Date.distantPast

    init(confirmationPresenter: any ConfirmationPresenting = AppKitConfirmationPresenter()) {
        mode = .interactive
        defaults = .standard
        stateDir = Self.defaultStateDir()
        self.confirmationPresenter = confirmationPresenter
        let ack = UserDefaults.standard.stringArray(forKey: BarDefaults.acknowledgedTransitions) ?? []
        announced = UserDefaults.standard.stringArray(forKey: BarDefaults.announcedTransitions) ?? []
        knownProjectRoots = UserDefaults.standard.dictionary(forKey: BarDefaults.knownProjectRoots)
            as? [String: String] ?? [:]
        let initialSummary = UserDefaults.standard.object(forKey: BarDefaults.fleetSummary) as? Bool ?? true
        snapshots = SnapshotStore()
        clock = FreshnessClock()
        polling = PollScheduler()
        selection = SelectionState()
        toasts = ToastCenter(acknowledged: ack, maxRememberedKeys: BarDefaults.rememberedKeys)
        settings = AppSettingsStore(
            defaults: .standard,
            persistFleetSummary: true,
            showFleetSummary: initialSummary,
            motionAllowed: true
        )
        notifier = BannerNotifier()
        refreshMotionAllowed()
    }

    /// Offscreen rendering of `previewSnapshot`; `readError` renders the
    /// state of a snapshot.json that exists but cannot be read, and a `nil`
    /// snapshot the state before the first poll.
    init(
        previewSnapshot: BarSnapshot?,
        readError: String? = nil,
        confirmationPresenter: any ConfirmationPresenting = AppKitConfirmationPresenter()
    ) {
        mode = .preview
        // A separate suite keeps renders independent of the user's settings;
        // nothing is written to it unless a toggle is flipped.
        let previewDefaults = UserDefaults(suiteName: "io.github.nicolasschuler.hpc-compose-bar.preview") ?? .standard
        defaults = previewDefaults
        stateDir = URL(fileURLWithPath: NSTemporaryDirectory())
        self.confirmationPresenter = confirmationPresenter
        announced = []
        knownProjectRoots = [:]
        snapshots = SnapshotStore()
        clock = FreshnessClock()
        polling = PollScheduler()
        selection = SelectionState()
        toasts = ToastCenter(acknowledged: [], maxRememberedKeys: BarDefaults.rememberedKeys)
        settings = AppSettingsStore(
            defaults: previewDefaults,
            persistFleetSummary: false,
            showFleetSummary: true,
            motionAllowed: false
        )
        notifier = nil
        if let readError {
            snapshots.snapshotReadError = readError
        }
        if let previewSnapshot { apply(previewSnapshot) }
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
        guard mode == .interactive, !isStarted else { return }
        isStarted = true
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
            self.rememberAnnounced(id)
        }
        notifier?.onAuthorizationDeniedChanged = { [weak self] denied in
            self?.settings.notificationsDenied = denied
        }
        notifier?.activate()
        refreshLaunchAtLogin()
        reloadSnapshot()
        stateWatcherSlot.replace(SnapshotDirectoryWatcher(directory: stateDir) { [weak self] in
            MainActor.assumeIsolated { self?.reloadSnapshot() }
        })
        let motionChanged: @Sendable (Notification) -> Void = { [weak self] _ in
            MainActor.assumeIsolated { self?.refreshMotionAllowed() }
        }
        let workspaceCenter = NSWorkspace.shared.notificationCenter
        observerBag.append(NotificationObserverToken(
            center: workspaceCenter,
            token: workspaceCenter.addObserver(
                forName: NSWorkspace.accessibilityDisplayOptionsDidChangeNotification,
                object: nil,
                queue: .main,
                using: motionChanged
            )
        ))
        let defaultCenter = NotificationCenter.default
        observerBag.append(NotificationObserverToken(
            center: defaultCenter,
            token: defaultCenter.addObserver(
                forName: .NSProcessInfoPowerStateDidChange,
                object: nil,
                queue: .main,
                using: motionChanged
            )
        ))
    }

    /// Cancels all tasks, directory watchers, notification observers, and store
    /// timers cleanly. Safe to call multiple times (idempotent).
    func stop() {
        isStarted = false
        stateWatcherSlot.cancel()
        observerBag.invalidateAll()
        blinkTaskSlot.cancel()
        exampleLoadTaskSlot.cancel()
        manualPollTaskSlot.cancel()
        notifier?.onInspect = nil
        notifier?.onDismissAlert = nil
        notifier?.onDelivered = nil
        notifier?.onAuthorizationDeniedChanged = nil
        snapshots.stop()
        clock.stop()
        polling.stop()
        toasts.stop()
        blinkFrame = nil
    }

    deinit {
        stateWatcherSlot.cancel()
        observerBag.invalidateAll()
        blinkTaskSlot.cancel()
        exampleLoadTaskSlot.cancel()
        manualPollTaskSlot.cancel()
    }

    /// Picks up settings changed elsewhere (the Settings window).
    func syncSettingsFromDefaults() {
        guard mode == .interactive else { return }
        let summary = defaults.object(forKey: BarDefaults.fleetSummary) as? Bool ?? true
        if summary != settings.showFleetSummary { settings.showFleetSummary = summary }
        if !petEnabled { snapshots.hopDue = false }
    }

    /// Preview mode only: show `snapshot` as example data.
    func previewAsExample(_ snapshot: BarSnapshot) {
        guard mode == .preview else { return }
        snapshots.exampleSnapshot = snapshot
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
            polling.lastError = nil
            snapshots.snapshotReadError = nil
            apply(decoded)
        } catch {
            snapshots.snapshotReadError = error.localizedDescription
            // Without an earlier snapshot the empty list already says so.
            if monitoredSnapshot != nil {
                polling.lastError = "snapshot.json could not be read: \(error.localizedDescription)"
            }
        }
    }

    private func apply(_ snap: BarSnapshot) {
        let previousAttention = lastAttention
        guard let news = snapshots.applyMonitored(snap) else { return }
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
            snapshots.hopDue = false
        }
        if !motionAllowed {
            snapshots.clearFreshlyReady()
        }
        show(news, isDemo: snap.demo)
        iconInputsChanged?()
    }

    /// Whether Batch the lynx is enabled in the popover (`BarDefaults.petEnabled`).
    var petEnabled: Bool {
        defaults.object(forKey: BarDefaults.petEnabled) as? Bool ?? true
    }

    /// Ready services glow for two seconds while the popover is open; the hop
    /// waits until it is opened. Neither happens while motion is off or on
    /// example data.
    private func show(_ news: GoodNews, isDemo: Bool) {
        guard motionAllowed, !isDemo else { return }
        if petEnabled, news.jobCompleted {
            snapshots.hopDue = true
        }
        guard isPopoverShown, !news.readyServices.isEmpty else { return }
        snapshots.markFreshlyReady(news.readyServices) { [weak self] key in
            guard let self else { return }
            if self.motionAllowed {
                withAnimation(.easeOut(duration: BarTimings.freshlyReadyFadeDuration)) {
                    self.snapshots.removeFreshlyReady(key)
                }
            } else {
                self.snapshots.removeFreshlyReady(key)
            }
        }
    }

    private func scheduleStaleExpiry(for snap: BarSnapshot) {
        clock.scheduleNextTick(
            for: snap,
            isInteractive: mode == .interactive,
            pollIntervalOverride: effectivePollInterval(for: snap)
        ) { [weak self] in
            guard let self else { return }
            self.iconInputsChanged?()
            if let current = self.monitoredSnapshot, current == snap {
                self.scheduleStaleExpiry(for: current)
            }
        }
    }

    // MARK: Toasts and banners

    func refreshToasts() {
        let update = {
            _ = self.toasts.refresh(from: self.monitoredSnapshot, isDemo: self.monitoredIsExample)
        }
        withAnimation(motionAllowed ? .spring(response: 0.30, dampingFraction: 0.82) : nil, update)
        scheduleToastAutoDismiss()
    }

    private func scheduleToastAutoDismiss() {
        toasts.scheduleAutoDismiss(
            isInteractive: mode == .interactive,
            isPopoverShown: isPopoverShown,
            isShowingExample: isShowingExample
        ) { [weak self] in
            self?.dismissToast()
        }
    }

    func dismissToast() {
        guard let toast else { return }
        for id in toast.memberIds {
            rememberAcknowledged(id)
        }
        refreshToasts()
    }

    func inspectToast() {
        guard let toast else { return }
        for id in toast.memberIds {
            rememberAcknowledged(id)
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

    func inspect(cardKey: String) {
        if isShowingExample, monitoredSnapshot?.jobs.contains(where: { $0.id == cardKey }) == true {
            exitExampleData()
        }
        guard let job = snapshot?.jobs.first(where: { $0.id == cardKey }) else { return }
        selection.reveal(job)
    }

    private func announceNewTransitions(in snap: BarSnapshot) {
        guard mode == .interactive, !snap.demo else { return }
        let banners = snap.bannersToPost(
            announced: announced,
            acknowledged: toasts.acknowledged,
            nowUnix: unixTimestamp(),
            maxAgeSeconds: BarTimings.maxBannerAgeSeconds
        )
        let everyAlertSounds = defaults.object(forKey: BarDefaults.soundForUrgentOnly) as? Bool == false
        for var banner in banners {
            if everyAlertSounds { banner.sound = true }
            if isPopoverShown && !isShowingExample {
                rememberAnnounced(banner.id)
            } else {
                notifier?.post(banner)
            }
        }
    }

    func rememberAcknowledged(_ key: String) {
        guard toasts.acknowledge(key) else { return }
        if mode == .interactive {
            defaults.set(toasts.acknowledged, forKey: BarDefaults.acknowledgedTransitions)
        }
    }

    func rememberAnnounced(_ key: String) {
        guard rememberKey(key, in: &announced, maxCount: BarDefaults.rememberedKeys) else { return }
        if mode == .interactive {
            defaults.set(announced, forKey: BarDefaults.announcedTransitions)
        }
    }

    // MARK: Polling & local project directory watching

    private func updateLocalProjectWatchers(for snap: BarSnapshot) {
        polling.updateLocalWatchers(
            for: snap,
            isInteractive: mode == .interactive,
            directoryExists: { path in
                var isDir: ObjCBool = false
                return FileManager.default.fileExists(atPath: path, isDirectory: &isDir) && isDir.boolValue
            },
            onChange: { [weak self] in
                MainActor.assumeIsolated { self?.scheduleLocalWatchRefresh() }
            }
        )
    }

    private func scheduleLocalWatchRefresh() {
        polling.scheduleLocalWatchRefresh(isInteractive: mode == .interactive) { [weak self] in
            await self?.poll(manual: false)
        }
    }

    func effectivePollInterval(for snap: BarSnapshot?) -> UInt64 {
        effectivePollIntervalSeconds(
            configured: snap?.pollIntervalSeconds,
            lowPowerMode: ProcessInfo.processInfo.isLowPowerModeEnabled
        )
    }

    func secondsUntilNextPoll() -> TimeInterval? {
        secondsUntilNextBackgroundPoll(
            snapshot: monitoredSnapshot,
            nowSeconds: Date().timeIntervalSince1970,
            lastPollAttemptSeconds: polling.lastPollAttempt?.timeIntervalSince1970,
            lowPowerMode: ProcessInfo.processInfo.isLowPowerModeEnabled
        )
    }

    private func updatePollLoop() {
        polling.scheduleBackgroundPoll(
            delaySeconds: secondsUntilNextPoll(),
            isInteractive: mode == .interactive
        ) { [weak self] in
            await self?.poll(manual: false)
        }
    }

    func poll(manual: Bool) async {
        guard mode == .interactive else { return }
        guard polling.beginPoll(manual: manual) else { return }
        defer {
            polling.finishPoll()
            updatePollLoop()
        }
        var currentManual = manual
        while true {
            polling.recordPollAttempt()
            let result = await BarCli.run(
                .poll(manual: currentManual, noDesktopNotify: true),
                timeoutSeconds: BarTimings.pollTimeoutSeconds
            )
            guard !Task.isCancelled else { return }
            if result.succeeded {
                polling.lastError = nil
            }
            reloadSnapshot()
            if let diagnostic = result.diagnostic {
                polling.lastError = "Refresh failed: \(diagnostic)"
            }
            guard let nextManual = polling.consumeNextQueuedManual() else {
                return
            }
            currentManual = nextManual
        }
    }

    func refreshNow() {
        manualPollTaskSlot.replace(Task { @MainActor [weak self] in
            await self?.poll(manual: true)
        })
    }

    private func popoverVisibilityChanged() {
        if isPopoverShown {
            notifier?.refreshAuthorizationStatus()
            let now = unixTimestamp()
            let generated = monitoredSnapshot?.generatedAtUnix ?? 0
            if now.saturatingSub(generated) > BarTimings.popoverOpenPollStaleThresholdSeconds {
                manualPollTaskSlot.replace(Task { @MainActor [weak self] in
                    await self?.poll(manual: false)
                })
            }
        }
        scheduleToastAutoDismiss()
    }

    // MARK: Motion

    private func triggerOneShotBlink() {
        // WCAG 2.2.2 + battery guard: no timers at rest, skipped under Reduce
        // Motion or Low Power Mode, and at most one blink every 10 s.
        guard motionAllowed, Date().timeIntervalSince(lastBlinkAt) >= BarTimings.blinkCooldownSeconds else { return }
        lastBlinkAt = Date()
        blinkTaskSlot.replace(Task { @MainActor [weak self] in
            for frame in [PetBlinkFrame.squashOld, .closedNew, .squashNew] {
                guard !Task.isCancelled, let self, self.motionAllowed else {
                    self?.blinkFrame = nil
                    return
                }
                self.blinkFrame = frame
                try? await Task.sleep(for: .milliseconds(BarTimings.blinkFrameMilliseconds))
            }
            self?.blinkFrame = nil
        })
    }

    private func refreshMotionAllowed() {
        settings.motionAllowed = !NSWorkspace.shared.accessibilityDisplayShouldReduceMotion
            && !ProcessInfo.processInfo.isLowPowerModeEnabled
        if !motionAllowed {
            snapshots.hopDue = false
            snapshots.clearFreshlyReady()
        }
        if let snap = monitoredSnapshot {
            scheduleStaleExpiry(for: snap)
            updatePollLoop()
            clock.tick()
            iconInputsChanged?()
        }
    }
}
