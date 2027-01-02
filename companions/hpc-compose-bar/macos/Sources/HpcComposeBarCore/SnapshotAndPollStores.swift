import Foundation
import Observation

/// Focused `@Observable` store owning the monitored snapshot, optional example
/// snapshot, read errors, freshly-ready service highlights, and pet hop cue.
@Observable
@MainActor
public final class SnapshotStore {
    /// The snapshot of the user's own jobs (`snapshot.json`). Polling, banners,
    /// and the menu bar icon follow it even while example data is shown.
    public private(set) var monitoredSnapshot: BarSnapshot?
    /// Example data shown in place of `monitoredSnapshot` until dismissed.
    public var exampleSnapshot: BarSnapshot?
    public var isLoadingExample = false
    /// Why `snapshot.json` could not be read (exists on disk but failed decode).
    public var snapshotReadError: String?
    /// Services that became ready a moment ago (`GoodNews.serviceKey`).
    public private(set) var freshlyReady: Set<String> = []
    /// A job completed and the pet has not hopped for it yet.
    public var hopDue = false
    /// Preview mode only: draw the companion as if hovered.
    public var previewPetHover = false

    @ObservationIgnored
    private let freshlyReadyTasks = KeyedTaskBag()

    public init() {}

    /// What the popover shows: example data while open, else the user's jobs.
    public var snapshot: BarSnapshot? { exampleSnapshot ?? monitoredSnapshot }

    /// Whether the popover currently shows example data (either opened locally
    /// or written to `snapshot.json` by `hpc-compose-bar poll --demo`).
    public var isShowingExample: Bool { exampleSnapshot != nil || monitoredSnapshot?.demo == true }

    /// Whether `snapshot.json` itself holds example data (`poll --demo`).
    public var monitoredIsExample: Bool { monitoredSnapshot?.demo == true }

    /// Applies `snap` as the new monitored snapshot if it changed, returning the
    /// computed `GoodNews` delta (or `nil` if unchanged).
    public func applyMonitored(_ snap: BarSnapshot) -> GoodNews? {
        guard snap != monitoredSnapshot else { return nil }
        let news = GoodNews(from: monitoredSnapshot, to: snap)
        monitoredSnapshot = snap
        return news
    }

    /// Highlights `serviceKeys` for `durationSeconds`, invoking `onExpire` on
    /// `@MainActor` when each service's highlight expires.
    public func markFreshlyReady(
        _ serviceKeys: Set<String>,
        durationSeconds: Int = BarTimings.freshlyReadyGlowSeconds,
        onExpire: @escaping @MainActor (String) -> Void
    ) {
        guard !serviceKeys.isEmpty else { return }
        freshlyReady.formUnion(serviceKeys)
        for key in serviceKeys {
            let task = Task { @MainActor [weak self] in
                try? await Task.sleep(for: .seconds(durationSeconds))
                guard !Task.isCancelled, let self else { return }
                self.freshlyReadyTasks.remove(key: key)
                guard self.freshlyReady.contains(key) else { return }
                onExpire(key)
            }
            freshlyReadyTasks.replace(key: key, task: task)
        }
    }

    public func removeFreshlyReady(_ key: String) {
        freshlyReady.remove(key)
    }

    /// Cancels all freshly-ready fade timers and clears the highlight set.
    public func clearFreshlyReady() {
        freshlyReadyTasks.cancelAll()
        if !freshlyReady.isEmpty { freshlyReady = [] }
    }

    /// Consumes a pending pet celebration hop if motion is allowed and real data is shown.
    public func takeHop(motionAllowed: Bool) -> Bool {
        guard hopDue else { return false }
        hopDue = false
        return motionAllowed && !isShowingExample
    }

    /// Cancels all active freshly-ready highlight timers. Idempotent.
    public func stop() {
        clearFreshlyReady()
    }

    deinit {
        freshlyReadyTasks.cancelAll()
    }
}

/// Focused `@Observable` clock store owning `clockTick` and the single
/// cancellable wakeup scheduled for freshness/staleness/snooze boundaries.
/// Isolating `clockTick` here prevents periodic freshness ticks from
/// invalidating search, toast, or settings views.
@Observable
@MainActor
public final class FreshnessClock {
    public private(set) var clockTick: UInt64 = 0

    @ObservationIgnored
    private let expirySlot = TaskSlot()

    public init() {}

    public func tick() {
        clockTick &+= 1
    }

    /// Arms a single cancellable wakeup for the next freshness, age-label, or
    /// snooze expiry boundary of `snapshot`, cancelling any prior timer.
    public func scheduleNextTick(
        for snapshot: BarSnapshot,
        isInteractive: Bool,
        pollIntervalOverride: UInt64?,
        nowUnix: UInt64 = unixTimestamp(),
        onFire: @escaping @MainActor () -> Void
    ) {
        expirySlot.cancel()
        guard isInteractive else { return }
        guard let delay = snapshot.nextFreshnessTickDelay(
            nowUnix: nowUnix,
            pollIntervalOverride: pollIntervalOverride
        ) else { return }
        let clampedDelay = min(max(1, delay), BarTimings.maxTimerClampSeconds)
        expirySlot.replace(Task { @MainActor [weak self] in
            try? await Task.sleep(for: .seconds(Int64(clampedDelay)))
            guard !Task.isCancelled, let self else { return }
            self.clockTick &+= 1
            onFire()
        })
    }

    /// Cancels any scheduled freshness expiry wakeup. Idempotent.
    public func stop() {
        expirySlot.cancel()
    }

    deinit {
        expirySlot.cancel()
    }
}

/// Thread-safe holder for `SnapshotDirectoryWatcher` instances so they can be
/// cancelled synchronously from both `@MainActor` `stop()` and `nonisolated deinit`.
private final class DirectoryWatcherBag: @unchecked Sendable {
    private let lock = NSLock()
    private var watchers: [String: SnapshotDirectoryWatcher] = [:]

    func sync(
        desired: Set<String>,
        makeWatcher: (String) -> SnapshotDirectoryWatcher
    ) {
        lock.lock()
        var removed: [SnapshotDirectoryWatcher] = []
        for existing in Array(watchers.keys) where !desired.contains(existing) {
            if let watcher = watchers.removeValue(forKey: existing) {
                removed.append(watcher)
            }
        }
        for path in desired where watchers[path] == nil {
            watchers[path] = makeWatcher(path)
        }
        lock.unlock()
        for watcher in removed {
            watcher.cancel()
        }
    }

    func cancelAll() {
        lock.lock()
        let active = Array(watchers.values)
        watchers.removeAll()
        lock.unlock()
        for watcher in active {
            watcher.cancel()
        }
    }

    var watchedPaths: Set<String> {
        lock.lock()
        defer { lock.unlock() }
        return Set(watchers.keys)
    }

    deinit {
        cancelAll()
    }
}

/// Focused `@Observable` store owning background polling state (`isPolling`,
/// `lastError`, `rerunningJobIds`), poll coalescing, background poll wakeups,
/// and local-project FSEvents directory watchers.
@Observable
@MainActor
public final class PollScheduler {
    public private(set) var isPolling = false
    public var lastError: String?
    public var rerunningJobIds: Set<String> = []

    @ObservationIgnored
    public private(set) var lastPollAttempt: Date?
    @ObservationIgnored
    private var coalescer = PollCoalescer()
    @ObservationIgnored
    private let pollLoopSlot = TaskSlot()
    @ObservationIgnored
    private let localWatchDebounceSlot = TaskSlot()
    @ObservationIgnored
    private let localWatchers = DirectoryWatcherBag()

    public init() {}

    /// Watched local project directory paths currently armed with FSEvents.
    public var watchedLocalPaths: Set<String> {
        localWatchers.watchedPaths
    }

    /// Attempts to start a poll run, coalescing concurrent triggers while a poll
    /// is already in flight. Returns `true` if the caller owns the poll loop.
    @discardableResult
    public func beginPoll(manual: Bool) -> Bool {
        guard coalescer.request(manual: manual) else { return false }
        isPolling = true
        pollLoopSlot.cancel()
        return true
    }

    public func recordPollAttempt(_ date: Date = Date()) {
        lastPollAttempt = date
    }

    /// Consumes any coalesced follow-up poll's `manual` flag, or returns `nil`
    /// when no further poll is queued.
    public func consumeNextQueuedManual() -> Bool? {
        coalescer.consumeNextOrFinish()
    }

    /// Marks the active poll loop finished and clears any residual coalescer state.
    public func finishPoll() {
        coalescer.cancelAll()
        isPolling = false
    }

    /// Arms a single cancellable background wakeup after `delaySeconds`.
    public func scheduleBackgroundPoll(
        delaySeconds: TimeInterval?,
        isInteractive: Bool,
        onFire: @escaping @MainActor () async -> Void
    ) {
        pollLoopSlot.cancel()
        guard isInteractive, !isPolling, let delay = delaySeconds else { return }
        let clamped = min(max(1, delay), TimeInterval(BarTimings.maxTimerClampSeconds))
        pollLoopSlot.replace(Task { @MainActor [weak self] in
            try? await Task.sleep(for: .seconds(clamped))
            guard !Task.isCancelled, let self else { return }
            self.pollLoopSlot.cancel()
            await onFire()
        })
    }

    /// Synchronizes FSEvents directory watchers for local projects in `snapshot`.
    public func updateLocalWatchers(
        for snapshot: BarSnapshot,
        isInteractive: Bool,
        directoryExists: (String) -> Bool,
        onChange: @escaping @Sendable () -> Void
    ) {
        guard isInteractive else { return }
        let desired = Set(localProjectWatchPaths(from: snapshot, directoryExists: directoryExists))
        localWatchers.sync(desired: desired) { path in
            SnapshotDirectoryWatcher(directory: URL(fileURLWithPath: path), onChange: onChange)
        }
    }

    /// Schedules a debounced local-project refresh after FSEvents activity.
    public func scheduleLocalWatchRefresh(
        isInteractive: Bool,
        debounceMilliseconds: Int = BarTimings.localWatchDebounceMilliseconds,
        onFire: @escaping @MainActor () async -> Void
    ) {
        guard isInteractive else { return }
        localWatchDebounceSlot.replace(Task { @MainActor [weak self] in
            try? await Task.sleep(for: .milliseconds(debounceMilliseconds))
            guard !Task.isCancelled, let self else { return }
            self.localWatchDebounceSlot.cancel()
            await onFire()
        })
    }

    /// Cancels background poll timers, local watch debounce timers, and all
    /// local FSEvents directory watchers, resetting poll coalescer state.
    /// Safe to call multiple times.
    public func stop() {
        pollLoopSlot.cancel()
        localWatchDebounceSlot.cancel()
        localWatchers.cancelAll()
        coalescer.cancelAll()
        isPolling = false
    }

    deinit {
        pollLoopSlot.cancel()
        localWatchDebounceSlot.cancel()
        localWatchers.cancelAll()
    }
}
