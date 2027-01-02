import Foundation

/// Holds a single `NotificationCenter` observer token and removes it
/// idempotently on `invalidate()` or `deinit`. Safe to call from both
/// `@MainActor` `stop()` methods and `nonisolated deinit`.
public final class NotificationObserverToken: @unchecked Sendable {
    private let lock = NSLock()
    private var center: NotificationCenter?
    private var token: NSObjectProtocol?

    public init(center: NotificationCenter, token: NSObjectProtocol) {
        self.center = center
        self.token = token
    }

    /// Removes the observer from its `NotificationCenter`. Safe to call multiple times.
    public func invalidate() {
        lock.lock()
        let activeCenter = center
        let activeToken = token
        center = nil
        token = nil
        lock.unlock()
        if let activeCenter, let activeToken {
            activeCenter.removeObserver(activeToken)
        }
    }

    deinit {
        invalidate()
    }
}

/// Thread-safe collection of `NotificationObserverToken` instances removed
/// idempotently on `invalidateAll()` or `deinit`.
public final class ObserverBag: @unchecked Sendable {
    private let lock = NSLock()
    private var tokens: [NotificationObserverToken] = []

    public init() {}

    public func append(_ token: NotificationObserverToken) {
        lock.lock()
        tokens.append(token)
        lock.unlock()
    }

    public func invalidateAll() {
        lock.lock()
        let active = tokens
        tokens.removeAll()
        lock.unlock()
        for token in active {
            token.invalidate()
        }
    }

    public var count: Int {
        lock.lock()
        defer { lock.unlock() }
        return tokens.count
    }

    deinit {
        invalidateAll()
    }
}

/// Thread-safe slot owning a single `SnapshotDirectoryWatcher`, cancelling it
/// idempotently on `replace(_:)`, `cancel()`, or `deinit`.
public final class WatcherSlot: @unchecked Sendable {
    private let lock = NSLock()
    private var watcher: SnapshotDirectoryWatcher?

    public init() {}

    public func replace(_ newWatcher: SnapshotDirectoryWatcher?) {
        lock.lock()
        let previous = watcher
        watcher = newWatcher
        lock.unlock()
        previous?.cancel()
    }

    public func cancel() {
        lock.lock()
        let active = watcher
        watcher = nil
        lock.unlock()
        active?.cancel()
    }

    public var isActive: Bool {
        lock.lock()
        defer { lock.unlock() }
        return watcher != nil
    }

    deinit {
        cancel()
    }
}

/// Thread-safe slot owning a single cancellable `Task<Void, Never>`.
/// Replacing the task cancels any previous task; `cancel()` and `deinit`
/// cancel idempotently so `@MainActor` stores can tear down tasks safely from
/// both `stop()` and `nonisolated deinit`.
public final class TaskSlot: @unchecked Sendable {
    private let lock = NSLock()
    private var task: Task<Void, Never>?

    public init() {}

    /// Cancels any existing task and stores `newTask`.
    public func replace(_ newTask: Task<Void, Never>?) {
        lock.lock()
        let previous = task
        task = newTask
        lock.unlock()
        previous?.cancel()
    }

    /// Clears the slot only if it still holds the current task (or unconditionally on cancel).
    public func cancel() {
        lock.lock()
        let active = task
        task = nil
        lock.unlock()
        active?.cancel()
    }

    public var isActive: Bool {
        lock.lock()
        defer { lock.unlock() }
        return task != nil
    }

    deinit {
        cancel()
    }
}

/// Thread-safe keyed registry of cancellable `Task<Void, Never>` instances,
/// cancelling all active tasks idempotently on `cancelAll()` or `deinit`.
public final class KeyedTaskBag: @unchecked Sendable {
    private let lock = NSLock()
    private var tasks: [String: Task<Void, Never>] = [:]

    public init() {}

    /// Replaces any task registered under `key`, cancelling the prior task.
    public func replace(key: String, task: Task<Void, Never>) {
        lock.lock()
        let previous = tasks.updateValue(task, forKey: key)
        lock.unlock()
        previous?.cancel()
    }

    /// Removes the entry for `key` without cancelling it (called when a task finishes).
    public func remove(key: String) {
        lock.lock()
        tasks.removeValue(forKey: key)
        lock.unlock()
    }

    /// Cancels and removes the task registered under `key`, if any.
    public func cancel(key: String) {
        lock.lock()
        let previous = tasks.removeValue(forKey: key)
        lock.unlock()
        previous?.cancel()
    }

    /// Cancels and removes every tracked task. Safe to call multiple times.
    public func cancelAll() {
        lock.lock()
        let active = Array(tasks.values)
        tasks.removeAll()
        lock.unlock()
        for task in active {
            task.cancel()
        }
    }

    public var activeCount: Int {
        lock.lock()
        defer { lock.unlock() }
        return tasks.count
    }

    deinit {
        cancelAll()
    }
}
