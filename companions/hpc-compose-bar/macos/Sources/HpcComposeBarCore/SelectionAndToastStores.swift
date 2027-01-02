import Foundation
import Observation

/// Focused `@Observable` store owning popover filter, search query, row/card/
/// array expansion, keyboard selection, and scroll targeting. Isolating these
/// mutations ensures typing in search or expanding a row never broadcasts
/// updates to header, tally, toast, or account views.
@Observable
@MainActor
public final class SelectionState {
    public var filter: JobFilter = .all
    public var searchText = ""
    public var expandedJobIds: Set<String> = []
    /// Jobs of a compact list shown as their full card (`JobCardSnapshot.id`).
    public var openRowIds: Set<String> = []
    /// Arrays whose finished tasks are shown (`ArrayGroup.id`).
    public var expandedArrayIds: Set<String> = []
    /// Failures whose further evidence is shown (`JobCardSnapshot.id`).
    public var evidenceJobIds: Set<String> = []
    /// The job the keyboard acts on (`JobCardSnapshot.id`).
    public var selectedJobId: String?
    /// Whether the accounts list shows every cluster session.
    public var accountsExpanded = false
    public var scrollTargetJobId: String?

    public init() {}

    /// Clears keyboard selection when pointer or Tab navigation takes over.
    public func clearSelection() {
        selectedJobId = nil
    }

    /// Resets transient list presentation state (for example when entering or
    /// leaving example data).
    public func resetPresentation() {
        filter = .all
        searchText = ""
        selectedJobId = nil
        expandedJobIds = []
        openRowIds = []
        expandedArrayIds = []
        evidenceJobIds = []
    }

    /// Opens a compact row into its card, or folds it back and collapses details.
    public func setOpen(_ jobId: String, _ open: Bool) {
        if open {
            openRowIds.insert(jobId)
        } else {
            openRowIds.remove(jobId)
            expandedJobIds.remove(jobId)
        }
    }

    public func toggleDetails(of jobId: String) {
        expandedJobIds.formSymmetricDifference([jobId])
    }

    public func toggleEvidence(of jobId: String) {
        evidenceJobIds.formSymmetricDifference([jobId])
    }

    /// Expands `job` (clearing conflicting filters/search and opening its array
    /// group when needed) and sets it as the scroll target.
    public func reveal(_ job: JobCardSnapshot) {
        if !filter.includes(job) { filter = .all }
        if !jobMatches(job, query: searchText) { searchText = "" }
        if let group = arrayGroupId(of: job) { expandedArrayIds.insert(group) }
        openRowIds.insert(job.id)
        expandedJobIds.insert(job.id)
        scrollTargetJobId = job.id
    }
}

/// Focused `@Observable` store owning unacknowledged in-popover alert toasts
/// and their cancellable auto-dismissal timer.
@Observable
@MainActor
public final class ToastCenter {
    public private(set) var pendingToasts: [AlertToast] = []

    @ObservationIgnored
    public private(set) var acknowledged: [String]
    @ObservationIgnored
    private let maxRememberedKeys: Int
    @ObservationIgnored
    private let autoDismissSlot = TaskSlot()

    public init(acknowledged: [String] = [], maxRememberedKeys: Int = 64) {
        self.acknowledged = acknowledged
        self.maxRememberedKeys = maxRememberedKeys
    }

    /// Active toast to show in the popover (`nil` while viewing example data).
    public func currentToast(isShowingExample: Bool) -> AlertToast? {
        isShowingExample ? nil : pendingToasts.first
    }

    /// Recomputes `pendingToasts` from `snapshot`, returning `true` when the
    /// visible toast queue changed.
    @discardableResult
    public func refresh(from snapshot: BarSnapshot?, isDemo: Bool) -> Bool {
        let pending = buildPendingToasts(
            snapshot: isDemo ? nil : snapshot,
            acknowledged: acknowledged
        )
        guard pending != pendingToasts else { return false }
        pendingToasts = pending
        return true
    }

    /// Records `key` in `acknowledged` (bounded FIFO). Returns `true` if added.
    @discardableResult
    public func acknowledge(_ key: String) -> Bool {
        rememberKey(key, in: &acknowledged, maxCount: maxRememberedKeys)
    }

    /// Arms a cancellable auto-dismissal task for a non-urgent visible toast.
    public func scheduleAutoDismiss(
        isInteractive: Bool,
        isPopoverShown: Bool,
        isShowingExample: Bool,
        delaySeconds: Int = BarTimings.toastAutoDismissSeconds,
        onDismiss: @escaping @MainActor () -> Void
    ) {
        autoDismissSlot.cancel()
        guard isInteractive,
              isPopoverShown,
              let toast = currentToast(isShowingExample: isShowingExample),
              !toast.urgent
        else { return }
        let toastId = toast.id
        autoDismissSlot.replace(Task { @MainActor [weak self] in
            try? await Task.sleep(for: .seconds(delaySeconds))
            guard !Task.isCancelled,
                  let self,
                  self.currentToast(isShowingExample: isShowingExample)?.id == toastId
            else { return }
            onDismiss()
        })
    }

    public func cancelAutoDismiss() {
        autoDismissSlot.cancel()
    }

    /// Cancels any pending toast auto-dismissal timer. Idempotent.
    public func stop() {
        autoDismissSlot.cancel()
    }

    deinit {
        autoDismissSlot.cancel()
    }
}
