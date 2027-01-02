import Foundation
import HpcComposeBarCore
import Observation
import XCTest

private final class LockedCounter: @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0

    func increment() {
        lock.lock()
        count += 1
        lock.unlock()
    }

    var value: Int {
        lock.lock()
        defer { lock.unlock() }
        return count
    }
}

@MainActor
final class StateStoresAndLifecycleTests: XCTestCase {
    private func decodeSnapshot(
        generatedAt: UInt64 = 1_000,
        pollInterval: UInt64 = 30,
        jobsJSON: String = "",
        transitionsJSON: String = "",
        projectsJSON: String = "",
        demo: Bool = false
    ) throws -> BarSnapshot {
        let json = """
        {
          "schema_version": 1,
          "generated_at_unix": \(generatedAt),
          "poll_interval_seconds": \(pollInterval),
          "worst_attention": "healthy",
          "fleet_freshness": "live",
          "counts": {"action_required": 0, "degraded": 0, "progressing": 0, "healthy": 1,
                     "completed_unseen": 0, "auth_required_clusters": 0},
          "jobs": [\(jobsJSON)],
          "sessions": [],
          "transitions": [\(transitionsJSON)],
          "projects": [\(projectsJSON)],
          "demo": \(demo)
        }
        """
        return try JSONDecoder().decode(BarSnapshot.self, from: Data(json.utf8))
    }

    private func jobJSON(
        id: String,
        name: String = "train",
        state: String = "RUNNING",
        terminal: Bool = false,
        attention: String = "healthy",
        expectedNodes: Int = 1,
        servicesJSON: String = ""
    ) -> String {
        let servicesField = servicesJSON.isEmpty ? "" : ", \"services\": [\(servicesJSON)]"
        return """
        {
          "job_id": "\(id)", "display_name": "\(name)", "project_alias": "proj",
          "project_root": "/tmp/proj", "profile": "haicore",
          "scheduler_state": "\(state)", "terminal": \(terminal),
          "attention": "\(attention)", "freshness": "live", "headline": "ok",
          "observed_nodes": 1, "expected_nodes": \(expectedNodes),
          "supports_allocation_conclusions": true\(servicesField)
        }
        """
    }

    // MARK: @Observable store isolation

    func testObservableStoresIsolateSearchClockPollingAndToastInvalidations() {
        let selection = SelectionState()
        let clock = FreshnessClock()
        let polling = PollScheduler()
        let toasts = ToastCenter()
        let snapshots = SnapshotStore()

        let selectionChanges = LockedCounter()
        let clockChanges = LockedCounter()
        let pollingChanges = LockedCounter()
        let toastsChanges = LockedCounter()
        let snapshotsChanges = LockedCounter()

        withObservationTracking {
            _ = selection.searchText
        } onChange: {
            selectionChanges.increment()
        }
        withObservationTracking {
            _ = clock.clockTick
        } onChange: {
            clockChanges.increment()
        }
        withObservationTracking {
            _ = polling.isPolling
        } onChange: {
            pollingChanges.increment()
        }
        withObservationTracking {
            _ = toasts.pendingToasts
        } onChange: {
            toastsChanges.increment()
        }
        withObservationTracking {
            _ = snapshots.monitoredSnapshot
        } onChange: {
            snapshotsChanges.increment()
        }

        // Mutating searchText only invalidates SelectionState observers.
        selection.searchText = "llama"
        XCTAssertEqual(selectionChanges.value, 1)
        XCTAssertEqual(clockChanges.value, 0)
        XCTAssertEqual(pollingChanges.value, 0)
        XCTAssertEqual(toastsChanges.value, 0)
        XCTAssertEqual(snapshotsChanges.value, 0)

        // Mutating clockTick only invalidates FreshnessClock observers.
        clock.tick()
        XCTAssertEqual(clockChanges.value, 1)
        XCTAssertEqual(pollingChanges.value, 0)
        XCTAssertEqual(toastsChanges.value, 0)
        XCTAssertEqual(snapshotsChanges.value, 0)

        // Mutating polling.isPolling only invalidates PollScheduler observers.
        XCTAssertTrue(polling.beginPoll(manual: false))
        XCTAssertEqual(pollingChanges.value, 1)
        XCTAssertEqual(toastsChanges.value, 0)
        XCTAssertEqual(snapshotsChanges.value, 0)
        polling.finishPoll()
    }

    // MARK: Lifecycle teardown and stop() idempotency

    func testNotificationObserverTokenAndBagRemoveObserversOnInvalidateAndDeinit() {
        let center = NotificationCenter()
        let name = Notification.Name("hpcComposeBar.test.observerTeardown")
        let delivered = LockedCounter()

        let raw = center.addObserver(forName: name, object: nil, queue: nil) { _ in
            delivered.increment()
        }
        let token = NotificationObserverToken(center: center, token: raw)

        center.post(name: name, object: nil)
        XCTAssertEqual(delivered.value, 1)

        // Idempotent invalidation stops further notifications without trapping.
        token.invalidate()
        token.invalidate()
        center.post(name: name, object: nil)
        XCTAssertEqual(delivered.value, 1)

        // ObserverBag removes all observers on deinit even when invalidateAll() is omitted.
        let bagDelivered = LockedCounter()
        do {
            let bag = ObserverBag()
            bag.append(NotificationObserverToken(
                center: center,
                token: center.addObserver(forName: name, object: nil, queue: nil) { _ in
                    bagDelivered.increment()
                }
            ))
            XCTAssertEqual(bag.count, 1)
            center.post(name: name, object: nil)
            XCTAssertEqual(bagDelivered.value, 1)
        }
        center.post(name: name, object: nil)
        XCTAssertEqual(bagDelivered.value, 1, "deallocated ObserverBag must deregister its observers")
    }

    func testTaskSlotAndKeyedTaskBagCancelIdempotentlyAndOnDeinit() async {
        let cancelled = expectation(description: "replaced task cancelled")
        let slot = TaskSlot()
        let first = Task<Void, Never> {
            do {
                try await Task.sleep(for: .seconds(30))
            } catch {
                cancelled.fulfill()
            }
        }
        slot.replace(first)
        XCTAssertTrue(slot.isActive)

        // Calling cancel() twice is idempotent and cancels the running task.
        slot.cancel()
        slot.cancel()
        XCTAssertFalse(slot.isActive)
        await fulfillment(of: [cancelled], timeout: 2.0)

        let bagCancelled = expectation(description: "bag tasks cancelled on deinit")
        bagCancelled.expectedFulfillmentCount = 2
        do {
            let bag = KeyedTaskBag()
            for key in ["a", "b"] {
                bag.replace(key: key, task: Task<Void, Never> {
                    do {
                        try await Task.sleep(for: .seconds(30))
                    } catch {
                        bagCancelled.fulfill()
                    }
                })
            }
            XCTAssertEqual(bag.activeCount, 2)
        }
        await fulfillment(of: [bagCancelled], timeout: 2.0)
    }

    func testStoresStopIsIdempotentAndCancelsTimersAndWatchers() async throws {
        let tempDir = FileManager.default.temporaryDirectory
            .appendingPathComponent("hpc-compose-bar-watch-test-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: tempDir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: tempDir) }

        let watcherSlot = WatcherSlot()
        watcherSlot.replace(SnapshotDirectoryWatcher(directory: tempDir) {})
        XCTAssertTrue(watcherSlot.isActive)
        watcherSlot.cancel()
        watcherSlot.cancel()
        XCTAssertFalse(watcherSlot.isActive)

        let transitionJSON = """
        {"job_id": "42", "display_name": "train", "profile": "haicore",
         "kind": "completed", "summary": "finished", "at_unix": 995, "urgent": false}
        """
        let projectJSON = """
        {"alias": "local", "project_root": "\(tempDir.path)", "state": "live",
         "automatic_polling": true, "watch_paths": ["\(tempDir.path)"]}
        """
        let snap = try decodeSnapshot(
            generatedAt: 1_000,
            pollInterval: 30,
            jobsJSON: jobJSON(id: "42"),
            transitionsJSON: transitionJSON,
            projectsJSON: projectJSON
        )

        let snapshots = SnapshotStore()
        var expiredKey: String?
        snapshots.markFreshlyReady(["haicore|/42|api"], durationSeconds: 60) { key in
            expiredKey = key
        }
        XCTAssertEqual(snapshots.freshlyReady, ["haicore|/42|api"])
        snapshots.stop()
        snapshots.stop()
        XCTAssertTrue(snapshots.freshlyReady.isEmpty)
        XCTAssertNil(expiredKey)

        let toasts = ToastCenter()
        XCTAssertTrue(toasts.refresh(from: snap, isDemo: false))
        XCTAssertEqual(toasts.pendingToasts.count, 1)
        var autoDismissed = false
        toasts.scheduleAutoDismiss(
            isInteractive: true,
            isPopoverShown: true,
            isShowingExample: false,
            delaySeconds: 60
        ) {
            autoDismissed = true
        }
        toasts.stop()
        toasts.stop()
        XCTAssertFalse(autoDismissed)

        let clock = FreshnessClock()
        var clockFired = false
        clock.scheduleNextTick(
            for: snap,
            isInteractive: true,
            pollIntervalOverride: 30,
            nowUnix: 1_000
        ) {
            clockFired = true
        }
        clock.stop()
        clock.stop()
        XCTAssertFalse(clockFired)

        let polling = PollScheduler()
        polling.updateLocalWatchers(
            for: snap,
            isInteractive: true,
            directoryExists: { $0 == tempDir.path },
            onChange: {}
        )
        XCTAssertEqual(polling.watchedLocalPaths, [tempDir.path])
        polling.scheduleBackgroundPoll(delaySeconds: 60, isInteractive: true) {}
        polling.scheduleLocalWatchRefresh(isInteractive: true, debounceMilliseconds: 5_000) {}
        XCTAssertTrue(polling.beginPoll(manual: false))
        XCTAssertTrue(polling.isPolling)
        polling.stop()
        polling.stop()
        XCTAssertFalse(polling.isPolling)
        XCTAssertTrue(polling.watchedLocalPaths.isEmpty)
    }

    // MARK: SelectionState presentation transitions

    func testSelectionStateRevealAndRowFoldingManageExpansionCleanly() throws {
        let selection = SelectionState()
        let snap = try decodeSnapshot(jobsJSON: jobJSON(id: "501_3", name: "sweep", attention: "action_required"))
        let job = try XCTUnwrap(snap.jobs.first)

        selection.filter = .bucket(.healthy)
        selection.searchText = "unrelated"
        selection.reveal(job)

        XCTAssertEqual(selection.filter, .all)
        XCTAssertEqual(selection.searchText, "")
        XCTAssertTrue(selection.openRowIds.contains(job.id))
        XCTAssertTrue(selection.expandedJobIds.contains(job.id))
        XCTAssertTrue(selection.expandedArrayIds.contains("haicore|/501"))
        XCTAssertEqual(selection.scrollTargetJobId, job.id)

        // Folding a compact row collapses its expanded details too.
        selection.setOpen(job.id, false)
        XCTAssertFalse(selection.openRowIds.contains(job.id))
        XCTAssertFalse(selection.expandedJobIds.contains(job.id))

        selection.selectedJobId = job.id
        selection.toggleEvidence(of: job.id)
        selection.resetPresentation()
        XCTAssertNil(selection.selectedJobId)
        XCTAssertTrue(selection.evidenceJobIds.isEmpty)
        XCTAssertTrue(selection.expandedArrayIds.isEmpty)
    }

    // MARK: Force-unwrap edge cases

    func testServiceDependencyOrderHandlesEmptySelfCycleAndMissingDependenciesWithoutTrapping() throws {
        XCTAssertTrue(serviceDependencyOrder([]).isEmpty)

        func makeService(_ name: String, dependsOn: [String]) throws -> ServiceBrief {
            let deps = dependsOn.map { "\"\($0)\"" }.joined(separator: ",")
            let json = "{\"name\": \"\(name)\", \"status\": \"running\", \"depends_on\": [\(deps)]}"
            return try JSONDecoder().decode(ServiceBrief.self, from: Data(json.utf8))
        }

        let services = [
            try makeService("solo", dependsOn: ["solo", "missing"]),
            try makeService("c1", dependsOn: ["c2"]),
            try makeService("c2", dependsOn: ["c3"]),
            try makeService("c3", dependsOn: ["c1"]),
        ]
        let ordered = serviceDependencyOrder(services)
        XCTAssertEqual(ordered.count, 4)
        XCTAssertEqual(Set(ordered.map(\.service.name)), ["solo", "c1", "c2", "c3"])
        XCTAssertEqual(ordered.first?.service.name, "solo")
        XCTAssertEqual(ordered.first?.depth, 0)
    }

    func testCompactStatusHandlesZeroOneAndMultipleServiceNodesWithoutForceUnwrap() throws {
        let noNode = try JSONDecoder().decode(
            JobCardSnapshot.self,
            from: Data(jobJSON(id: "1", servicesJSON: "{\"name\": \"api\", \"status\": \"running\"}").utf8)
        )
        XCTAssertEqual(noNode.compactStatus, "running")

        let oneNode = try JSONDecoder().decode(
            JobCardSnapshot.self,
            from: Data(jobJSON(
                id: "2",
                servicesJSON: "{\"name\": \"a\", \"status\": \"running\", \"node\": \"gpu-01\"}, {\"name\": \"b\", \"status\": \"running\", \"node\": \"gpu-01\"}"
            ).utf8)
        )
        XCTAssertEqual(oneNode.compactStatus, "gpu-01")

        let twoNodesSingleExpected = try JSONDecoder().decode(
            JobCardSnapshot.self,
            from: Data(jobJSON(
                id: "3",
                expectedNodes: 1,
                servicesJSON: "{\"name\": \"a\", \"status\": \"running\", \"node\": \"gpu-01\"}, {\"name\": \"b\", \"status\": \"running\", \"node\": \"gpu-02\"}"
            ).utf8)
        )
        XCTAssertEqual(twoNodesSingleExpected.compactStatus, "running")

        let multiExpected = try JSONDecoder().decode(
            JobCardSnapshot.self,
            from: Data(jobJSON(id: "4", expectedNodes: 4).utf8)
        )
        XCTAssertEqual(multiExpected.compactStatus, "4 nodes")
    }

    func testSparklineRunsSegmentsEmptyGapsAndSingletonsSafely() {
        XCTAssertTrue(sparklineRuns(in: []).isEmpty)
        XCTAssertTrue(sparklineRuns(in: [nil, nil, nil]).isEmpty)

        let single = sparklineRuns(in: [nil, 42, nil])
        XCTAssertEqual(single.count, 1)
        XCTAssertEqual(single[0].count, 1)
        XCTAssertEqual(single[0].first, SparklineRun.Sample(index: 1, value: 42))
        XCTAssertEqual(single[0].last, SparklineRun.Sample(index: 1, value: 42))

        let segmented = sparklineRuns(in: [nil, 10, 20, nil, nil, 80, nil, 90, 95, 100])
        XCTAssertEqual(segmented.count, 3)
        XCTAssertEqual(segmented[0].first, SparklineRun.Sample(index: 1, value: 10))
        XCTAssertEqual(segmented[0].last, SparklineRun.Sample(index: 2, value: 20))
        XCTAssertEqual(segmented[1].count, 1)
        XCTAssertEqual(segmented[1].first, SparklineRun.Sample(index: 5, value: 80))
        XCTAssertEqual(segmented[2].first, SparklineRun.Sample(index: 7, value: 90))
        XCTAssertEqual(segmented[2].last, SparklineRun.Sample(index: 9, value: 100))
    }

    // MARK: Centralized design tokens & timing invariants

    func testDesignTokensAndTimingsMaintainConsistentScales() {
        let fontScale: [CGFloat] = [
            DesignTypography.microGlyph,
            DesignTypography.caption,
            DesignTypography.footnote,
            DesignTypography.callout,
            DesignTypography.subhead,
            DesignTypography.body,
            DesignTypography.emptyTitle,
            DesignTypography.cardTitle,
            DesignTypography.popoverTitle,
            DesignTypography.tallyValue,
            DesignTypography.emptySymbol,
        ]
        XCTAssertEqual(fontScale, fontScale.sorted())
        XCTAssertTrue(fontScale.allSatisfy { $0 > 0 })

        let radiiScale: [CGFloat] = [
            DesignRadii.nodeCell,
            DesignRadii.badge,
            DesignRadii.control,
            DesignRadii.searchField,
            DesignRadii.row,
            DesignRadii.insetSection,
            DesignRadii.card,
            DesignRadii.arrayGroup,
        ]
        XCTAssertEqual(radiiScale, radiiScale.sorted())
        XCTAssertTrue(radiiScale.allSatisfy { $0 > 0 })

        XCTAssertGreaterThan(BarTimings.pollTimeoutSeconds, 35, "Swift poll kill timeout must exceed Rust 35s budget")
        XCTAssertGreaterThan(BarTimings.lowPowerPollIntervalSeconds, BarTimings.defaultPollIntervalSeconds)
        XCTAssertGreaterThan(BarTimings.toastAutoDismissSeconds, 0)
        XCTAssertGreaterThan(BarTimings.localWatchDebounceMilliseconds, 0)
    }
}
