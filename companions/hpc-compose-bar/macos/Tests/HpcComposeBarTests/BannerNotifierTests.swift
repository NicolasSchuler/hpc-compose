import Foundation
import HpcComposeBarCore
import UserNotifications
import XCTest

@MainActor
private final class MockBannerNotificationTransport: BannerNotificationTransport {
    var configuredCategories: [AlertDismissal] = []
    var statusRequests: [(@Sendable (BannerAuthorizationStatus) -> Void)] = []
    var authPromptRequests: [(@Sendable (Bool, String?) -> Void)] = []
    var addedBanners: [(BannerRequest, @Sendable (String?) -> Void)] = []
    var deliveredSnapshots: [DeliveredBannerInfo] = []
    var removedIdentifiers: [[String]] = []
    var osascriptCalls: [[String]] = []
    var osascriptHandler: (([String]) async -> CliResult)?

    func configureCategories(
        _ dismissals: [AlertDismissal],
        delegate: UNUserNotificationCenterDelegate
    ) {
        configuredCategories = dismissals
    }

    func getAuthorizationStatus(_ completion: @escaping @Sendable (BannerAuthorizationStatus) -> Void) {
        statusRequests.append(completion)
    }

    func requestAuthorization(_ completion: @escaping @Sendable (Bool, String?) -> Void) {
        authPromptRequests.append(completion)
    }

    func addNotification(_ banner: BannerRequest, completion: @escaping @Sendable (String?) -> Void) {
        addedBanners.append((banner, completion))
    }

    func getDeliveredNotifications(_ completion: @escaping @Sendable ([DeliveredBannerInfo]) -> Void) {
        completion(deliveredSnapshots)
    }

    func removeDeliveredNotifications(withIdentifiers ids: [String]) {
        removedIdentifiers.append(ids)
    }

    func runOsascript(_ args: [String], timeoutSeconds: TimeInterval) async -> CliResult {
        osascriptCalls.append(args)
        if let handler = osascriptHandler {
            return await handler(args)
        }
        return CliResult(status: 0, stdout: "", stderr: "")
    }
}

@MainActor
final class BannerNotifierTests: XCTestCase {
    private func makeBanner(
        id: String,
        cardKey: String = "haicore|/4242",
        sound: Bool = false,
        dismissal: AlertDismissal? = .snooze
    ) -> BannerRequest {
        BannerRequest(
            id: id,
            title: "Title \(id)",
            body: "Body \(id)",
            thread: "thread-1",
            cardKey: cardKey,
            sound: sound,
            dismissal: dismissal
        )
    }

    private func drainMainActorTasks() async {
        for _ in 0..<6 {
            await Task.yield()
        }
    }

    func testPostBeforeActivateQueuesDeduplicatesAndFlushesOnAuthorization() async {
        let transport = MockBannerNotificationTransport()
        let notifier = BannerNotifier(native: true, transport: transport)
        var delivered: [String] = []
        var deniedChanges: [Bool] = []
        notifier.onDelivered = { delivered.append($0) }
        notifier.onAuthorizationDeniedChanged = { deniedChanges.append($0) }

        let b1 = makeBanner(id: "b1")
        let b2 = makeBanner(id: "b2", sound: true, dismissal: .markSeen)

        notifier.post(b1)
        notifier.post(b1) // duplicate while requesting must be dropped
        notifier.post(b2)

        XCTAssertEqual(transport.configuredCategories, AlertDismissal.allCases)
        XCTAssertEqual(transport.statusRequests.count, 1, "activate() runs only once while requesting")
        XCTAssertTrue(transport.addedBanners.isEmpty)

        transport.statusRequests.removeFirst()(.authorized)
        await drainMainActorTasks()

        XCTAssertEqual(transport.addedBanners.map(\.0.id), ["b1", "b2"])
        XCTAssertTrue(deniedChanges.isEmpty, "authorized from initial state does not toggle denied")

        // Posting an in-flight banner again is ignored until its add completes.
        notifier.post(b1)
        XCTAssertEqual(transport.addedBanners.count, 2)

        // Complete b1 successfully; fail b2 to verify error path refreshes auth without marking delivered.
        transport.addedBanners[0].1(nil)
        transport.addedBanners[1].1("notification daemon unavailable")
        await drainMainActorTasks()

        XCTAssertEqual(delivered, ["b1"])
        XCTAssertEqual(transport.statusRequests.count, 1, "delivery error triggers auth status refresh")
    }

    func testDeniedAuthorizationNotifiesOnceAndMarksQueuedAndFutureBannersDelivered() async {
        let transport = MockBannerNotificationTransport()
        let notifier = BannerNotifier(native: true, transport: transport)
        var delivered: [String] = []
        var deniedChanges: [Bool] = []
        notifier.onDelivered = { delivered.append($0) }
        notifier.onAuthorizationDeniedChanged = { deniedChanges.append($0) }

        notifier.post(makeBanner(id: "queued-1"))
        transport.statusRequests.removeFirst()(.denied)
        await drainMainActorTasks()

        XCTAssertEqual(deniedChanges, [true])
        XCTAssertEqual(delivered, ["queued-1"])
        XCTAssertTrue(transport.addedBanners.isEmpty)

        // Subsequent posts when denied mark delivered immediately without calling Notification Center.
        notifier.post(makeBanner(id: "later-2"))
        XCTAssertEqual(delivered, ["queued-1", "later-2"])
        XCTAssertTrue(transport.addedBanners.isEmpty)

        // User re-enables notifications in System Settings -> refresh flips denied back to false.
        notifier.refreshAuthorizationStatus()
        XCTAssertEqual(transport.statusRequests.count, 1)
        transport.statusRequests.removeFirst()(.provisional)
        await drainMainActorTasks()

        XCTAssertEqual(deniedChanges, [true, false])
        notifier.post(makeBanner(id: "after-reenable"))
        XCTAssertEqual(transport.addedBanners.map(\.0.id), ["after-reenable"])
    }

    func testNotDeterminedPromptsOnActivateButNotOnRefreshAndHandlesErrorAndDenial() async {
        let transport = MockBannerNotificationTransport()
        let notifier = BannerNotifier(native: true, transport: transport)
        var delivered: [String] = []
        var deniedChanges: [Bool] = []
        notifier.onDelivered = { delivered.append($0) }
        notifier.onAuthorizationDeniedChanged = { deniedChanges.append($0) }

        // 1. Prompt fails with system error -> resets to unrequested and clears pending queue.
        notifier.post(makeBanner(id: "err-1"))
        transport.statusRequests.removeFirst()(.notDetermined)
        await drainMainActorTasks()
        XCTAssertEqual(transport.authPromptRequests.count, 1)

        transport.authPromptRequests.removeFirst()(false, "XPC interrupted")
        await drainMainActorTasks()
        XCTAssertTrue(delivered.isEmpty)
        XCTAssertTrue(deniedChanges.isEmpty)

        // 2. Refresh while unrequested must NOT prompt on .notDetermined.
        notifier.refreshAuthorizationStatus()
        XCTAssertEqual(transport.statusRequests.count, 1)
        transport.statusRequests.removeFirst()(.notDetermined)
        await drainMainActorTasks()
        XCTAssertTrue(transport.authPromptRequests.isEmpty)

        // 3. Subsequent activate prompts and user denies -> denied becomes true, queued dropped.
        notifier.post(makeBanner(id: "deny-2"))
        transport.statusRequests.removeFirst()(.notDetermined)
        await drainMainActorTasks()
        XCTAssertEqual(transport.authPromptRequests.count, 1)
        transport.authPromptRequests.removeFirst()(false, nil)
        await drainMainActorTasks()
        XCTAssertEqual(deniedChanges, [true])
        XCTAssertEqual(delivered, ["deny-2"])
    }

    func testNotDeterminedPromptGrantedFlushesPendingQueue() async {
        let transport = MockBannerNotificationTransport()
        let notifier = BannerNotifier(native: true, transport: transport)

        notifier.post(makeBanner(id: "wait-1"))
        transport.statusRequests.removeFirst()(.notDetermined)
        await drainMainActorTasks()
        transport.authPromptRequests.removeFirst()(true, nil)
        await drainMainActorTasks()

        XCTAssertEqual(transport.addedBanners.map(\.0.id), ["wait-1"])
    }

    func testRemoveDeliveredNotificationsPreservesUrgentAlertsOnSnooze() async {
        let transport = MockBannerNotificationTransport()
        transport.deliveredSnapshots = [
            DeliveredBannerInfo(identifier: "del-snooze", cardKey: "haicore|/100", categoryIdentifier: AlertDismissal.snooze.rawValue),
            DeliveredBannerInfo(identifier: "del-urgent", cardKey: "haicore|/100", categoryIdentifier: AlertDismissal.markSeen.rawValue),
            DeliveredBannerInfo(identifier: "del-other", cardKey: "haicore|/200", categoryIdentifier: AlertDismissal.snooze.rawValue),
        ]
        let notifier = BannerNotifier(native: true, transport: transport)

        // Enqueue both a snoozeable and an urgent banner for card 100 before auth resolves.
        notifier.post(makeBanner(id: "pend-snooze", cardKey: "haicore|/100", sound: false, dismissal: .snooze))
        notifier.post(makeBanner(id: "pend-urgent", cardKey: "haicore|/100", sound: true, dismissal: .markSeen))

        // Snooze removal drops only snooze-eligible pending & delivered banners for card 100.
        notifier.removeDeliveredNotifications(forCardKey: "haicore|/100", matching: .snooze)
        await drainMainActorTasks()

        XCTAssertEqual(transport.removedIdentifiers, [["del-snooze"]])

        // Authorize -> only the urgent pending banner remains to be delivered.
        transport.statusRequests.removeFirst()(.authorized)
        await drainMainActorTasks()
        XCTAssertEqual(transport.addedBanners.map(\.0.id), ["pend-urgent"])

        // Unfiltered removal (`matching: nil`) removes both snooze and urgent delivered alerts for card 100.
        notifier.removeDeliveredNotifications(forCardKey: "haicore|/100", matching: nil)
        await drainMainActorTasks()
        XCTAssertEqual(transport.removedIdentifiers.last, ["del-snooze", "del-urgent"])

        // Empty cardKey is a safe no-op.
        let countBefore = transport.removedIdentifiers.count
        notifier.removeDeliveredNotifications(forCardKey: "", matching: nil)
        await drainMainActorTasks()
        XCTAssertEqual(transport.removedIdentifiers.count, countBefore)
    }

    func testUnbundledOsascriptDeliveryUsesParameterizedArgvAndDeduplicatesInFlight() async {
        let transport = MockBannerNotificationTransport()
        var resumeGate: CheckedContinuation<CliResult, Never>?
        transport.osascriptHandler = { _ in
            await withCheckedContinuation { cont in
                resumeGate = cont
            }
        }
        let notifier = BannerNotifier(native: false, transport: transport)
        var delivered: [String] = []
        notifier.onDelivered = { delivered.append($0) }

        let urgent = makeBanner(id: "osa-1", sound: true, dismissal: .markSeen)
        notifier.post(urgent)
        await drainMainActorTasks()

        // Duplicate post while osascript is in flight must be suppressed.
        notifier.post(urgent)
        await drainMainActorTasks()
        XCTAssertEqual(transport.osascriptCalls.count, 1)
        XCTAssertEqual(transport.osascriptCalls[0], BannerNotifier.osascriptArguments(for: urgent))
        XCTAssertTrue(transport.osascriptCalls[0][1].contains("sound name \"default\""))
        XCTAssertEqual(transport.osascriptCalls[0].suffix(3), ["--", urgent.title, urgent.body])

        resumeGate?.resume(returning: CliResult(status: 0, stdout: "", stderr: ""))
        await drainMainActorTasks()
        XCTAssertEqual(delivered, ["osa-1"])

        // Silent banner omits sound name and failed osascript does not mark delivered.
        let silent = makeBanner(id: "osa-2", sound: false, dismissal: .snooze)
        transport.osascriptHandler = { _ in CliResult(status: 1, stdout: "", stderr: "osascript failed") }
        notifier.post(silent)
        await drainMainActorTasks()
        XCTAssertEqual(transport.osascriptCalls.count, 2)
        XCTAssertFalse(transport.osascriptCalls[1][1].contains("sound name"))
        XCTAssertEqual(delivered, ["osa-1"])
    }

    func testHandleNotificationResponseRoutesInspectAndDismissalActions() async {
        let transport = MockBannerNotificationTransport()
        let notifier = BannerNotifier(native: true, transport: transport)
        var inspected: [String] = []
        var dismissed: [(String, AlertDismissal)] = []
        notifier.onInspect = { inspected.append($0) }
        notifier.onDismissAlert = { key, action in dismissed.append((key, action)) }

        await notifier.handleNotificationResponse(
            cardKey: "haicore|/501",
            actionIdentifier: UNNotificationDefaultActionIdentifier
        )
        await notifier.handleNotificationResponse(
            cardKey: "haicore|/501",
            actionIdentifier: AlertDismissal.markSeen.rawValue
        )
        await notifier.handleNotificationResponse(
            cardKey: "haicore|/502",
            actionIdentifier: AlertDismissal.snooze.rawValue
        )
        await notifier.handleNotificationResponse(
            cardKey: nil,
            actionIdentifier: UNNotificationDefaultActionIdentifier
        )
        await notifier.handleNotificationResponse(
            cardKey: "haicore|/503",
            actionIdentifier: "unknown-action"
        )

        XCTAssertEqual(inspected, ["haicore|/501"])
        XCTAssertEqual(dismissed.count, 2)
        XCTAssertEqual(dismissed[0].0, "haicore|/501")
        XCTAssertEqual(dismissed[0].1, .markSeen)
        XCTAssertEqual(dismissed[1].0, "haicore|/502")
        XCTAssertEqual(dismissed[1].1, .snooze)
    }
}
