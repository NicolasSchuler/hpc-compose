import AppKit
import os
import UserNotifications

/// Normalized notification authorization state decoupled from `UNNotificationSettings`
/// so `BannerNotifier` state transitions can be unit-tested without a `.app` bundle.
public enum BannerAuthorizationStatus: Equatable, Sendable {
    case notDetermined
    case denied
    case authorized
    case provisional

    init(_ status: UNAuthorizationStatus) {
        switch status {
        case .notDetermined: self = .notDetermined
        case .denied: self = .denied
        case .authorized: self = .authorized
        case .provisional: self = .provisional
        @unknown default: self = .authorized
        }
    }
}

/// Snapshot of one notification currently sitting in macOS Notification Center.
public struct DeliveredBannerInfo: Equatable, Sendable {
    public let identifier: String
    public let cardKey: String?
    public let categoryIdentifier: String

    public init(identifier: String, cardKey: String?, categoryIdentifier: String) {
        self.identifier = identifier
        self.cardKey = cardKey
        self.categoryIdentifier = categoryIdentifier
    }
}

/// Minimal concrete I/O seam for macOS Notification Center and `osascript`
/// delivery, injected in unit tests and defaulting to `UNUserNotificationCenter`
/// + `/usr/bin/osascript` in the live app.
@MainActor
public protocol BannerNotificationTransport: AnyObject {
    func configureCategories(
        _ dismissals: [AlertDismissal],
        delegate: UNUserNotificationCenterDelegate
    )
    func getAuthorizationStatus(_ completion: @escaping @Sendable (BannerAuthorizationStatus) -> Void)
    func requestAuthorization(_ completion: @escaping @Sendable (Bool, String?) -> Void)
    func addNotification(_ banner: BannerRequest, completion: @escaping @Sendable (String?) -> Void)
    func getDeliveredNotifications(_ completion: @escaping @Sendable ([DeliveredBannerInfo]) -> Void)
    func removeDeliveredNotifications(withIdentifiers ids: [String])
    func runOsascript(_ args: [String], timeoutSeconds: TimeInterval) async -> CliResult
}

@MainActor
private final class LiveBannerNotificationTransport: BannerNotificationTransport {
    func configureCategories(
        _ dismissals: [AlertDismissal],
        delegate: UNUserNotificationCenterDelegate
    ) {
        let center = UNUserNotificationCenter.current()
        center.delegate = delegate
        center.setNotificationCategories(Set(dismissals.map { dismissal in
            UNNotificationCategory(
                identifier: dismissal.rawValue,
                actions: [UNNotificationAction(identifier: dismissal.rawValue, title: dismissal.title)],
                intentIdentifiers: []
            )
        }))
    }

    func getAuthorizationStatus(_ completion: @escaping @Sendable (BannerAuthorizationStatus) -> Void) {
        UNUserNotificationCenter.current().getNotificationSettings { settings in
            completion(BannerAuthorizationStatus(settings.authorizationStatus))
        }
    }

    func requestAuthorization(_ completion: @escaping @Sendable (Bool, String?) -> Void) {
        UNUserNotificationCenter.current().requestAuthorization(options: [.alert, .sound]) { granted, error in
            completion(granted, error?.localizedDescription)
        }
    }

    func addNotification(_ banner: BannerRequest, completion: @escaping @Sendable (String?) -> Void) {
        let content = UNMutableNotificationContent()
        content.title = banner.title
        content.body = banner.body
        content.threadIdentifier = banner.thread
        content.userInfo = ["card_key": banner.cardKey]
        if let dismissal = banner.dismissal { content.categoryIdentifier = dismissal.rawValue }
        if banner.sound { content.sound = .default }
        let request = UNNotificationRequest(identifier: banner.id, content: content, trigger: nil)
        UNUserNotificationCenter.current().add(request) { error in
            completion(error?.localizedDescription)
        }
    }

    func getDeliveredNotifications(_ completion: @escaping @Sendable ([DeliveredBannerInfo]) -> Void) {
        UNUserNotificationCenter.current().getDeliveredNotifications { notifications in
            let items = notifications.map { notification in
                let content = notification.request.content
                return DeliveredBannerInfo(
                    identifier: notification.request.identifier,
                    cardKey: content.userInfo["card_key"] as? String,
                    categoryIdentifier: content.categoryIdentifier
                )
            }
            completion(items)
        }
    }

    func removeDeliveredNotifications(withIdentifiers ids: [String]) {
        UNUserNotificationCenter.current().removeDeliveredNotifications(withIdentifiers: ids)
    }

    func runOsascript(_ args: [String], timeoutSeconds: TimeInterval) async -> CliResult {
        await BarCli.runProcess(
            URL(fileURLWithPath: "/usr/bin/osascript"),
            args,
            timeoutSeconds: timeoutSeconds
        )
    }
}

/// Posts native banners. It decides nothing itself: the banners are the ones
/// `BarSnapshot.bannersToPost` names, which are the alerts the Rust ledger
/// released to its sinks (`banner_alerts` in `snapshot.json`). Quiet hours,
/// the flap guard, the array rate limit, and held-back delivery therefore
/// apply to banners as to every other alert sink; only a snapshot that does
/// not list released alerts gets banners from its transitions.
///
/// Inside a `.app` bundle it uses `UNUserNotificationCenter` (clicking a job
/// banner opens the popover on that job, a banner about a cluster session
/// opens the popover); unbundled runs (`swift run`) lack a `.app` bundle,
/// which `UNUserNotificationCenter` requires, so they fall back to a
/// parameterized `osascript` argv (never string-built AppleScript).
@MainActor
public final class BannerNotifier: NSObject, UNUserNotificationCenterDelegate {
    private enum AuthState {
        case unrequested
        case requesting
        case authorized
        case denied
    }

    /// Called with `JobCardSnapshot.id` (empty for banners about a cluster
    /// session) when the user clicks a banner.
    public var onInspect: ((String) -> Void)?
    /// Called with `JobCardSnapshot.id` when the user presses a banner's
    /// button instead of the banner.
    public var onDismissAlert: ((String, AlertDismissal) async -> Void)?
    /// Called with `BannerRequest.id` once the notification is accepted by
    /// Notification Center / `osascript`, or when authorization is explicitly denied.
    public var onDelivered: ((String) -> Void)?
    /// Called whenever notification authorization transitions to/from `.denied`.
    public var onAuthorizationDeniedChanged: ((Bool) -> Void)?

    private let logger = Logger(
        subsystem: "io.github.nicolasschuler.hpc-compose-bar",
        category: "notifications"
    )
    private let native: Bool
    private let transport: any BannerNotificationTransport
    private var authState: AuthState = .unrequested
    private var authorizationDenied = false
    private var pending: [BannerRequest] = []
    private var inFlightIds: Set<String> = []

    public convenience override init() {
        let isBundled = Bundle.main.bundleURL.pathExtension == "app"
            && Bundle.main.bundleIdentifier != nil
        self.init(native: isBundled, transport: LiveBannerNotificationTransport())
    }

    public init(native: Bool, transport: any BannerNotificationTransport) {
        self.native = native
        self.transport = transport
        super.init()
    }

    public func activate() {
        guard native, authState == .unrequested else { return }
        authState = .requesting
        transport.configureCategories(AlertDismissal.allCases, delegate: self)
        transport.getAuthorizationStatus { [weak self] status in
            Task { @MainActor in
                self?.handleAuthorizationStatus(status, promptIfNotDetermined: true)
            }
        }
    }

    /// Re-checks `UNAuthorizationStatus` without prompting (for example when
    /// the popover opens after the user adjusted macOS Notification Settings).
    public func refreshAuthorizationStatus() {
        guard native, authState != .requesting else { return }
        transport.getAuthorizationStatus { [weak self] status in
            Task { @MainActor in
                self?.handleAuthorizationStatus(status, promptIfNotDetermined: false)
            }
        }
    }

    /// Posts one banner. A banner about a cluster session carries no card
    /// key, so clicking it only opens the popover, where the cluster's row
    /// offers the sign-in. Only a banner with `sound` plays the notification
    /// sound (urgent alerts).
    public func post(_ banner: BannerRequest) {
        guard !inFlightIds.contains(banner.id) else { return }
        if native {
            switch authState {
            case .unrequested:
                enqueue(banner)
                activate()
            case .requesting:
                enqueue(banner)
            case .authorized:
                deliverNative(banner)
            case .denied:
                onDelivered?(banner.id)
            }
        } else {
            deliverViaOsascript(banner)
        }
    }

    /// Removes delivered (and queued) notifications for a dismissed job card
    /// key. When `dismissal == .snooze`, only snooze-eligible (non-urgent)
    /// notifications are removed so urgent alerts stay visible in Notification
    /// Center.
    public func removeDeliveredNotifications(forCardKey cardKey: String, matching dismissal: AlertDismissal? = nil) {
        guard !cardKey.isEmpty else { return }
        pending.removeAll { banner in
            banner.cardKey == cardKey && (dismissal != .snooze || banner.dismissal == .snooze)
        }
        guard native else { return }
        transport.getDeliveredNotifications { [weak self] notifications in
            let ids = notifications.compactMap { notification -> String? in
                guard notification.cardKey == cardKey else { return nil }
                if dismissal == .snooze, notification.categoryIdentifier != AlertDismissal.snooze.rawValue {
                    return nil
                }
                return notification.identifier
            }
            guard !ids.isEmpty else { return }
            Task { @MainActor [weak self] in
                self?.transport.removeDeliveredNotifications(withIdentifiers: ids)
            }
        }
    }

    public static func openNotificationSettings() {
        let urls = [
            "x-apple.systempreferences:com.apple.Notifications-Settings.extension",
            "x-apple.systempreferences:com.apple.preference.notifications",
        ].compactMap(URL.init(string:))
        for url in urls {
            if NSWorkspace.shared.open(url) { return }
        }
    }

    /// Builds parameterized `/usr/bin/osascript` arguments for unbundled runs
    /// (title and body passed as argv, never interpolated into AppleScript source).
    public static func osascriptArguments(for banner: BannerRequest) -> [String] {
        let script = banner.sound
            ? "on run argv\ndisplay notification (item 2 of argv) with title (item 1 of argv) sound name \"default\"\nend run"
            : "on run argv\ndisplay notification (item 2 of argv) with title (item 1 of argv)\nend run"
        return ["-e", script, "--", banner.title, banner.body]
    }

    /// Routes a user click or action button response to `onInspect` or `onDismissAlert`.
    public func handleNotificationResponse(cardKey: String?, actionIdentifier: String) async {
        guard let cardKey else { return }
        if let dismissal = AlertDismissal(rawValue: actionIdentifier) {
            await onDismissAlert?(cardKey, dismissal)
        } else if actionIdentifier == UNNotificationDefaultActionIdentifier {
            onInspect?(cardKey)
        }
    }

    private func enqueue(_ banner: BannerRequest) {
        guard !pending.contains(where: { $0.id == banner.id }) else { return }
        pending.append(banner)
    }

    private func flushPending() {
        let queued = pending
        pending.removeAll()
        for banner in queued {
            deliverNative(banner)
        }
    }

    private func updateDenied(_ denied: Bool) {
        guard authorizationDenied != denied else { return }
        authorizationDenied = denied
        onAuthorizationDeniedChanged?(denied)
    }

    private func handleAuthorizationStatus(
        _ status: BannerAuthorizationStatus,
        promptIfNotDetermined: Bool
    ) {
        switch status {
        case .authorized, .provisional:
            authState = .authorized
            updateDenied(false)
            flushPending()
        case .denied:
            authState = .denied
            updateDenied(true)
            let dropped = pending
            pending.removeAll()
            for banner in dropped {
                onDelivered?(banner.id)
            }
        case .notDetermined:
            updateDenied(false)
            guard promptIfNotDetermined else {
                authState = .unrequested
                return
            }
            transport.requestAuthorization { [weak self] granted, errorMessage in
                Task { @MainActor in
                    self?.handleAuthorizationRequestResult(granted: granted, errorMessage: errorMessage)
                }
            }
        }
    }

    private func handleAuthorizationRequestResult(granted: Bool, errorMessage: String?) {
        if let errorMessage {
            logger.error("Notification authorization failed: \(errorMessage, privacy: .public)")
            authState = .unrequested
            pending.removeAll()
            return
        }
        if granted {
            authState = .authorized
            updateDenied(false)
            flushPending()
        } else {
            logger.notice("Notification authorization denied by user")
            authState = .denied
            updateDenied(true)
            let dropped = pending
            pending.removeAll()
            for banner in dropped {
                onDelivered?(banner.id)
            }
        }
    }

    private func deliverNative(_ banner: BannerRequest) {
        guard inFlightIds.insert(banner.id).inserted else { return }
        let id = banner.id
        transport.addNotification(banner) { [weak self] errorMessage in
            Task { @MainActor in
                guard let self else { return }
                self.inFlightIds.remove(id)
                if let errorMessage {
                    self.logger.error(
                        "Failed to post notification \(id, privacy: .public): \(errorMessage, privacy: .public)"
                    )
                    self.refreshAuthorizationStatus()
                } else {
                    self.onDelivered?(id)
                }
            }
        }
    }

    private func deliverViaOsascript(_ banner: BannerRequest) {
        guard inFlightIds.insert(banner.id).inserted else { return }
        let args = Self.osascriptArguments(for: banner)
        let id = banner.id
        Task { @MainActor [weak self] in
            guard let self else { return }
            let result = await self.transport.runOsascript(args, timeoutSeconds: BarTimings.actionTimeoutSeconds)
            self.inFlightIds.remove(id)
            if result.succeeded {
                self.onDelivered?(id)
            } else if let diagnostic = result.diagnostic {
                self.logger.error(
                    "osascript notification failed for \(id, privacy: .public): \(diagnostic, privacy: .public)"
                )
            }
        }
    }

    public nonisolated func userNotificationCenter(
        _ center: UNUserNotificationCenter,
        willPresent notification: UNNotification,
        withCompletionHandler completionHandler: @escaping (UNNotificationPresentationOptions) -> Void
    ) {
        completionHandler([.banner, .list, .sound])
    }

    public nonisolated func userNotificationCenter(
        _ center: UNUserNotificationCenter,
        didReceive response: UNNotificationResponse,
        withCompletionHandler completionHandler: @escaping () -> Void
    ) {
        let key = response.notification.request.content.userInfo["card_key"] as? String
        let action = response.actionIdentifier
        nonisolated(unsafe) let finish = completionHandler
        Task { @MainActor in
            defer { finish() }
            await self.handleNotificationResponse(cardKey: key, actionIdentifier: action)
        }
    }
}
