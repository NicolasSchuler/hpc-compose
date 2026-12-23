import AppKit
import HpcComposeBarCore
import os
import UserNotifications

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
final class BannerNotifier: NSObject, UNUserNotificationCenterDelegate {
    private enum AuthState {
        case unrequested
        case requesting
        case authorized
        case denied
    }

    /// Called with `JobCardSnapshot.id` (empty for banners about a cluster
    /// session) when the user clicks a banner.
    var onInspect: ((String) -> Void)?
    /// Called with `JobCardSnapshot.id` when the user presses a banner's
    /// button instead of the banner.
    var onDismissAlert: ((String, AlertDismissal) async -> Void)?
    /// Called with `BannerRequest.id` once the notification is accepted by
    /// Notification Center / `osascript`, or when authorization is explicitly denied.
    var onDelivered: ((String) -> Void)?
    /// Called whenever notification authorization transitions to/from `.denied`.
    var onAuthorizationDeniedChanged: ((Bool) -> Void)?

    private let logger = Logger(
        subsystem: "io.github.nicolasschuler.hpc-compose-bar",
        category: "notifications"
    )
    private let native = Bundle.main.bundleURL.pathExtension == "app"
        && Bundle.main.bundleIdentifier != nil
    private var authState: AuthState = .unrequested
    private var authorizationDenied = false
    private var pending: [BannerRequest] = []
    private var inFlightIds: Set<String> = []

    func activate() {
        guard native, authState == .unrequested else { return }
        authState = .requesting
        let center = UNUserNotificationCenter.current()
        center.delegate = self
        center.setNotificationCategories(Set(AlertDismissal.allCases.map { dismissal in
            UNNotificationCategory(
                identifier: dismissal.rawValue,
                actions: [UNNotificationAction(identifier: dismissal.rawValue, title: dismissal.title)],
                intentIdentifiers: []
            )
        }))
        center.getNotificationSettings { [weak self] settings in
            let status = settings.authorizationStatus
            Task { @MainActor in
                self?.handleAuthorizationStatus(status, promptIfNotDetermined: true)
            }
        }
    }

    /// Re-checks `UNAuthorizationStatus` without prompting (for example when
    /// the popover opens after the user adjusted macOS Notification Settings).
    func refreshAuthorizationStatus() {
        guard native, authState != .requesting else { return }
        UNUserNotificationCenter.current().getNotificationSettings { [weak self] settings in
            let status = settings.authorizationStatus
            Task { @MainActor in
                self?.handleAuthorizationStatus(status, promptIfNotDetermined: false)
            }
        }
    }

    /// Posts one banner. A banner about a cluster session carries no card
    /// key, so clicking it only opens the popover, where the cluster's row
    /// offers the sign-in. Only a banner with `sound` plays the notification
    /// sound (urgent alerts).
    func post(_ banner: BannerRequest) {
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
    func removeDeliveredNotifications(forCardKey cardKey: String, matching dismissal: AlertDismissal? = nil) {
        guard !cardKey.isEmpty else { return }
        pending.removeAll { banner in
            banner.cardKey == cardKey && (dismissal != .snooze || banner.dismissal == .snooze)
        }
        guard native else { return }
        UNUserNotificationCenter.current().getDeliveredNotifications { notifications in
            let ids = notifications.compactMap { notification -> String? in
                let content = notification.request.content
                guard (content.userInfo["card_key"] as? String) == cardKey else { return nil }
                if dismissal == .snooze, content.categoryIdentifier != AlertDismissal.snooze.rawValue {
                    return nil
                }
                return notification.request.identifier
            }
            guard !ids.isEmpty else { return }
            Task { @MainActor in
                UNUserNotificationCenter.current().removeDeliveredNotifications(withIdentifiers: ids)
            }
        }
    }

    static func openNotificationSettings() {
        let urls = [
            "x-apple.systempreferences:com.apple.Notifications-Settings.extension",
            "x-apple.systempreferences:com.apple.preference.notifications",
        ].compactMap(URL.init(string:))
        for url in urls {
            if NSWorkspace.shared.open(url) { return }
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
        _ status: UNAuthorizationStatus,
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
            UNUserNotificationCenter.current().requestAuthorization(options: [.alert, .sound]) { [weak self] granted, error in
                let errorMessage = error?.localizedDescription
                Task { @MainActor in
                    self?.handleAuthorizationRequestResult(granted: granted, errorMessage: errorMessage)
                }
            }
        @unknown default:
            authState = .authorized
            updateDenied(false)
            flushPending()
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
        let content = UNMutableNotificationContent()
        content.title = banner.title
        content.body = banner.body
        content.threadIdentifier = banner.thread
        content.userInfo = ["card_key": banner.cardKey]
        if let dismissal = banner.dismissal { content.categoryIdentifier = dismissal.rawValue }
        if banner.sound { content.sound = .default }
        let request = UNNotificationRequest(identifier: banner.id, content: content, trigger: nil)
        let id = banner.id
        UNUserNotificationCenter.current().add(request) { [weak self] error in
            let errorMessage = error?.localizedDescription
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
        let script = banner.sound
            ? "on run argv\ndisplay notification (item 2 of argv) with title (item 1 of argv) sound name \"default\"\nend run"
            : "on run argv\ndisplay notification (item 2 of argv) with title (item 1 of argv)\nend run"
        let args = ["-e", script, "--", banner.title, banner.body]
        let id = banner.id
        Task { @MainActor [weak self] in
            let result = await BarCli.runProcess(
                URL(fileURLWithPath: "/usr/bin/osascript"),
                args,
                timeoutSeconds: 10
            )
            guard let self else { return }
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

    nonisolated func userNotificationCenter(
        _ center: UNUserNotificationCenter,
        willPresent notification: UNNotification,
        withCompletionHandler completionHandler: @escaping (UNNotificationPresentationOptions) -> Void
    ) {
        completionHandler([.banner, .list, .sound])
    }

    nonisolated func userNotificationCenter(
        _ center: UNUserNotificationCenter,
        didReceive response: UNNotificationResponse,
        withCompletionHandler completionHandler: @escaping () -> Void
    ) {
        let key = response.notification.request.content.userInfo["card_key"] as? String
        let action = response.actionIdentifier
        nonisolated(unsafe) let finish = completionHandler
        Task { @MainActor in
            defer { finish() }
            guard let key else { return }
            if let dismissal = AlertDismissal(rawValue: action) {
                await self.onDismissAlert?(key, dismissal)
            } else if action == UNNotificationDefaultActionIdentifier {
                self.onInspect?(key)
            }
        }
    }
}
