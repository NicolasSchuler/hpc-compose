import AppKit
import HpcComposeBarCore
import SwiftUI

@main
struct HpcComposeBarApp: App {
    @NSApplicationDelegateAdaptor(BarAppDelegate.self) private var appDelegate

    var body: some Scene {
        Settings {
            BarSettingsView()
        }
    }
}

/// Owns the `NSStatusItem` (icon, tooltip, hover tracking) and the transient
/// `NSPopover` hosting `PopoverContentView`.
@MainActor
final class BarAppDelegate: NSObject, NSApplicationDelegate, NSPopoverDelegate {
    private var vm: BarViewModel?
    private var statusItem: NSStatusItem?
    private var popover: NSPopover?
    private var hoverTracker: StatusItemHoverTracker?
    private var defaultsObserver: NSObjectProtocol?

    func applicationWillFinishLaunching(_ notification: Notification) {
        // Menu bar agent: no Dock icon even when run unbundled (`swift run`).
        NSApp.setActivationPolicy(.accessory)
    }

    func applicationDidFinishLaunching(_ notification: Notification) {
        if let render = OffscreenRenderRequest(arguments: CommandLine.arguments) {
            exit(render.run())
        }
        let vm = BarViewModel()
        self.vm = vm

        let popover = NSPopover()
        popover.behavior = .transient
        popover.animates = true
        popover.delegate = self
        let host = NSHostingController(rootView: PopoverContentView(vm: vm))
        host.sizingOptions = [.preferredContentSize]
        popover.contentViewController = host
        self.popover = popover

        // Variable length: the icon alone while live, the icon and a short
        // age (`12m`) or `off` while the data about active jobs is not.
        let item = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
        if let button = item.button {
            button.target = self
            button.action = #selector(togglePopover(_:))
            button.setAccessibilityLabel("hpc-compose")
            let tracker = StatusItemHoverTracker { [weak vm] inside in
                vm?.isHoveringStatusIcon = inside
            }
            button.addTrackingArea(NSTrackingArea(
                rect: .zero,
                options: [.mouseEnteredAndExited, .activeAlways, .inVisibleRect],
                owner: tracker,
                userInfo: nil
            ))
            hoverTracker = tracker
        }
        statusItem = item

        vm.iconInputsChanged = { [weak self] in self?.refreshStatusItem() }
        vm.onRequestPopover = { [weak self] in self?.showPopover() }
        defaultsObserver = NotificationCenter.default.addObserver(
            forName: UserDefaults.didChangeNotification,
            object: nil,
            queue: .main
        ) { [weak self] _ in
            MainActor.assumeIsolated {
                self?.vm?.syncSettingsFromDefaults()
                self?.refreshStatusItem()
            }
        }
        vm.start()
        refreshStatusItem()
    }

    @objc private func togglePopover(_ sender: Any?) {
        guard let popover else { return }
        if popover.isShown {
            popover.performClose(sender)
        } else {
            showPopover()
        }
    }

    private func showPopover() {
        guard let popover, let button = statusItem?.button, !popover.isShown else { return }
        NSApp.activate()
        popover.show(relativeTo: button.bounds, of: button, preferredEdge: .minY)
        popover.contentViewController?.view.window?.makeKey()
    }

    func popoverDidShow(_ notification: Notification) {
        vm?.isPopoverShown = true
    }

    func popoverDidClose(_ notification: Notification) {
        vm?.isPopoverShown = false
    }

    /// The menu bar always shows the user's own jobs, also while the popover
    /// shows example data.
    private func refreshStatusItem() {
        guard let vm, let button = statusItem?.button else { return }
        let snapshot = vm.monitoredSnapshot
        let freshness = vm.monitoredFreshness
        let age = vm.monitoredAge
        let petActive = vm.menuBarIconStyle == .pet
        let petState = vm.monitoredPetState
        button.image = MenuBarIconRenderer.render(
            attention: snapshot?.worstAttention ?? .none,
            freshness: freshness,
            pet: petActive,
            blink: vm.blinkFrame,
            pose: vm.isHoveringStatusIcon ? .hoverPerk : (petActive ? petState.primaryPose : .rest)
        )
        let suffix = menuBarSuffix(
            freshness: freshness,
            ageSeconds: age,
            hasActiveJobs: snapshot?.jobs.contains { !$0.terminal } ?? false
        )
        if let suffix {
            button.attributedTitle = NSAttributedString(
                string: suffix,
                attributes: [.font: NSFont.monospacedDigitSystemFont(ofSize: 11, weight: .medium)]
            )
            button.imagePosition = .imageLeading
        } else {
            button.title = ""
            button.imagePosition = .imageOnly
        }
        // Example data written by `poll --demo` is never presented as the
        // user's jobs.
        let baseTooltip = snapshot?.demo == true
            ? "hpc-compose · showing example data from poll --demo · refresh to return to your jobs"
            : vm.fleetGlance(of: snapshot).tooltip(freshness: freshness, lastUpdateAge: age)
        let tooltip = (petActive && snapshot?.demo != true)
            ? "\(baseTooltip) · \(petState.statusNote)"
            : baseTooltip
        button.toolTip = tooltip
        button.setAccessibilityValue(tooltip)
    }
}

/// Owner of the status button's `NSTrackingArea`; reports enter/exit.
final class StatusItemHoverTracker: NSResponder {
    private let onChange: (Bool) -> Void

    init(onChange: @escaping (Bool) -> Void) {
        self.onChange = onChange
        super.init()
    }

    required init?(coder: NSCoder) {
        return nil
    }

    override func mouseEntered(with event: NSEvent) {
        onChange(true)
    }

    override func mouseExited(with event: NSEvent) {
        onChange(false)
    }
}
