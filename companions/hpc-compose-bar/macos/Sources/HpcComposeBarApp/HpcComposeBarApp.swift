import AppKit
import HpcComposeBarCore
import SwiftUI

@main
enum HpcComposeBarMain {
    @MainActor
    static func main() {
        // Handle offscreen PNG rendering before NSApplicationMain / SwiftUI
        // App bootstrap so headless CLI invocations work without an active
        // GUI login session or WindowServer XPC handshake.
        if let render = OffscreenRenderRequest(arguments: CommandLine.arguments) {
            let app = NSApplication.shared
            app.setActivationPolicy(.prohibited)
            exit(render.run())
        }
        HpcComposeBarApp.main()
    }
}

struct HpcComposeBarApp: App {
    @NSApplicationDelegateAdaptor(BarAppDelegate.self) private var appDelegate

    var body: some Scene {
        // The delegate owns the Settings window: SwiftUI cannot open its own
        // from a popover hosted in AppKit. The scene only gives the app a
        // menu, whose Settings item (⌘,) opens the same window.
        Settings { EmptyView() }
            .commands {
                CommandGroup(replacing: .appSettings) {
                    Button("Settings…") { appDelegate.showSettings() }
                        .keyboardShortcut(",", modifiers: .command)
                }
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
    private var settingsWindow: NSWindow?
    private var hoverTracker: StatusItemHoverTracker?
    private var defaultsObserver: NSObjectProtocol?
    private var keyMonitor: Any?

    func applicationWillFinishLaunching(_ notification: Notification) {
        // Menu bar agent: no Dock icon even when run unbundled (`swift run`).
        NSApp.setActivationPolicy(.accessory)
    }

    func applicationDidFinishLaunching(_ notification: Notification) {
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
        vm.onRequestSettings = { [weak self] in self?.showSettings() }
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

    func applicationWillTerminate(_ notification: Notification) {
        if let defaultsObserver {
            NotificationCenter.default.removeObserver(defaultsObserver)
            self.defaultsObserver = nil
        }
        if let keyMonitor {
            NSEvent.removeMonitor(keyMonitor)
            self.keyMonitor = nil
        }
        vm?.stop()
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

    func showSettings() {
        guard let vm else { return }
        popover?.performClose(nil)
        if settingsWindow == nil {
            let window = NSWindow(contentViewController: NSHostingController(rootView: BarSettingsView(vm: vm)))
            window.title = "hpc-compose-bar Settings"
            window.styleMask = [.titled, .closable]
            window.isReleasedWhenClosed = false
            window.center()
            settingsWindow = window
        }
        vm.refreshLaunchAtLogin()
        Task { await vm.loadToolInfo() }
        NSApp.activate()
        settingsWindow?.makeKeyAndOrderFront(nil)
    }

    func popoverDidShow(_ notification: Notification) {
        vm?.isPopoverShown = true
        keyMonitor = keyMonitor ?? NSEvent.addLocalMonitorForEvents(
            matching: [.keyDown, .leftMouseDown, .rightMouseDown]
        ) { [weak self] event in
            let window = event.windowNumber
            if event.type == .leftMouseDown || event.type == .rightMouseDown {
                MainActor.assumeIsolated { self?.handlePointerDown(window: window) }
                return event
            }
            let modifiers = event.modifierFlags.intersection([.command, .option, .control, .shift])
            let key = PopoverKey(
                keyCode: event.keyCode,
                characters: event.charactersIgnoringModifiers,
                command: modifiers.contains(.command),
                otherModifiers: !modifiers.subtracting(.command).isEmpty
            )
            let isTab = event.keyCode == 48
            let consumed = MainActor.assumeIsolated { self?.handle(key, isTab: isTab, window: window) ?? false }
            return consumed ? nil : event
        }
    }

    func popoverDidClose(_ notification: Notification) {
        vm?.isPopoverShown = false
        vm?.clearSelection()
        if let keyMonitor { NSEvent.removeMonitor(keyMonitor) }
        keyMonitor = nil
    }

    private func handlePointerDown(window: Int) {
        guard let vm, let popoverWindow = popover?.contentViewController?.view.window,
              popoverWindow.windowNumber == window
        else { return }
        vm.clearSelection()
    }

    /// Runs a key press on the popover; `false` leaves it to AppKit. Text
    /// being edited or selected keeps every key but Esc; pressing Esc inside a
    /// text field clears any non-empty search text and resigns first responder
    /// so focus leaves `SearchField` before closing the popover.
    private func handle(_ key: PopoverKey?, isTab: Bool, window: Int) -> Bool {
        guard let vm, let popoverWindow = popover?.contentViewController?.view.window,
              popoverWindow.windowNumber == window
        else { return false }
        if isTab { vm.clearSelection() }
        let editingText = popoverWindow.firstResponder is NSText
        if key == .leave, editingText {
            if !vm.searchText.isEmpty {
                vm.searchText = ""
            }
            popoverWindow.makeFirstResponder(nil)
            return true
        }
        guard let key, !editingText else { return false }
        return vm.handle(key)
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
                attributes: [.font: NSFont.monospacedDigitSystemFont(ofSize: DesignTypography.callout, weight: .medium)]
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
