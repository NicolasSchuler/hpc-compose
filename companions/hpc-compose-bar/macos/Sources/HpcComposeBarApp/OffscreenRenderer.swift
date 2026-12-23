import AppKit
import HpcComposeBarCore
import SwiftUI

/// `hpc-compose-bar-app --render-png OUT.png [--snapshot FILE] [--appearance dark|light]
/// [--filter needs-you|degraded|healthy|waiting|finished] [--expand JOB_ID]... [--evidence]
/// [--select JOB_ID] [--expand-arrays] [--expand-accounts] [--search TEXT] [--hover-pet] [--no-fleet-summary] [--example-data]
/// [--confirm-rerun COMMAND | --confirm-stop] [--job JOB_ID] [--height POINTS]`
/// renders the popover offscreen at 2x through `NSHostingView` (for docs and
/// visual checks) and exits without touching the menu bar or the network.
/// A snapshot file that does not exist renders the state before the first
/// poll; one that does not decode renders the unreadable-file state.
/// `--confirm-rerun` and `--confirm-stop` render the confirmation alert for
/// `--job` instead and print where its buttons are; `--settings` renders one
/// tab of the Settings window with sample tool paths.
@MainActor
struct OffscreenRenderRequest {
    static let usage = """
        usage: hpc-compose-bar-app --render-png OUT.png [--snapshot FILE] [--appearance dark|light]
                                   [--filter needs-you|degraded|healthy|waiting|finished]
                                   [--expand JOB_ID]... [--evidence] [--select JOB_ID] [--expand-arrays]
                                   [--expand-accounts] [--search TEXT] [--hover-pet] [--no-fleet-summary]
                                   [--example-data] [--confirm-rerun COMMAND | --confirm-stop] [--job JOB_ID] [--height POINTS]
                                   [--settings general|projects|notifications|about]
        """

    var output: URL
    var snapshot: URL?
    var dark = true
    var filter: JobFilter = .all
    var expand: [String] = []
    var expandArrays = false
    var expandAccounts = false
    /// Draw this job as selected with the keyboard.
    var select: String?
    /// Also show the further evidence of expanded failures.
    var evidence = false
    var search = ""
    var hoverPet = false
    var fleetSummary = true
    var exampleData = false
    var confirmRerun: String?
    var confirmStop = false
    var job: String?
    /// The popover's maximum height; taller than the real popover to show a
    /// whole expanded card.
    var height = PopoverLayout.offscreenMaxHeight
    /// Renders this tab of the Settings window instead of the popover.
    var settings: BarSettingsView.Tab?

    /// `nil` when the arguments do not ask for a render; exits with usage on
    /// malformed render arguments.
    init?(arguments: [String]) {
        guard let start = arguments.firstIndex(of: "--render-png") else { return nil }
        var output: URL?
        var rest = arguments[start...].makeIterator()
        func value(_ flag: String) -> String {
            guard let next = rest.next(), flag == "--confirm-rerun" || !next.hasPrefix("--") else {
                Self.fail("\(flag) needs a value")
            }
            return next
        }
        while let arg = rest.next() {
            switch arg {
            case "--render-png": output = URL(fileURLWithPath: value(arg))
            case "--snapshot": snapshot = URL(fileURLWithPath: value(arg))
            case "--appearance":
                switch value(arg) {
                case "dark": dark = true
                case "light": dark = false
                default: Self.fail("--appearance must be dark or light")
                }
            case "--filter":
                guard let bucket = JobTally.Bucket(rawValue: value(arg)) else {
                    Self.fail("--filter must be needs-you, degraded, healthy, waiting, or finished")
                }
                filter = .bucket(bucket)
            case "--expand": expand.append(value(arg))
            case "--expand-arrays": expandArrays = true
            case "--expand-accounts": expandAccounts = true
            case "--select": select = value(arg)
            case "--evidence": evidence = true
            case "--search": search = value(arg)
            case "--hover-pet": hoverPet = true
            case "--fleet-summary": fleetSummary = true
            case "--no-fleet-summary": fleetSummary = false
            case "--example-data": exampleData = true
            case "--confirm-rerun": confirmRerun = value(arg)
            case "--confirm-stop": confirmStop = true
            case "--job": job = value(arg)
            case "--settings":
                guard let tab = BarSettingsView.Tab(rawValue: value(arg)) else {
                    Self.fail("--settings must be general, projects, notifications, or about")
                }
                settings = tab
            case "--height":
                guard let points = Double(value(arg)), points >= 200 else { Self.fail("--height takes points, at least 200") }
                height = CGFloat(points)
            default: Self.fail("unknown argument \(arg)")
            }
        }
        guard let output else { Self.fail("--render-png needs an output path") }
        self.output = output
    }

    private static func fail(_ message: String) -> Never {
        fputs("hpc-compose-bar-app: \(message)\n\(usage)\n", stderr)
        exit(2)
    }

    func run() -> Int32 {
        let file = snapshot ?? BarViewModel.defaultStateDir().appendingPathComponent("snapshot.json")
        var decoded: BarSnapshot?
        var readError: String?
        if FileManager.default.fileExists(atPath: file.path) {
            do {
                decoded = try JSONDecoder().decode(BarSnapshot.self, from: Data(contentsOf: file))
            } catch {
                readError = error.localizedDescription
            }
        }
        NSApp.appearance = NSAppearance(named: dark ? .darkAqua : .aqua)
        if confirmRerun != nil || confirmStop {
            return renderConfirmation(decoded)
        }
        let vm: BarViewModel
        if exampleData, let decoded {
            vm = BarViewModel(previewSnapshot: nil)
            vm.previewAsExample(decoded)
        } else {
            vm = BarViewModel(previewSnapshot: decoded, readError: readError)
        }
        vm.filter = filter
        vm.showFleetSummary = fleetSummary
        vm.previewPetHover = hoverPet
        vm.searchText = search
        vm.accountsExpanded = expandAccounts
        let jobs = decoded?.jobs ?? []
        for wanted in expand {
            for job in jobs where job.jobId == wanted || job.id == wanted {
                vm.openRowIds.insert(job.id)
                vm.expandedJobIds.insert(job.id)
            }
        }
        if evidence { vm.evidenceJobIds = vm.expandedJobIds }
        if let job = jobs.first(where: { $0.jobId == select }) { vm.previewSelection(job) }
        if expandArrays {
            for job in jobs {
                if let group = arrayGroupId(of: job) { vm.expandedArrayIds.insert(group) }
            }
        }

        let content: AnyView
        if let settings {
            vm.previewToolInfo(.preview)
            content = AnyView(BarSettingsView(vm: vm, tab: settings))
        } else {
            content = AnyView(PopoverContentView(vm: vm, maxHeight: height))
        }
        let root = content
            .environment(\.colorScheme, dark ? .dark : .light)
            .defaultAppStorage(vm.defaults)
        let host = NSHostingView(rootView: root)
        host.appearance = NSAppearance(named: dark ? .darkAqua : .aqua)
        let window = NSWindow(
            contentRect: NSRect(x: -20000, y: -20000, width: PopoverLayout.width, height: 300),
            styleMask: [.borderless],
            backing: .buffered,
            defer: false
        )
        window.appearance = host.appearance
        if settings != nil {
            window.isOpaque = true
            host.appearance?.performAsCurrentDrawingAppearance {
                window.backgroundColor = .windowBackgroundColor
            }
            host.wantsLayer = true
            host.appearance?.performAsCurrentDrawingAppearance {
                host.layer?.backgroundColor = NSColor.windowBackgroundColor.cgColor
            }
        }
        window.isReleasedWhenClosed = false
        window.contentView = host
        // The job list sizes itself from measured preferences, which need a
        // few layout passes and run-loop turns to settle.
        for _ in 0..<5 {
            let size = host.fittingSize
            window.setContentSize(size)
            host.frame = NSRect(origin: .zero, size: size)
            host.layoutSubtreeIfNeeded()
            RunLoop.current.run(until: Date().addingTimeInterval(0.15))
        }
        return write(host, what: settings == nil ? "popover" : "settings")
    }

    /// Renders the rerun or stop confirmation for `--job` (or the first job)
    /// and prints its button frames, so their places can be compared.
    private func renderConfirmation(_ decoded: BarSnapshot?) -> Int32 {
        guard let jobs = decoded?.jobs,
              let card = jobs.first(where: { $0.jobId == job || $0.id == job }) ?? (job == nil ? jobs.first : nil)
        else {
            fputs("hpc-compose-bar-app: --confirm-* needs a snapshot with the --job to confirm\n", stderr)
            return 1
        }
        let alert = confirmRerun.map { RerunConfirmation.makeAlert(job: card, command: $0) }
            ?? StopConfirmation.makeAlert(job: card, withdraw: card.lifecycle == .queued)
        alert.window.appearance = NSAppearance(named: dark ? .darkAqua : .aqua)
        alert.layout()
        for button in alert.buttons {
            let frame = button.convert(button.bounds, to: nil)
            print("button \"\(button.title)\" x=\(Int(frame.minX)) y=\(Int(frame.minY)) w=\(Int(frame.width))")
        }
        // Where the command box is scrolled to: `0` is its first line. (The
        // offscreen bitmap does not always draw a clip view at its scroll
        // position, so the number is printed as well.)
        func printScrollOffsets(_ view: NSView) {
            if let scroll = view as? NSScrollView {
                print("command box scrolled to y=\(Int(scroll.contentView.bounds.minY)) of \(Int(scroll.documentView?.frame.height ?? 0))")
            }
            view.subviews.forEach(printScrollOffsets)
        }
        if let accessory = alert.accessoryView { printScrollOffsets(accessory) }
        guard let view = alert.window.contentView else { return 1 }
        view.layoutSubtreeIfNeeded()
        RunLoop.current.run(until: Date().addingTimeInterval(0.1))
        // The alert's material is not drawn offscreen; a window-coloured
        // backing stands in for it, so Dark renders stay legible.
        let backing = NSView(frame: view.bounds)
        backing.appearance = alert.window.appearance
        backing.wantsLayer = true
        alert.window.appearance?.performAsCurrentDrawingAppearance {
            backing.layer?.backgroundColor = NSColor.windowBackgroundColor.cgColor
        }
        view.addSubview(backing, positioned: .below, relativeTo: nil)
        return write(view, what: "confirmation")
    }

    private func write(_ view: NSView, what: String) -> Int32 {
        let size = view.bounds.size
        guard size.width > 0, size.height > 0,
              let rep = NSBitmapImageRep(
                  bitmapDataPlanes: nil,
                  pixelsWide: Int(size.width * 2),
                  pixelsHigh: Int(size.height * 2),
                  bitsPerSample: 8,
                  samplesPerPixel: 4,
                  hasAlpha: true,
                  isPlanar: false,
                  colorSpaceName: .deviceRGB,
                  bytesPerRow: 0,
                  bitsPerPixel: 0
              )
        else {
            fputs("hpc-compose-bar-app: \(what) has no size to render\n", stderr)
            return 1
        }
        rep.size = size
        view.cacheDisplay(in: view.bounds, to: rep)
        guard let png = rep.representation(using: .png, properties: [:]) else {
            fputs("hpc-compose-bar-app: PNG encoding failed\n", stderr)
            return 1
        }
        do {
            try png.write(to: output)
        } catch {
            fputs("hpc-compose-bar-app: cannot write \(output.path): \(error)\n", stderr)
            return 1
        }
        print("Rendered the \(Int(size.width))x\(Int(size.height))pt \(what) at 2x to \(output.path)")
        return 0
    }
}

private extension ToolInfo {
    /// Sample tools and settings: a render runs no process and reads no config.
    static let preview = ToolInfo(
        config: EffectiveConfig(toml: """
            poll_interval_seconds = 30
            [keepalive_policy]
            mode = "while_jobs_active"
            [quiet_hours]
            enabled = true
            start = "22:00"
            end = "07:00"
            """),
        barPath: "/opt/homebrew/bin/hpc-compose-bar",
        barVersion: "0.0.0",
        hpcComposePath: "/opt/homebrew/bin/hpc-compose",
        hpcComposeVersion: "0.0.0"
    )
}
