import AppKit
import HpcComposeBarCore
import SwiftUI

/// `hpc-compose-bar-app --render-png OUT.png [--snapshot FILE] [--appearance dark|light]
/// [--filter all|active|alerts] [--expand JOB_ID]... [--hover-pet] [--fleet-summary]`
/// renders the popover offscreen at 2x through `NSHostingView` (for docs and
/// visual checks) and exits without touching the menu bar or the network.
@MainActor
struct OffscreenRenderRequest {
    static let usage = """
        usage: hpc-compose-bar-app --render-png OUT.png [--snapshot FILE] [--appearance dark|light]
                                   [--filter all|active|alerts] [--expand JOB_ID]... [--hover-pet] [--fleet-summary]
        """

    var output: URL
    var snapshot: URL?
    var dark = true
    var filter: JobFilter = .all
    var expand: [String] = []
    var hoverPet = false
    var fleetSummary = false

    /// `nil` when the arguments do not ask for a render; exits with usage on
    /// malformed render arguments.
    init?(arguments: [String]) {
        guard let start = arguments.firstIndex(of: "--render-png") else { return nil }
        var output: URL?
        var rest = arguments[start...].makeIterator()
        func value(_ flag: String) -> String {
            guard let next = rest.next(), !next.hasPrefix("--") else {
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
                let raw = value(arg)
                guard let match = JobFilter.allCases.first(where: { $0.rawValue.lowercased() == raw }) else {
                    Self.fail("--filter must be all, active, or alerts")
                }
                filter = match
            case "--expand": expand.append(value(arg))
            case "--hover-pet": hoverPet = true
            case "--fleet-summary": fleetSummary = true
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
        let decoded: BarSnapshot
        do {
            decoded = try JSONDecoder().decode(BarSnapshot.self, from: Data(contentsOf: file))
        } catch {
            fputs("hpc-compose-bar-app: cannot read \(file.path): \(error)\n", stderr)
            return 1
        }
        let vm = BarViewModel(previewSnapshot: decoded)
        vm.filter = filter
        vm.showFleetSummary = fleetSummary
        vm.previewPetHover = hoverPet
        for wanted in expand {
            for job in decoded.jobs where job.jobId == wanted || job.id == wanted {
                vm.expandedJobIds.insert(job.id)
            }
        }

        let root = PopoverContentView(vm: vm)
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
        window.isReleasedWhenClosed = false
        window.contentView = host
        // The job list sizes itself from a measured preference, which needs a
        // few layout passes and run-loop turns to settle.
        for _ in 0..<4 {
            let size = host.fittingSize
            window.setContentSize(size)
            host.frame = NSRect(origin: .zero, size: size)
            host.layoutSubtreeIfNeeded()
            RunLoop.current.run(until: Date().addingTimeInterval(0.15))
        }
        let size = host.bounds.size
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
            fputs("hpc-compose-bar-app: popover has no size to render\n", stderr)
            return 1
        }
        rep.size = size
        host.cacheDisplay(in: host.bounds, to: rep)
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
        print("Rendered the \(Int(size.width))x\(Int(size.height))pt popover at 2x to \(output.path)")
        return 0
    }
}
