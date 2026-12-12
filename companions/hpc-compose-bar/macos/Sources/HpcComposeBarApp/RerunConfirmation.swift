import AppKit
import HpcComposeBarCore

/// The confirmation before a rerun submits a job again. Its layout never
/// depends on the length of the command: the warning is one short constant
/// sentence, the cluster, folder, and files are listed in a fixed-width
/// panel, and the full command scrolls in a box of fixed height. So the
/// alert is always laid out wide, with Cancel (the default for Return and
/// Escape) and Rerun in the same places for every job.
@MainActor
enum RerunConfirmation {
    /// Width of the details panel; wide enough that AppKit always lays the
    /// alert out with its buttons side by side.
    static let panelWidth: CGFloat = 440
    static let commandHeight: CGFloat = 58
    /// The response of the Rerun button (the second button).
    static let rerunResponse = NSApplication.ModalResponse.alertSecondButtonReturn

    static func makeAlert(job: JobCardSnapshot, command: String) -> NSAlert {
        let summary = RerunCommandSummary(command: command)
        let alert = NSAlert()
        alert.alertStyle = .warning
        alert.messageText = "Rerun job \(job.jobId)?"
        alert.informativeText = "This submits the files as they are now, not as they were for the original run."
        alert.accessoryView = detailsPanel(job: job, summary: summary, command: command)
        // The first button answers Return and the one titled Cancel answers
        // Escape, so neither key submits anything.
        let cancel = alert.addButton(withTitle: "Cancel")
        cancel.keyEquivalent = "\r"
        let rerun = alert.addButton(withTitle: "Rerun")
        rerun.keyEquivalent = ""
        rerun.hasDestructiveAction = true
        alert.layout()
        // The command shows from its beginning (`cd …`), wherever layout
        // left the scroll position.
        if let textView = commandView(in: alert.accessoryView) {
            textView.scrollRangeToVisible(NSRange(location: 0, length: 0))
        }
        return alert
    }

    private static func commandView(in view: NSView?) -> NSTextView? {
        guard let view else { return nil }
        if let textView = view as? NSTextView { return textView }
        for subview in view.subviews {
            if let found = commandView(in: subview) { return found }
        }
        return nil
    }

    private static func detailsPanel(job: JobCardSnapshot, summary: RerunCommandSummary, command: String) -> NSView {
        let grid = NSGridView(numberOfColumns: 2, rows: 0)
        grid.rowSpacing = 5
        grid.columnSpacing = 8
        grid.column(at: 0).xPlacement = .trailing
        let valueWidth = panelWidth - 72
        func add(_ label: String, _ value: String, mono: Bool = false) {
            let name = NSTextField(labelWithString: label)
            name.font = .systemFont(ofSize: 11, weight: .semibold)
            name.textColor = .secondaryLabelColor
            let text = NSTextField(wrappingLabelWithString: value)
            text.font = mono ? .monospacedSystemFont(ofSize: 11, weight: .regular) : .systemFont(ofSize: 11.5)
            text.isSelectable = true
            text.preferredMaxLayoutWidth = valueWidth
            text.widthAnchor.constraint(equalToConstant: valueWidth).isActive = true
            grid.addRow(with: [name, text])
        }
        add("Cluster", cluster(job: job, summary: summary))
        if let dir = summary.projectDir { add("Folder", dir, mono: true) }
        let files = summary.displayFiles
        if !files.isEmpty {
            let lines = files.enumerated().map { index, file in
                index == 0 ? "\(file)  (primary)" : "\(file)  (override \(index))"
            }
            add(files.count == 1 ? "File" : "Files", lines.joined(separator: "\n"), mono: true)
        }

        let label = NSTextField(labelWithString: "Command")
        label.font = .systemFont(ofSize: 11, weight: .semibold)
        label.textColor = .secondaryLabelColor
        let scroll = NSScrollView(frame: NSRect(x: 0, y: 0, width: valueWidth, height: commandHeight))
        scroll.hasVerticalScroller = true
        scroll.borderType = .bezelBorder
        scroll.autohidesScrollers = false
        // The usual scrolling text view: as wide as the scroll view, as tall
        // as its text, laid out before it is shown so it opens at `cd …`.
        let content = scroll.contentSize
        let textView = NSTextView(frame: NSRect(origin: .zero, size: content))
        textView.minSize = NSSize(width: 0, height: content.height)
        textView.maxSize = NSSize(width: CGFloat.greatestFiniteMagnitude, height: CGFloat.greatestFiniteMagnitude)
        textView.isVerticallyResizable = true
        textView.isHorizontallyResizable = false
        textView.autoresizingMask = [.width]
        textView.textContainer?.containerSize = NSSize(width: content.width, height: CGFloat.greatestFiniteMagnitude)
        textView.textContainer?.widthTracksTextView = true
        textView.textContainerInset = NSSize(width: 3, height: 3)
        textView.font = .monospacedSystemFont(ofSize: 10.5, weight: .regular)
        textView.string = command
        textView.isEditable = false
        textView.isSelectable = true
        textView.setAccessibilityLabel("Rerun command")
        if let container = textView.textContainer {
            textView.layoutManager?.ensureLayout(for: container)
        }
        textView.sizeToFit()
        scroll.documentView = textView
        textView.scroll(.zero)
        scroll.translatesAutoresizingMaskIntoConstraints = false
        scroll.widthAnchor.constraint(equalToConstant: valueWidth).isActive = true
        scroll.heightAnchor.constraint(equalToConstant: commandHeight).isActive = true
        grid.addRow(with: [label, scroll])
        grid.row(at: grid.numberOfRows - 1).yPlacement = .top

        grid.translatesAutoresizingMaskIntoConstraints = false
        let container = NSView(frame: NSRect(x: 0, y: 0, width: panelWidth, height: 10))
        container.addSubview(grid)
        NSLayoutConstraint.activate([
            grid.leadingAnchor.constraint(equalTo: container.leadingAnchor),
            grid.topAnchor.constraint(equalTo: container.topAnchor),
            container.widthAnchor.constraint(equalToConstant: panelWidth),
        ])
        container.layoutSubtreeIfNeeded()
        container.setFrameSize(NSSize(width: panelWidth, height: grid.fittingSize.height))
        return container
    }

    /// `haicore · login1.example.org`, the login host alone, or `this
    /// machine (local)`: from the command itself, falling back to the card.
    private static func cluster(job: JobCardSnapshot, summary: RerunCommandSummary) -> String {
        if summary.local { return "this machine (local)" }
        let parts = [summary.profile, summary.remote].compactMap { $0 }.filter { !$0.isEmpty }
        return parts.isEmpty ? job.locationLine : parts.joined(separator: " · ")
    }
}

/// The confirmation before asking a running job's supervisor to stop it
/// (`hpc-compose cancel --graceful`) or before withdrawing a queued job
/// (`hpc-compose cancel`), each of which Terminal confirms once more. Laid
/// out like the rerun confirmation: the job, the cluster, and the project
/// in a fixed-width panel, the safe button (bound to Escape, while the
/// destructive button has no key equivalent so Return never stops or
/// withdraws anything) and the change always in the same places.
@MainActor
enum StopConfirmation {
    static let stopResponse = NSApplication.ModalResponse.alertSecondButtonReturn

    /// `withdraw` asks about a queued job instead of a running one.
    static func makeAlert(job: JobCardSnapshot, withdraw: Bool = false) -> NSAlert {
        let alert = NSAlert()
        alert.alertStyle = .warning
        alert.messageText = withdraw ? "Withdraw queued job \(job.jobId)?" : "Request a graceful stop of job \(job.jobId)?"
        alert.informativeText = withdraw
            ? "Takes the job out of the queue before it starts. Terminal asks once more before anything is sent."
            : "Asks the job's supervisor to stop its services and end the job. Terminal asks once more before anything is sent."
        let grid = NSGridView(numberOfColumns: 2, rows: 0)
        grid.rowSpacing = 5
        grid.columnSpacing = 8
        grid.column(at: 0).xPlacement = .trailing
        let valueWidth = RerunConfirmation.panelWidth - 72
        func add(_ label: String, _ value: String, mono: Bool) {
            let name = NSTextField(labelWithString: label)
            name.font = .systemFont(ofSize: 11, weight: .semibold)
            name.textColor = .secondaryLabelColor
            let text = NSTextField(wrappingLabelWithString: value)
            text.font = mono ? .monospacedSystemFont(ofSize: 11, weight: .regular) : .systemFont(ofSize: 11.5)
            text.isSelectable = true
            text.preferredMaxLayoutWidth = valueWidth
            text.widthAnchor.constraint(equalToConstant: valueWidth).isActive = true
            grid.addRow(with: [name, text])
        }
        add("Job", "\(job.displayName) · \(job.jobId)", mono: false)
        add("Cluster", job.locationLine, mono: false)
        if !job.projectRoot.isEmpty { add("Folder", job.projectRoot, mono: true) }
        grid.translatesAutoresizingMaskIntoConstraints = false
        let container = NSView(frame: NSRect(x: 0, y: 0, width: RerunConfirmation.panelWidth, height: 10))
        container.addSubview(grid)
        NSLayoutConstraint.activate([
            grid.leadingAnchor.constraint(equalTo: container.leadingAnchor),
            grid.topAnchor.constraint(equalTo: container.topAnchor),
            container.widthAnchor.constraint(equalToConstant: RerunConfirmation.panelWidth),
        ])
        container.layoutSubtreeIfNeeded()
        container.setFrameSize(NSSize(width: RerunConfirmation.panelWidth, height: grid.fittingSize.height))
        alert.accessoryView = container
        // Bind Escape to the safe button and leave the destructive button
        // unbound, so neither Escape nor Return stops or withdraws the job.
        let keep = alert.addButton(withTitle: withdraw ? "Keep Queued" : "Keep Running")
        keep.keyEquivalent = "\u{1b}"
        let stop = alert.addButton(withTitle: withdraw ? "Withdraw Job" : "Request Stop")
        stop.keyEquivalent = ""
        stop.hasDestructiveAction = true
        alert.layout()
        return alert
    }
}
