import AppKit
import HpcComposeBarCore

/// The one layout of every confirmation: the job's facts, the safe button on
/// the right as the default (Return, and Escape), and the change on its left
/// without a key, so no key press changes a job. Keep button titles to about
/// ten characters: AppKit stacks the buttons once a title needs more than
/// 110pt. Only a change that ends a job is styled as destructive.
@MainActor
enum ConfirmationDialog {
    static let panelWidth: CGFloat = 440
    static let valueWidth = panelWidth - 72
    /// The response of the button that changes the job (the second button).
    static let changeResponse = NSApplication.ModalResponse.alertSecondButtonReturn

    static func makeAlert(
        title: String,
        detail: String,
        facts grid: NSGridView,
        keepTitle: String,
        changeTitle: String,
        destructive: Bool
    ) -> NSAlert {
        let alert = NSAlert()
        alert.alertStyle = destructive ? .warning : .informational
        alert.messageText = title
        alert.informativeText = detail
        grid.translatesAutoresizingMaskIntoConstraints = false
        let panel = SafeEscapePanel(frame: NSRect(x: 0, y: 0, width: panelWidth, height: 10))
        panel.addSubview(grid)
        NSLayoutConstraint.activate([
            grid.leadingAnchor.constraint(equalTo: panel.leadingAnchor),
            grid.topAnchor.constraint(equalTo: panel.topAnchor),
            panel.widthAnchor.constraint(equalToConstant: panelWidth),
        ])
        panel.layoutSubtreeIfNeeded()
        panel.setFrameSize(NSSize(width: panelWidth, height: grid.fittingSize.height))
        alert.accessoryView = panel
        let keep = alert.addButton(withTitle: keepTitle)
        keep.keyEquivalent = "\r"
        panel.safeButton = keep
        let change = alert.addButton(withTitle: changeTitle)
        change.keyEquivalent = ""
        change.hasDestructiveAction = destructive
        alert.layout()
        return alert
    }

    static func makeGrid() -> NSGridView {
        let grid = NSGridView(numberOfColumns: 2, rows: 0)
        grid.rowSpacing = 5
        grid.columnSpacing = 8
        grid.column(at: 0).xPlacement = .trailing
        return grid
    }

    static func add(_ label: String, _ value: String, mono: Bool = false, to grid: NSGridView) {
        let text = NSTextField(wrappingLabelWithString: value)
        text.font = mono
            ? .monospacedSystemFont(ofSize: DesignTypography.callout, weight: .regular)
            : .systemFont(ofSize: DesignTypography.subhead)
        text.isSelectable = true
        text.preferredMaxLayoutWidth = valueWidth
        text.widthAnchor.constraint(equalToConstant: valueWidth).isActive = true
        grid.addRow(with: [caption(label), text])
    }

    static func caption(_ label: String) -> NSTextField {
        let name = NSTextField(labelWithString: label)
        name.font = .systemFont(ofSize: DesignTypography.callout, weight: .semibold)
        name.textColor = .secondaryLabelColor
        return name
    }
}

/// Escape presses the safe button. A button has one key, which is Return
/// here, and AppKit adds Escape by itself only to one titled Cancel.
private final class SafeEscapePanel: NSView {
    weak var safeButton: NSButton?

    override func performKeyEquivalent(with event: NSEvent) -> Bool {
        if event.type == .keyDown, event.charactersIgnoringModifiers == "\u{1b}", let safeButton {
            safeButton.performClick(nil)
            return true
        }
        return super.performKeyEquivalent(with: event)
    }
}

/// The confirmation before a rerun submits a job again. Its layout never
/// depends on the length of the command: the cluster, folder, and files are
/// listed in the panel, and the full command scrolls in a box of fixed
/// height.
@MainActor
enum RerunConfirmation {
    static let commandHeight: CGFloat = 58

    static func makeAlert(job: JobCardSnapshot, command: String) -> NSAlert {
        // `hpc-compose up` asks nothing before it submits.
        let alert = ConfirmationDialog.makeAlert(
            title: "Rerun job \(job.jobId)?",
            detail: "Submits the files as they are now, as soon as Terminal opens.",
            facts: facts(job: job, summary: RerunCommandSummary(command: command), command: command),
            keepTitle: "Cancel",
            changeTitle: "Rerun",
            destructive: false
        )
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

    private static func facts(job: JobCardSnapshot, summary: RerunCommandSummary, command: String) -> NSGridView {
        let grid = ConfirmationDialog.makeGrid()
        let valueWidth = ConfirmationDialog.valueWidth
        ConfirmationDialog.add("Cluster", cluster(job: job, summary: summary), to: grid)
        if let dir = summary.projectDir { ConfirmationDialog.add("Folder", dir, mono: true, to: grid) }
        let files = summary.displayFiles
        if !files.isEmpty {
            let lines = files.enumerated().map { index, file in
                index == 0 ? "\(file)  (primary)" : "\(file)  (override \(index))"
            }
            ConfirmationDialog.add(
                files.count == 1 ? "File" : "Files", lines.joined(separator: "\n"), mono: true, to: grid
            )
        }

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
        textView.font = .monospacedSystemFont(ofSize: DesignTypography.footnote, weight: .regular)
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
        grid.addRow(with: [ConfirmationDialog.caption("Command"), scroll])
        grid.row(at: grid.numberOfRows - 1).yPlacement = .top
        return grid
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
/// (`hpc-compose cancel`). `StopPrompt` words it, because only a remote job
/// is confirmed once more in Terminal.
@MainActor
enum StopConfirmation {
    /// `withdraw` asks about a queued job instead of a running one.
    static func makeAlert(job: JobCardSnapshot, withdraw: Bool = false) -> NSAlert {
        let prompt = StopPrompt(job: job, withdraw: withdraw)
        let grid = ConfirmationDialog.makeGrid()
        ConfirmationDialog.add("Name", job.displayName, to: grid)
        ConfirmationDialog.add("Cluster", job.locationLine, to: grid)
        if !job.projectRoot.isEmpty { ConfirmationDialog.add("Folder", job.projectRoot, mono: true, to: grid) }
        return ConfirmationDialog.makeAlert(
            title: prompt.title,
            detail: prompt.detail,
            facts: grid,
            keepTitle: "Keep Job",
            changeTitle: prompt.changeTitle,
            destructive: true
        )
    }
}

/// Modal confirmation seam decoupling `BarViewModel` action flows from direct
/// `NSAlert.runModal()` AppKit calls while preserving exact confirmation UX.
@MainActor
protocol ConfirmationPresenting {
    func confirmRerun(job: JobCardSnapshot, command: String) -> Bool
    func confirmStop(job: JobCardSnapshot, withdraw: Bool) -> Bool
}

@MainActor
struct AppKitConfirmationPresenter: ConfirmationPresenting {
    func confirmRerun(job: JobCardSnapshot, command: String) -> Bool {
        let alert = RerunConfirmation.makeAlert(job: job, command: command)
        NSApp.activate()
        return alert.runModal() == ConfirmationDialog.changeResponse
    }

    func confirmStop(job: JobCardSnapshot, withdraw: Bool) -> Bool {
        let alert = StopConfirmation.makeAlert(job: job, withdraw: withdraw)
        NSApp.activate()
        return alert.runModal() == ConfirmationDialog.changeResponse
    }
}
