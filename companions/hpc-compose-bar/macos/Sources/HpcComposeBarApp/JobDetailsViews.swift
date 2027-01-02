import AppKit
import HpcComposeBarCore
import SwiftUI

// MARK: Failure details

struct WhatHappenedGrid: View {
    let job: JobCardSnapshot
    let postMortem: PostMortemSnapshot
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            Text("WHAT HAPPENED")
                .font(.system(size: DesignTypography.caption, weight: .semibold))
                .kerning(0.7)
                .foregroundStyle(pal.textSecondary)
            Grid(alignment: .leadingFirstTextBaseline, horizontalSpacing: 12, verticalSpacing: 7) {
                if let first = job.firstFailure {
                    row("First failure") {
                        Text(breakingBetweenClauses(firstFailureText(first)))
                    }
                } else {
                    row("State") {
                        Text(breakingBetweenClauses(postMortem.plainOutcome))
                    }
                }
                if let evidence = postMortem.likelyCause {
                    row("Evidence") {
                        Text(evidence)
                            .font(.system(size: DesignTypography.callout, design: .monospaced))
                    }
                }
                // Records that contradict each other put the rest in doubt.
                if let check = postMortem.recordsCheck, !check.hasPrefix("OK") {
                    row("Records check") { Text(check) }
                }
                if postMortem.fix != job.suggestedRemedy,
                   let next = postMortem.resolvedNextCommand(for: job)
                {
                    row("Next") {
                        ViewThatFits(in: .horizontal) {
                            HStack(alignment: .firstTextBaseline, spacing: 6) {
                                nextCommandText(next)
                                copyNextButton()
                            }
                            VStack(alignment: .leading, spacing: 4) {
                                nextCommandText(next)
                                copyNextButton()
                            }
                        }
                    }
                }
            }
            if hasMore {
                Button { vm.toggleEvidence(of: job) } label: {
                    HStack(spacing: 5) {
                        Image(systemName: "chevron.right")
                            .font(.system(size: DesignTypography.caption, weight: .bold))
                            .rotationEffect(.degrees(showsMore ? 90 : 0))
                        Text("More evidence")
                            .font(.system(size: DesignTypography.footnote, weight: .medium))
                        Spacer(minLength: 0)
                    }
                    .foregroundStyle(pal.textSecondary)
                    .clickTarget()
                }
                .buttonStyle(.plain)
                .accessibilityValue(showsMore ? "expanded" : "collapsed")
                .padding(.vertical, -4)
                if showsMore { evidence }
            }
        }
        .padding(12)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(RoundedRectangle(cornerRadius: DesignRadii.insetSection, style: .continuous).fill(pal.surfaceInset))
    }

    private var showsMore: Bool { vm.evidenceJobIds.contains(job.id) }

    private var hasMore: Bool {
        !postMortem.eventChain.isEmpty || !postMortem.timeline.isEmpty || job.triggerText != nil
            || postMortem.phaseAtFailure != nil || postMortem.recordsCheck?.hasPrefix("OK") == true
    }

    /// The facts that rarely change what to do next.
    private var evidence: some View {
        Grid(alignment: .leadingFirstTextBaseline, horizontalSpacing: 12, verticalSpacing: 7) {
            if !postMortem.eventChain.isEmpty {
                row("Event chain") {
                    EventChainLines(lines: Array(postMortem.eventChain.suffix(5)), pal: pal)
                }
            } else if !postMortem.timeline.isEmpty {
                row("Event chain") {
                    EventChain(rows: postMortem.timeline, pal: pal)
                }
            }
            if let phase = postMortem.phaseAtFailure {
                row("Phase") { Text(phase) }
            }
            if let trigger = job.triggerText {
                row("Trigger") { Text(trigger) }
            }
            if let check = postMortem.recordsCheck, check.hasPrefix("OK") {
                row("Records check") { Text(check) }
            }
        }
    }

    private func row<Content: View>(
        _ label: String,
        @ViewBuilder content: () -> Content
    ) -> some View {
        GridRow {
            // Secondary, not muted: muted text on the inset surface falls
            // below 4.5:1 in Light mode.
            Text(label)
                .font(.system(size: DesignTypography.footnote, weight: .medium))
                .foregroundStyle(pal.textSecondary)
                .gridColumnAlignment(.leading)
            content()
                .font(.system(size: DesignTypography.subhead))
                .monospacedDigit()
                .foregroundStyle(pal.textPrimary)
                .fixedSize(horizontal: false, vertical: true)
                .textSelection(.enabled)
        }
    }

    private func nextCommandText(_ next: String) -> some View {
        Text(next.replacingOccurrences(of: "-", with: "\u{2011}"))
            .font(.system(size: DesignTypography.footnote, design: .monospaced))
            .foregroundStyle(pal.textPrimary)
            .textSelection(.disabled)
            .accessibilityLabel(next)
    }

    private func copyNextButton() -> some View {
        Button {
            vm.copyNextCommand(postMortem, job: job)
        } label: {
            Image(systemName: "doc.on.doc")
                .font(.system(size: DesignTypography.callout))
                .clickTarget()
        }
        .buttonStyle(.borderless)
        .padding(.vertical, -8)
        .padding(.leading, -8)
        .disabled(vm.isShowingExample)
        .help(vm.isShowingExample ? "Example data: actions are off" : "Copy the command for this job")
        .accessibilityLabel("Copy next command")
    }

    private func firstFailureText(_ row: PostMortemEventRow) -> String {
        var parts = [row.node.map { "\(row.service) on \($0)" } ?? row.service]
        if let code = row.exitCode { parts.append(formatExitStatus(code)) }
        if row.tsUnix > 0 { parts.append(clockTime(row.tsUnix)) }
        return parts.joined(separator: " · ")
    }
}

/// hpc-compose's pre-formatted supervisor events, newest last.
struct EventChainLines: View {
    let lines: [String]
    let pal: DesignPalette

    var body: some View {
        VStack(alignment: .leading, spacing: 3) {
            ForEach(Array(lines.enumerated()), id: \.offset) { _, line in
                Text(line)
                    .font(.system(size: DesignTypography.footnote, design: .monospaced))
                    .foregroundStyle(pal.textSecondary)
            }
        }
    }
}

struct EventChain: View {
    let rows: [PostMortemEventRow]
    let pal: DesignPalette

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            ForEach(rows.prefix(5)) { row in
                VStack(alignment: .leading, spacing: 1) {
                    HStack(alignment: .firstTextBaseline, spacing: 6) {
                        Circle()
                            .fill(row.collateral ? Color.clear : pal.actionFill)
                            .overlay(Circle().strokeBorder(row.collateral ? pal.textSecondary : Color.clear, lineWidth: 1))
                            .frame(width: 6, height: 6)
                        Text(row.service)
                            .font(.system(size: DesignTypography.callout, weight: row.collateral ? .regular : .semibold, design: .monospaced))
                            .foregroundStyle(row.collateral ? pal.textSecondary : pal.textPrimary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                        Spacer(minLength: 4)
                        if row.tsUnix > 0 {
                            Text(clockTime(row.tsUnix))
                                .font(.system(size: DesignTypography.caption, design: .monospaced))
                                .foregroundStyle(pal.textSecondary)
                                .fixedSize()
                        }
                    }
                    let detail = detail(row)
                    if !detail.isEmpty {
                        Text(detail)
                            .font(.system(size: DesignTypography.footnote))
                            .monospacedDigit()
                            .foregroundStyle(row.collateral ? pal.textSecondary : pal.actionLabel)
                            .padding(.leading, 12)
                    }
                }
                .accessibilityElement(children: .combine)
            }
        }
    }

    private func detail(_ row: PostMortemEventRow) -> String {
        [row.exitCode.map(formatExitStatus), row.stopReason]
            .compactMap { $0 }
            .joined(separator: " · ")
    }
}

// MARK: Services

struct ServicesList: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let entries = serviceDependencyOrder(job.serviceRows)
        VStack(alignment: .leading, spacing: 0) {
            ForEach(Array(entries.enumerated()), id: \.element.service.id) { index, entry in
                ServiceRow(job: job, freshness: freshness, entry: entry, vm: vm, pal: pal)
                if index < entries.count - 1 {
                    Rectangle()
                        .fill(pal.borderHairline.opacity(0.6))
                        .frame(height: 1)
                        .padding(.leading, 10)
                }
            }
        }
        .padding(.vertical, 3)
        .background(RoundedRectangle(cornerRadius: DesignRadii.insetSection, style: .continuous).fill(pal.surfaceInset))
    }
}

/// One service: its state, name, readiness, and facts, which stay in place
/// whatever the pointer does; the service's actions sit behind one `⋯` menu
/// at the end of the row (also in the context menu and as accessibility
/// actions).
struct ServiceRow: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let entry: ServiceTreeEntry
    let vm: BarViewModel
    let pal: DesignPalette

    /// Which trailing facts a row shows. They give way in this order before
    /// the service name is cut below `nameFloor` characters.
    enum Facts {
        case all
        case withoutGpuCount
        case withoutGpuCountAndNode
    }

    /// How much of the service name a row keeps room for.
    enum NameRoom {
        /// The whole name.
        case whole
        /// `nameFloor` characters at least; the name takes what is left.
        case floor
        /// `nameFloor` characters exactly, so that a trailing text that can
        /// be cut takes the rest.
        case pinnedToFloor
    }

    /// Characters of the service name the trailing facts always leave room
    /// for (or the whole name, when it is shorter).
    static let nameFloor = 12
    static let nameFont = NSFont.monospacedSystemFont(ofSize: DesignTypography.subhead, weight: .medium)
    static let nameCharacterWidth = ("0" as NSString).size(withAttributes: [.font: nameFont]).width

    var body: some View {
        let service = entry.service
        let actions = vm.actions(for: job)
        let shellAllowed = actions.canShell(service)
        let logsAllowed = actions.logsUnavailable == nil
        attachServiceActions(service, canShell: shellAllowed, logs: logsAllowed, handoffs: actions.handoffsAllowed) {
            HStack(spacing: 4) {
                ViewThatFits(in: .horizontal) {
                    row(service, name: .whole) { facts(service, showing: .all) }
                    row(service) { facts(service, showing: .withoutGpuCount) }
                    row(service, name: service.isWaitingOnDependencies ? .pinnedToFloor : .floor) {
                        facts(service, showing: .withoutGpuCountAndNode)
                    }
                }
                actionsMenu(service, canShell: shellAllowed, logs: logsAllowed, handoffs: actions.handoffsAllowed)
            }
            .padding(.leading, 10)
            .padding(.trailing, 4)
            .frame(height: minimumClickTarget)
            .background(
                RoundedRectangle(cornerRadius: DesignRadii.control, style: .continuous)
                    .fill(pal.healthyFill)
                    .opacity(vm.freshlyReady.contains(GoodNews.serviceKey(job: job, service: service.name)) ? 0.22 : 0)
            )
            .contentShape(Rectangle())
        }
    }

    private func actionsMenu(_ service: ServiceBrief, canShell: Bool, logs: Bool, handoffs: Bool) -> some View {
        Menu {
            menuItems(service, canShell: canShell, logs: logs, handoffs: handoffs)
        } label: {
            Image(systemName: "ellipsis")
                .font(.system(size: DesignTypography.footnote, weight: .semibold))
                .foregroundStyle(pal.textSecondary)
                .clickTarget()
        }
        .menuStyle(.borderlessButton)
        .menuIndicator(.hidden)
        .fixedSize()
        .disabled(!handoffs)
        .help(handoffs ? "Actions for \(service.name)" : "Example data: actions are off")
        .accessibilityLabel("Actions for \(service.name)")
    }

    @ViewBuilder
    private func menuItems(_ service: ServiceBrief, canShell: Bool, logs: Bool, handoffs: Bool) -> some View {
        Button("Logs for \(service.name)") {
            vm.open(.logs, job: job, service: service.name)
        }
        .disabled(!logs || !handoffs)
        if canShell {
            Button("Shell next to \(service.name)") {
                vm.open(.shell, job: job, service: service.name)
            }
        }
        Button("Copy logs command") {
            vm.copyCommand(.logs, job: job, service: service.name)
        }
        .disabled(!logs || !handoffs)
    }

    /// Composes context menu and per-service accessibility actions sequentially
    /// without combinatoric branch duplication.
    private func attachServiceActions<Content: View>(
        _ service: ServiceBrief,
        canShell: Bool,
        logs: Bool,
        handoffs: Bool,
        @ViewBuilder content: () -> Content
    ) -> some View {
        content()
            .contextMenu { menuItems(service, canShell: canShell, logs: logs, handoffs: handoffs) }
            .accessibilityElement(children: .contain)
            .modifier(OptionalAccessibilityAction(
                enabled: handoffs && logs,
                title: "Logs for \(service.name)"
            ) {
                vm.open(.logs, job: job, service: service.name)
            })
            .modifier(OptionalAccessibilityAction(
                enabled: handoffs && logs,
                title: "Copy logs command for \(service.name)"
            ) {
                vm.copyCommand(.logs, job: job, service: service.name)
            })
            .modifier(OptionalAccessibilityAction(
                enabled: handoffs && canShell,
                title: "Shell next to \(service.name)"
            ) {
                vm.open(.shell, job: job, service: service.name)
            })
    }

    private func row<Trailing: View>(
        _ service: ServiceBrief,
        name room: NameRoom = .floor,
        @ViewBuilder trailing: () -> Trailing
    ) -> some View {
        let floorWidth: CGFloat? = room != .whole && service.name.count > Self.nameFloor
            ? (CGFloat(Self.nameFloor) * Self.nameCharacterWidth).rounded(.up)
            : nil
        let pinned = room == .pinnedToFloor
        return HStack(spacing: 6) {
            if entry.depth > 0 {
                Text(entry.dependenciesSettled ? "═▶" : "┄▶")
                    .font(.system(size: DesignTypography.caption, design: .monospaced))
                    .foregroundStyle(entry.dependenciesSettled ? pal.textSecondary : pal.textMuted)
                    .padding(.leading, CGFloat(min(entry.depth, 3) - 1) * 14)
                    .help("after \(service.dependsOn.joined(separator: ", "))")
                    .accessibilityLabel(entry.dependenciesSettled ? "dependencies ready" : "waiting on dependencies")
            }
            ServiceStatusDot(
                service: service,
                lastKnown: freshness.isHollow,
                jobEnded: job.terminal,
                pal: pal
            )
            Text(service.name)
                .font(Font(Self.nameFont))
                .foregroundStyle(pal.textPrimary)
                .lineLimit(1)
                .truncationMode(.middle)
                .help(service.name)
                .fixedSize(horizontal: pinned && floorWidth == nil, vertical: false)
                .frame(
                    minWidth: pinned ? floorWidth : nil,
                    idealWidth: floorWidth,
                    maxWidth: pinned ? floorWidth : nil,
                    alignment: .leading
                )
            if let readiness = service.readinessDisplay {
                Text(readiness)
                    .font(.system(size: DesignTypography.footnote, design: .monospaced))
                    .foregroundStyle(
                        service.ready && !freshness.isHollow && !job.terminal
                            ? pal.healthyLabel : pal.textSecondary
                    )
                    .padding(.horizontal, 5)
                    .padding(.vertical, 1)
                    .background(Capsule().fill(pal.surfaceCard))
                    .help("Readiness probe \(service.readinessLabel ?? "")")
                    .fixedSize()
            }
            Spacer(minLength: 0)
            trailing()
        }
    }

    @ViewBuilder
    private func facts(_ service: ServiceBrief, showing facts: Facts) -> some View {
        HStack(spacing: 6) {
            if service.restarts > 0 {
                Text("↻\(service.restarts)")
                    .font(.system(size: DesignTypography.footnote, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(pal.degradedLabel)
                    .help("\(service.restarts) restarts")
                    .fixedSize()
            }
            if let code = service.exitCode, ["exited", "failed", "stopped"].contains(service.status) {
                Text("exit \(code)")
                    .font(.system(size: DesignTypography.footnote, design: .monospaced))
                    .foregroundStyle(code == 0 || service.status == "stopped" ? pal.textSecondary : pal.actionLabel)
                    .help(formatExitStatus(code))
                    .fixedSize()
            } else if service.exitedWithUnknownCode {
                Text("exit ?")
                    .font(.system(size: DesignTypography.footnote, design: .monospaced))
                    .foregroundStyle(pal.textSecondary)
                    .help("Exited; the exit code was not recorded")
                    .fixedSize()
            }
            if let share = service.gpuUtilPct {
                ServiceGpuShare(
                    percent: share,
                    count: facts == .all ? service.gpuCountLabel : nil,
                    help: service.gpuShareHelp,
                    lastKnown: freshness.isHollow || job.terminal,
                    pal: pal
                )
            }
            if let waiting = service.waitingLabel {
                HStack(spacing: 3) {
                    Text(waiting)
                        .lineLimit(1)
                        .truncationMode(.tail)
                        .fixedSize(horizontal: facts != .withoutGpuCountAndNode, vertical: false)
                    if let more = service.waitingMoreLabel {
                        Text(more).fixedSize()
                    }
                }
                .font(.system(size: DesignTypography.footnote))
                .monospacedDigit()
                .foregroundStyle(pal.textSecondary)
                .help(service.waitingHelp)
                .accessibilityElement(children: .combine)
            } else if facts != .withoutGpuCountAndNode, let node = service.node {
                Text(node)
                    .font(.system(size: DesignTypography.footnote, design: .monospaced))
                    .foregroundStyle(pal.textSecondary)
                    .fixedSize()
            }
        }
    }
}

/// A service's share of the job's GPUs: a small meter, the percentage, and
/// (when the row has room) the number of GPUs. Last known, it gives up the
/// healthy fill.
struct ServiceGpuShare: View {
    let percent: Double
    /// `2 GPUs`, or `nil` to leave the count out.
    let count: String?
    let help: String
    let lastKnown: Bool
    let pal: DesignPalette

    static let meterWidth: CGFloat = 28

    var body: some View {
        let reading = String(format: "%.0f%%", percent)
        HStack(spacing: 3) {
            ZStack(alignment: .leading) {
                Rectangle().fill(pal.surfaceCard)
                Rectangle()
                    .fill(lastKnown ? pal.textMuted : pal.healthyFill)
                    .frame(width: Self.meterWidth * percent / 100)
            }
            .frame(width: Self.meterWidth, height: 4)
            .clipShape(Capsule())
            Text("100%")
                .hidden()
                .overlay(alignment: .trailing) {
                    Text(reading).foregroundStyle(lastKnown ? pal.textSecondary : pal.textPrimary)
                }
                .font(.system(size: DesignTypography.footnote, weight: .medium))
                .monospacedDigit()
            if let count {
                Text("· \(count)")
                    .font(.system(size: DesignTypography.footnote))
                    .monospacedDigit()
                    .foregroundStyle(pal.textSecondary)
            }
        }
        .fixedSize()
        .help(help)
        .accessibilityElement(children: .ignore)
        .accessibilityLabel("GPU utilization attributed to this service")
        .accessibilityValue([reading, count].compactMap { $0 }.joined(separator: ", "))
    }
}

struct ServiceStatusDot: View {
    let service: ServiceBrief
    let lastKnown: Bool
    var jobEnded = false
    let pal: DesignPalette

    var body: some View {
        let wasLive = ["ready", "running", "starting", "restarting"].contains(service.status)
        let hollow = lastKnown || (jobEnded && wasLive)
        let (glyph, stateColor): (String, Color) = {
            switch service.status {
            case "ready", "running": return (hollow ? "○" : "●", pal.healthyFill)
            case "starting": return ("◐", pal.degradedLabel)
            case "restarting": return ("↻", pal.degradedLabel)
            case "exited":
                guard let code = service.exitCode else { return ("?", pal.textSecondary) }
                return code == 0 ? ("✓", pal.textSecondary) : ("✗", pal.actionLabel)
            case "failed": return ("✗", pal.actionLabel)
            case "stopped": return ("■", pal.textMuted)
            default: return ("—", pal.textMuted)
            }
        }()
        let words = service.exitedWithUnknownCode ? "exited, exit code unknown" : service.status
        Text(glyph)
            .font(.system(size: DesignTypography.footnote, weight: .bold))
            .foregroundStyle(hollow ? pal.textMuted : stateColor)
            .frame(width: 12)
            .accessibilityLabel(hollow ? "\(words), last known" : words)
    }
}
