import HpcComposeBarCore
import SwiftUI

/// One entry of the job list: a card, or in a longer list a one-line row that
/// opens into the card and folds back.
struct JobListItem: View {
    let job: JobCardSnapshot
    let compact: Bool
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let asRow = compact && !vm.openRowIds.contains(job.id)
        Group {
            if asRow {
                CompactJobRow(job: job, freshness: vm.effectiveFreshness(for: job), pal: pal) {
                    vm.setOpen(job, true)
                }
                .contextMenu { JobMenuItems(job: job, vm: vm) }
            } else {
                JobCardView(job: job, vm: vm, pal: pal, onFold: compact ? { vm.setOpen(job, false) } : nil)
            }
        }
        .transition(.opacity)
        .selectionRing(vm.selectedJobId == job.id, cornerRadius: asRow ? DesignRadii.row : DesignRadii.card)
    }
}

/// Every action of a job as menu items: the right-click menu of its card and
/// of its row.
struct JobMenuItems: View {
    let job: JobCardSnapshot
    let vm: BarViewModel

    var body: some View {
        let actions = vm.actions(for: job)
        if let dismissal = vm.dismissal(for: job) {
            Button(dismissal.title) { vm.dismissAlert(of: job) }
            Divider()
        }
        Button(actions.primaryTitle) { vm.open(actions.primaryAction, job: job) }
            .disabled(!actions.handoffsAllowed)
        if actions.primaryAction != .logs {
            Button("Logs") { vm.open(.logs, job: job) }
                .disabled(actions.logsUnavailable != nil)
        }
        Divider()
        Button("Copy Job ID") { vm.copyText(job.jobId) }
        Button("Copy \(actions.primaryTitle) Command") { vm.copyCommand(actions.primaryAction, job: job) }
            .disabled(!actions.handoffsAllowed)
        if let title = actions.changeTitle {
            Divider()
            Button(title) { vm.change(job) }
                .disabled(actions.changeUnavailable != nil || vm.rerunningJobIds.contains(job.id))
        }
    }
}

/// `<glyph> <name>  <status or node>  <wall time>  <job id>`: a job on one
/// line. The columns after the name keep their places from row to row, and
/// the job id is never cut.
struct CompactJobRow: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let pal: DesignPalette
    let onOpen: () -> Void

    var body: some View {
        let live = freshness == .live || job.terminal
        let elapsed = job.lifecycle == .queued ? nil : job.wallElapsedSeconds
        Button(action: onOpen) {
            HStack(spacing: 6) {
                JobStatusGlyph(job: job, freshness: freshness, pal: pal)
                    .frame(width: 16)
                    .overlay {
                        if let used = ringFraction {
                            WalltimeRing(
                                fraction: used,
                                color: walltimeColor(job.walltimePressure ?? .normal, freshness: freshness, pal: pal),
                                track: pal.surfaceInset
                            )
                            .accessibilityHidden(true)
                        }
                    }
                Text(job.displayName)
                    .font(.system(size: DesignTypography.body, weight: .medium))
                    .foregroundStyle(pal.textPrimary)
                    .lineLimit(1)
                    .truncationMode(.middle)
                    .frame(maxWidth: .infinity, alignment: .leading)
                Text(job.compactStatus)
                    .font(.system(size: DesignTypography.callout))
                    .monospacedDigit()
                    .foregroundStyle(statusColor(live: live))
                    .lineLimit(1)
                    .truncationMode(.tail)
                    .frame(width: 78, alignment: .leading)
                // Seconds have no room here; the card shows them.
                Text(elapsed.map { $0 < 3600 ? shortAge($0) : formatDuration($0) } ?? "")
                    .font(.system(size: DesignTypography.callout))
                    .monospacedDigit()
                    .foregroundStyle(pal.textSecondary)
                    .lineLimit(1)
                    .frame(width: 42, alignment: .trailing)
                Text(job.jobId)
                    .font(.system(size: DesignTypography.footnote, design: .monospaced))
                    .foregroundStyle(pal.textSecondary)
                    .fixedSize()
            }
            .padding(.horizontal, 8)
            .frame(height: 30)
            .background(RoundedRectangle(cornerRadius: DesignRadii.row, style: .continuous).fill(pal.surfaceCard))
            .overlay(
                RoundedRectangle(cornerRadius: DesignRadii.row, style: .continuous)
                    .strokeBorder(pal.borderHairline, lineWidth: 1)
            )
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .help(details)
        .accessibilityElement(children: .combine)
        .accessibilityAddTraits(.isButton)
        .accessibilityLabel(rowAccessibilityLabel)
        .accessibilityHint(rowAccessibilityHint)
        .accessibilityValue("collapsed")
    }

    private var rowAccessibilityLabel: String {
        var parts = [job.displayName, job.compactStatus]
        if freshness.isHollow && !job.terminal {
            parts.append("last known")
        }
        if job.lifecycle != .queued, let elapsed = job.wallElapsedSeconds {
            parts.append(elapsed < 3600 ? shortAge(elapsed) : formatDuration(elapsed))
        }
        if let used = ringFraction {
            parts.append("\(Int((used * 100).rounded())) percent walltime used")
        }
        parts.append("job \(job.jobId)")
        return parts.joined(separator: ", ")
    }

    private var rowAccessibilityHint: String {
        if let used = ringFraction, let limit = job.wallLimitSeconds {
            return "\(Int((used * 100).rounded())) percent of \(formatDuration(limit)) limit used"
        }
        return ""
    }

    /// Time used of the limit, drawn around the small dot of a job that is
    /// well; a job that is not has a larger symbol of its own there.
    private var ringFraction: Double? {
        guard !job.terminal, [.healthy, .progressing].contains(job.attention), job.lifecycle != .queued,
              let elapsed = job.wallElapsedSeconds, let limit = job.wallLimitSeconds, limit > 0
        else { return nil }
        return min(1, Double(elapsed) / Double(limit))
    }

    private var details: String {
        var lines = [job.displayName, job.locationLine, job.postMortem == nil ? job.headline : job.failureHeadline]
        if let used = ringFraction, let limit = job.wallLimitSeconds {
            lines.append("\(Int((used * 100).rounded()))% of the \(formatDuration(limit)) limit used")
        }
        return lines.joined(separator: "\n")
    }

    private func statusColor(live: Bool) -> Color {
        guard live else { return pal.textMuted }
        switch job.attention {
        case .actionRequired: return pal.actionLabel
        case .degraded: return pal.degradedLabel
        default: return pal.textSecondary
        }
    }
}

/// The tasks of one Slurm array as one entry: the array's name, id, and
/// location, what its tasks did, the tasks that need attention as cards,
/// and the others behind a disclosure.
struct ArrayGroupView: View {
    let group: ArrayGroup
    /// The tasks the current filter shows, in list order.
    let shown: [JobCardSnapshot]
    /// Whether its tasks are one-line rows, like the rest of a longer list.
    let compact: Bool
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let expanded = vm.expandedArrayIds.contains(group.id)
        let (flagged, others) = splitArrayTasks(shown)
        VStack(alignment: .leading, spacing: 8) {
            VStack(alignment: .leading, spacing: 3) {
                HStack(alignment: .center, spacing: 8) {
                    Image(systemName: group.failed.isEmpty ? "square.stack.3d.up" : "square.stack.3d.up.trianglebadge.exclamationmark")
                        .font(.system(size: DesignTypography.body, weight: .semibold))
                        .foregroundStyle(group.failed.isEmpty ? pal.textSecondary : pal.actionLabel)
                        .frame(width: 16)
                        .accessibilityHidden(true)
                    Text(group.displayName)
                        .font(.system(size: DesignTypography.cardTitle, weight: .semibold))
                        .foregroundStyle(pal.textPrimary)
                        .lineLimit(1)
                        .truncationMode(.middle)
                    Spacer(minLength: 6)
                    Text("array \(group.parentId)")
                        .font(.system(size: DesignTypography.callout, weight: .medium, design: .monospaced))
                        .foregroundStyle(pal.textPrimary)
                        .fixedSize()
                        .textSelection(.enabled)
                }
                Text("\(group.locationLine) · \(group.tasks.count) tasks")
                    .font(.system(size: DesignTypography.footnote, design: .monospaced))
                    .foregroundStyle(pal.textSecondary)
                    .lineLimit(2)
                    .padding(.leading, 24)
                Text(group.summary)
                    .font(.system(size: DesignTypography.subhead, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(group.failed.isEmpty ? pal.textSecondary : pal.actionLabel)
                    .fixedSize(horizontal: false, vertical: true)
                    .padding(.leading, 24)
                    .textSelection(.enabled)
            }
            .accessibilityElement(children: .combine)
            ForEach(flagged) { task in
                JobListItem(job: task, compact: compact, vm: vm, pal: pal)
                    .id(task.id)
            }
            if !others.isEmpty {
                Button {
                    withAnimation(vm.motionAllowed ? .spring(response: 0.3, dampingFraction: 0.86) : nil) {
                        if expanded {
                            vm.expandedArrayIds.remove(group.id)
                        } else {
                            vm.expandedArrayIds.insert(group.id)
                        }
                    }
                } label: {
                    HStack(spacing: 6) {
                        Image(systemName: "chevron.right")
                            .font(.system(size: DesignTypography.caption, weight: .bold))
                            .rotationEffect(.degrees(expanded ? 90 : 0))
                        Text(flagged.isEmpty ? "\(others.count) tasks" : "\(others.count) other tasks")
                            .font(.system(size: DesignTypography.subhead, weight: .medium))
                        Spacer(minLength: 0)
                    }
                    .foregroundStyle(pal.textSecondary)
                    .clickTarget()
                }
                .buttonStyle(.plain)
                .accessibilityValue(expanded ? "expanded" : "collapsed")
                if expanded {
                    ForEach(others) { task in
                        JobListItem(job: task, compact: compact, vm: vm, pal: pal)
                            .id(task.id)
                    }
                }
            }
        }
        .padding(10)
        .background(RoundedRectangle(cornerRadius: DesignRadii.arrayGroup, style: .continuous).fill(pal.surfaceInset))
        .overlay(
            RoundedRectangle(cornerRadius: DesignRadii.arrayGroup, style: .continuous)
                .strokeBorder(group.failed.isEmpty ? pal.borderHairline : pal.actionFill.opacity(0.45), lineWidth: 1)
        )
    }
}
