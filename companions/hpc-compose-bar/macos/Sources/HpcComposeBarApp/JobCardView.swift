import AppKit
import HpcComposeBarCore
import SwiftUI

/// One job. Finished failures collapse to a factual summary (also once
/// acknowledged, then without the alert colour); running jobs show walltime,
/// telemetry, at most one insight line, and a services drawer, plus one
/// alert line when they need action; queued jobs say what they wait for;
/// other finished jobs stay compact.
struct JobCardView: View {
    let job: JobCardSnapshot
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette
    /// Folds the card back into its row, in a list of one-line rows.
    var onFold: (() -> Void)?

    private var expanded: Bool { vm.expandedJobIds.contains(job.id) }
    /// A finished failure, whether or not it still counts as an alert.
    private var isFailure: Bool { job.usesFailureLayout || job.isAcknowledgedFailure }
    private var freshness: Freshness { vm.effectiveFreshness(for: job) }
    private var snapshotGeneratedAt: UInt64? { vm.snapshot?.generatedAtUnix }
    /// The drawer explains what happened whenever failure evidence exists:
    /// for a job that is still running and needs action, and for a finished
    /// failure, also after it was acknowledged.
    private var failureDetails: PostMortemSnapshot? {
        job.attention == .actionRequired || job.hasFailedOutcome ? job.postMortem : nil
    }

    var body: some View {
        let effectiveFreshness = freshness
        let generatedAt = snapshotGeneratedAt
        VStack(alignment: .leading, spacing: 10) {
            CardTitleRow(
                job: job,
                freshness: effectiveFreshness,
                isSnoozed: vm.isSnoozed(job),
                pal: pal,
                onFold: onFold
            )
            if job.isTargetAmbiguous {
                AmbiguityNote(pal: pal)
            }
            if job.lifecycle == .running, let elapsed = job.wallElapsedSeconds {
                WalltimeRow(job: job, freshness: effectiveFreshness, elapsed: elapsed, pal: pal)
            }
            if isFailure {
                advice(alert: job.cardAlertLine ?? job.headline)
            } else if job.lifecycle == .queued {
                QueueLine(job: job, freshness: effectiveFreshness, pal: pal)
            } else if !job.terminal {
                if let line = job.cardAlertLine {
                    advice(alert: line)
                } else if job.attention == .degraded {
                    DegradedNote(job: job, expanded: expanded, pal: pal)
                }
                let readings = vm.readingsAge(for: job)
                TelemetryStrip(
                    job: job,
                    freshness: effectiveFreshness,
                    snapshotGeneratedAt: generatedAt,
                    readings: readings,
                    pal: pal
                )
                // The open drawer lists every insight.
                if !job.insights.isEmpty, !expanded {
                    InsightRow(job: job, freshness: effectiveFreshness, snapshotGeneratedAt: generatedAt, pal: pal)
                }
            } else {
                Text(job.headline)
                    .font(.system(size: 11.5))
                    .monospacedDigit()
                    .foregroundStyle(pal.textSecondary)
                    .lineLimit(expanded ? nil : 1)
                    .help(job.headline)
            }
            HStack(spacing: 6) {
                disclosure(freshness: effectiveFreshness)
                if isFailure { DismissalButton(job: job, vm: vm, pal: pal) }
                PrimaryActionButton(job: job, vm: vm, pal: pal)
            }
            if expanded {
                VStack(alignment: .leading, spacing: 10) {
                    if let postMortem = failureDetails {
                        WhatHappenedGrid(job: job, postMortem: postMortem, vm: vm, pal: pal)
                    }
                    if !job.insights.isEmpty {
                        InsightsSection(job: job, freshness: effectiveFreshness, snapshotGeneratedAt: generatedAt, pal: pal)
                    }
                    if !job.serviceRows.isEmpty {
                        ServicesList(job: job, freshness: effectiveFreshness, vm: vm, pal: pal)
                    }
                    JobActionsRow(job: job, showsDismissal: !isFailure, vm: vm, pal: pal)
                }
                .transition(.opacity.combined(with: .move(edge: .top)))
            }
        }
        .padding(16)
        .background(RoundedRectangle(cornerRadius: 12, style: .continuous).fill(pal.surfaceCard))
        .overlay(
            RoundedRectangle(cornerRadius: 12, style: .continuous)
                .strokeBorder(borderColor(freshness: effectiveFreshness), lineWidth: 1)
        )
        .contextMenu { JobMenuItems(job: job, vm: vm) }
        .accessibilityElement(children: .contain)
    }

    /// What is wrong and what to try. The alert is the one line of prose that
    /// takes the action colour; an acknowledged failure keeps the words and
    /// loses the colour.
    private func advice(alert: String) -> some View {
        VStack(alignment: .leading, spacing: 3) {
            Text(breakingBetweenClauses(alert))
                .font(.system(size: 12, weight: .medium))
                .monospacedDigit()
                .foregroundStyle(job.isAcknowledgedFailure ? pal.textPrimary : pal.actionLabel)
                .fixedSize(horizontal: false, vertical: true)
                .textSelection(.enabled)
            if let remedy = job.suggestedRemedy {
                TryLine(text: remedy, lineLimit: expanded ? nil : 1, pal: pal)
            }
        }
    }

    private func borderColor(freshness: Freshness) -> Color {
        switch job.attention {
        case .actionRequired: return pal.actionFill.opacity(freshness.isHollow ? 0.3 : 0.6)
        case .degraded: return pal.degradedFill.opacity(freshness.isHollow ? 0.3 : 0.55)
        default: return pal.borderHairline
        }
    }

    private func disclosure(freshness: Freshness) -> some View {
        let count = job.serviceRows.count
        let title: String = {
            if failureDetails != nil { return "Details" }
            return count > 0 ? "\(count) service\(count == 1 ? "" : "s")" : "More"
        }()
        let showsReadiness = !isFailure && !job.terminal && count > 0
        let settled = showsReadiness ? job.serviceRows.filter(\.isSettled).count : 0
        let spokenLabel = showsReadiness ? "\(title), \(settled) of \(count) ready" : title
        return Button { vm.toggleDetails(of: job) } label: {
            HStack(spacing: 6) {
                Image(systemName: "chevron.right")
                    .font(.system(size: 10, weight: .bold))
                    .rotationEffect(.degrees(expanded ? 90 : 0))
                Text(title)
                    .font(.system(size: 11.5, weight: .medium))
                Spacer(minLength: 4)
                if showsReadiness {
                    // A last-known count gets no state colour.
                    let color = freshness != .live
                        ? pal.textMuted
                        : (settled == count ? pal.healthyLabel : pal.degradedLabel)
                    Text("\(settled)/\(count) ready")
                        .font(.system(size: 10.5, weight: .medium))
                        .monospacedDigit()
                        .foregroundStyle(color)
                }
            }
            .foregroundStyle(pal.textSecondary)
            .frame(maxWidth: .infinity)
            .clickTarget()
        }
        .buttonStyle(.plain)
        .accessibilityLabel(spokenLabel)
        .accessibilityValue(expanded ? "expanded" : "collapsed")
    }
}

/// The hand-off that helps most with the job as it is (Watch, Debug, Status).
struct PrimaryActionButton: View {
    let job: JobCardSnapshot
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let actions = vm.actions(for: job)
        let alerts = !job.isAcknowledgedFailure && job.attention == .actionRequired
        Button(actions.primaryTitle) { vm.open(actions.primary, job: job) }
            .buttonStyle(CardButtonStyle(pal: pal, tint: alerts ? pal.actionLabel : pal.textPrimary))
            .disabled(!actions.handoffsAllowed)
            .help(actions.handoffsAllowed ? "\(actions.primaryHelp) (↩)" : actions.primaryHelp)
    }
}

/// Mark as Seen or Snooze 1 Hour, where one applies.
struct DismissalButton: View {
    let job: JobCardSnapshot
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        if let dismissal = vm.dismissal(for: job) {
            Button(dismissal.title) { vm.dismissAlert(of: job) }
                .buttonStyle(CardButtonStyle(pal: pal))
                .help(dismissal == .markSeen
                    ? "No longer count this job as an alert"
                    : "Mute alerts of this job; a failure still alerts")
        }
    }
}

/// One entry of the job list: a card, or in a longer list a one-line row that
/// opens into the card and folds back.
struct JobListItem: View {
    let job: JobCardSnapshot
    let compact: Bool
    @ObservedObject var vm: BarViewModel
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
        .selectionRing(vm.selectedJobId == job.id, cornerRadius: asRow ? 8 : 12)
    }
}

/// Every action of a job as menu items: the right-click menu of its card and
/// of its row.
struct JobMenuItems: View {
    let job: JobCardSnapshot
    @ObservedObject var vm: BarViewModel

    var body: some View {
        let actions = vm.actions(for: job)
        if let dismissal = vm.dismissal(for: job) {
            Button(dismissal.title) { vm.dismissAlert(of: job) }
            Divider()
        }
        Button(actions.primaryTitle) { vm.open(actions.primary, job: job) }
            .disabled(!actions.handoffsAllowed)
        if actions.primary != "logs" {
            Button("Logs") { vm.open("logs", job: job) }
                .disabled(actions.logsUnavailable != nil)
        }
        Divider()
        Button("Copy Job ID") { vm.copyText(job.jobId) }
        Button("Copy \(actions.primaryTitle) Command") { vm.copyCommand(actions.primary, job: job) }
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
                    .font(.system(size: 12, weight: .medium))
                    .foregroundStyle(pal.textPrimary)
                    .lineLimit(1)
                    .truncationMode(.middle)
                    .frame(maxWidth: .infinity, alignment: .leading)
                Text(job.compactStatus)
                    .font(.system(size: 11))
                    .monospacedDigit()
                    .foregroundStyle(statusColor(live: live))
                    .lineLimit(1)
                    .truncationMode(.tail)
                    .frame(width: 78, alignment: .leading)
                // Seconds have no room here; the card shows them.
                Text(elapsed.map { $0 < 3600 ? shortAge($0) : formatDuration($0) } ?? "")
                    .font(.system(size: 11))
                    .monospacedDigit()
                    .foregroundStyle(pal.textSecondary)
                    .lineLimit(1)
                    .frame(width: 42, alignment: .trailing)
                Text(job.jobId)
                    .font(.system(size: 10.5, design: .monospaced))
                    .foregroundStyle(pal.textSecondary)
                    .fixedSize()
            }
            .padding(.horizontal, 8)
            .frame(height: 30)
            .background(RoundedRectangle(cornerRadius: 8, style: .continuous).fill(pal.surfaceCard))
            .overlay(
                RoundedRectangle(cornerRadius: 8, style: .continuous).strokeBorder(pal.borderHairline, lineWidth: 1)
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

/// Row one: the state glyph, the workload name (cut in the middle when it
/// must be), and the full job or task id, which is never cut. Row two: where
/// the job runs (profile and login host, or this machine).
struct CardTitleRow: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let isSnoozed: Bool
    let pal: DesignPalette
    var onFold: (() -> Void)?

    var body: some View {
        VStack(alignment: .leading, spacing: 3) {
            HStack(alignment: .center, spacing: 8) {
                JobStatusGlyph(job: job, freshness: freshness, pal: pal)
                    .frame(width: 16)
                Text(job.displayName)
                    .font(.system(size: 13, weight: .semibold))
                    .foregroundStyle(pal.textPrimary)
                    .lineLimit(1)
                    .truncationMode(.middle)
                    .help(job.displayName)
                    .layoutPriority(0)
                if isSnoozed, !job.terminal, let until = job.snoozedUntilUnix {
                    let words = "Alerts muted until \(clockTime(until)); a failure still alerts"
                    Image(systemName: "bell.slash")
                        .font(.system(size: 10.5))
                        .foregroundStyle(pal.textSecondary)
                        .help(words)
                        .accessibilityLabel(words)
                }
                Spacer(minLength: 6)
                Text(job.jobId)
                    .font(.system(size: 11, weight: .medium, design: .monospaced))
                    .foregroundStyle(pal.textPrimary)
                    .fixedSize()
                    .layoutPriority(1)
                    .textSelection(.enabled)
                    .accessibilityLabel("job \(job.jobId)")
                if let onFold {
                    Button(action: onFold) {
                        Image(systemName: "chevron.up")
                            .font(.system(size: 10, weight: .bold))
                            .foregroundStyle(pal.textSecondary)
                            .clickTarget()
                    }
                    .buttonStyle(.plain)
                    .help("Back to one line")
                    .accessibilityLabel("Collapse \(job.displayName)")
                    .padding(.vertical, -6)
                    .padding(.trailing, -8)
                }
            }
            HStack(alignment: .firstTextBaseline, spacing: 6) {
                Text(job.locationLine)
                    .font(.system(size: 10.5, design: .monospaced))
                    .foregroundStyle(pal.textSecondary)
                    .lineLimit(1)
                    .truncationMode(.middle)
                    .help(job.projectRoot.isEmpty ? job.locationLine : "\(job.locationLine)\n\(job.projectRoot)")
                if let array = job.arraySummary, !array.isEmpty {
                    Text("· \(array)")
                        .font(.system(size: 10.5))
                        .foregroundStyle(pal.textSecondary)
                        .lineLimit(1)
                }
                if job.terminal {
                    Spacer(minLength: 4)
                    outcomeFacts
                }
            }
            .padding(.leading, 24)
        }
    }
}

private extension CardTitleRow {
    /// `ran 6m`, and `seen` once a failure was acknowledged.
    @ViewBuilder var outcomeFacts: some View {
        let ran = job.wallElapsedSeconds.map { "ran \(formatDuration($0))" }
        let facts = [ran, job.isAcknowledgedFailure ? "seen" : nil].compactMap { $0 }
        if !facts.isEmpty {
            Text(facts.joined(separator: " · "))
                .font(.system(size: 10.5))
                .monospacedDigit()
                .foregroundStyle(pal.textSecondary)
                .fixedSize()
                .help(job.isAcknowledgedFailure ? "You marked this failure as seen; it no longer counts as an alert" : "")
        }
    }
}

/// The job's state as one glyph, the same everywhere: filled while live,
/// an outline once last known. The ✗ octagon means a job that failed, also
/// after it was acknowledged (muted); a job that still runs shows a clock
/// when its time limit is near and an exclamation mark for any other action
/// it needs. A queued job shows a plain clock.
struct JobStatusGlyph: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let pal: DesignPalette

    var body: some View {
        let hollow = freshness.isHollow
        let (symbol, size, color, words): (String, CGFloat, Color, String) = {
            if job.isAcknowledgedFailure {
                return ("xmark.octagon", 13, pal.textSecondary, "failed, acknowledged")
            }
            switch job.attention {
            case .actionRequired where job.isNearWalltime:
                return (hollow ? "clock.badge.exclamationmark" : "clock.badge.exclamationmark.fill", 13,
                        hollow ? pal.textMuted : pal.actionFill, "time limit near")
            case .actionRequired where !job.terminal:
                return (hollow ? "exclamationmark.octagon" : "exclamationmark.octagon.fill", 13,
                        hollow ? pal.textMuted : pal.actionFill, "needs action")
            case .actionRequired:
                return (hollow ? "xmark.octagon" : "xmark.octagon.fill", 13, hollow ? pal.textMuted : pal.actionFill,
                        "failed")
            case .degraded where job.isNearWalltime:
                return (hollow ? "clock.badge.exclamationmark" : "clock.badge.exclamationmark.fill", 13,
                        hollow ? pal.textMuted : pal.degradedLabel, "time limit near")
            case .degraded:
                return (hollow ? "exclamationmark.triangle" : "exclamationmark.triangle.fill", 12,
                        hollow ? pal.textMuted : pal.degradedLabel, "degraded")
            case _ where job.lifecycle == .queued:
                return (hollow ? "clock" : "clock.fill", 11.5, hollow ? pal.textMuted : pal.textSecondary, "queued")
            case .healthy:
                return (hollow ? "circle" : "circle.fill", 9, hollow ? pal.textMuted : pal.healthyFill, "running")
            case .progressing:
                return (hollow ? "circle" : "circle.lefthalf.filled", 10, hollow ? pal.textMuted : pal.textPrimary,
                        "starting")
            case .completed:
                return ("checkmark.circle.fill", 12.5, pal.textSecondary, "completed")
            case .none:
                return ("circle.fill", 5, pal.textMuted, job.terminal ? "finished" : "no state")
            }
        }()
        Image(systemName: symbol)
            .font(.system(size: size, weight: .semibold))
            .foregroundStyle(color)
            .accessibilityLabel(hollow && !job.terminal ? "\(words), last known" : words)
    }
}

/// A job more than one tracked project lists (`target_ambiguous`): which
/// project submitted it is not known, so nothing that changes or enters the
/// job is offered.
struct AmbiguityNote: View {
    let pal: DesignPalette

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: 6) {
            Image(systemName: "questionmark.diamond")
                .font(.system(size: 10.5))
                .foregroundStyle(pal.degradedLabel)
                .accessibilityHidden(true)
            Text("In several projects · actions that change it are off")
                .font(.system(size: 10.5))
                .foregroundStyle(pal.textSecondary)
                .lineLimit(1)
        }
        .help("More than one tracked project lists this job, and which one submitted it is not known")
        .accessibilityElement(children: .combine)
    }
}

/// A queued job: what it waits for, in place of the telemetry it does not
/// have yet.
struct QueueLine: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let pal: DesignPalette

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: 6) {
            Text(job.queueLine ?? "Queued")
                .font(.system(size: 11.5, weight: .medium))
                .foregroundStyle(freshness == .live ? pal.textPrimary : pal.textSecondary)
                .fixedSize(horizontal: false, vertical: true)
                .textSelection(.enabled)
            Spacer(minLength: 4)
            if let limit = job.wallLimitSeconds, limit > 0 {
                Text("limit \(formatDuration(limit))")
                    .font(.system(size: 11, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(pal.textMuted)
                    .fixedSize()
            }
        }
        .help(job.schedulerState)
        .accessibilityElement(children: .combine)
    }
}

struct WalltimeRow: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let elapsed: UInt64
    let pal: DesignPalette

    var body: some View {
        let limit = job.wallLimitSeconds ?? 0
        let pressure = job.walltimePressure ?? .normal
        let walltimeText = limit > 0 ? "\(formatDuration(elapsed)) / \(formatDuration(limit))" : formatDuration(elapsed)
        let walltimeSpoken = limit > 0 ? "\(formatDuration(elapsed)) of \(formatDuration(limit))" : formatDuration(elapsed)
        VStack(alignment: .leading, spacing: 5) {
            HStack(spacing: 6) {
                if let phase = job.activePhase {
                    Text(phase)
                        .font(.system(size: 10, weight: .medium, design: .monospaced))
                        .foregroundStyle(pal.textSecondary)
                        .padding(.horizontal, 6)
                        .padding(.vertical, 1)
                        .background(RoundedRectangle(cornerRadius: 4).fill(pal.surfaceInset))
                }
                Spacer(minLength: 4)
                Text(walltimeText)
                    .font(.system(size: 11, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(labelColor(pressure))
                    .accessibilityLabel("Walltime")
                    .accessibilityValue(freshness == .live ? walltimeSpoken : "\(walltimeSpoken), last known")
            }
            if limit > 0 {
                let fraction = min(1, Double(elapsed) / Double(limit))
                let isDegradedBar = freshness == .live && pressure == .warning
                ProgressCapsule(
                    fraction: fraction,
                    color: walltimeColor(pressure, freshness: freshness, pal: pal),
                    keyline: isDegradedBar ? pal.degradedKeyline : .clear,
                    track: pal.surfaceInset
                )
                .frame(height: 4)
            }
        }
    }

    private func labelColor(_ pressure: WalltimePressure) -> Color {
        if freshness != .live { return pal.textMuted }
        return pressure == .critical ? pal.actionLabel : pal.textSecondary
    }
}

/// The colour of the time bar and ring. Last-known walltime must not look
/// live, so a job that is not observed live gets no state colour. It speaks
/// about time alone: from 90 % of the limit it takes the action colour, from
/// 75 % the warning, and a job that is unwell for another reason stays calm.
private func walltimeColor(_ pressure: WalltimePressure, freshness: Freshness, pal: DesignPalette) -> Color {
    if freshness != .live { return pal.textMuted.opacity(0.7) }
    switch pressure {
    case .critical: return pal.actionFill
    case .warning: return pal.degradedFill
    case .normal: return pal.healthyFill
    }
}

/// The walltime bar of a card, as a ring around a compact row's state dot.
struct WalltimeRing: View {
    let fraction: Double
    let color: Color
    let track: Color

    var body: some View {
        ZStack {
            Circle().stroke(track, lineWidth: 2)
            Circle()
                .trim(from: 0, to: max(0.03, fraction))
                .stroke(color, style: StrokeStyle(lineWidth: 2, lineCap: .round))
                .rotationEffect(.degrees(-90))
        }
        .frame(width: 16, height: 16)
        .accessibilityElement()
        .accessibilityLabel("Walltime used")
        .accessibilityValue("\(Int((fraction * 100).rounded())) percent")
    }
}

struct ProgressCapsule: View {
    let fraction: Double
    let color: Color
    var keyline: Color = .clear
    let track: Color

    var body: some View {
        GeometryReader { geo in
            ZStack(alignment: .leading) {
                Capsule().fill(track)
                Capsule()
                    .fill(color)
                    .overlay(Capsule().strokeBorder(keyline, lineWidth: 1))
                    .frame(width: max(4, geo.size.width * fraction))
            }
        }
        .accessibilityElement()
        .accessibilityLabel("Walltime used")
        .accessibilityValue("\(Int((fraction * 100).rounded())) percent")
    }
}

struct DegradedNote: View {
    let job: JobCardSnapshot
    /// Whether the further reasons are shown; they are in the tooltip else.
    let expanded: Bool
    let pal: DesignPalette

    var body: some View {
        // The headline is the first reason; the detail adds the next ones.
        let detail = job.degradedDetail
        HStack(alignment: .firstTextBaseline, spacing: 7) {
            Image(systemName: "exclamationmark.triangle.fill")
                .font(.system(size: 10.5))
                .foregroundStyle(pal.degradedLabel)
            VStack(alignment: .leading, spacing: 2) {
                Text(job.headline)
                    .font(.system(size: 11.5, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(pal.textPrimary)
                if !detail.isEmpty, expanded {
                    Text(detail)
                        .font(.system(size: 10.5))
                        .monospacedDigit()
                        .foregroundStyle(pal.textSecondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
            }
            Spacer(minLength: 0)
        }
        .padding(8)
        .background(RoundedRectangle(cornerRadius: 8, style: .continuous).fill(pal.degradedTint))
        .help(detail)
        .accessibilityElement(children: .combine)
        .accessibilityHint(expanded ? "" : detail)
    }
}

// MARK: Telemetry

/// GPU (or CPU), its history, memory, power, and node coverage in fixed
/// columns and two fixed rows (captions, then values), so the numbers line up
/// from card to card. An unknown value is `—`, never 0. For a job that is
/// not observed live every value is muted, the history loses its colour, and
/// a caption says when the numbers were read. A collector whose readings are
/// out of date at poll time (`readings`) is treated the same way on its own:
/// a GPU reading from two hours ago is muted and says so even while the job
/// and its CPU readings are live.
struct TelemetryStrip: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let snapshotGeneratedAt: UInt64?
    var readings: ReadingsAge?
    let pal: DesignPalette

    /// Widths of the widest realistic values: `100%`, `623.4/640` or
    /// `1234/1280` (the caption carries the unit), `2.56 kW`, and four node
    /// cells with `4/4`. The history takes the rest.
    enum Column {
        static let gpu: CGFloat = 34
        static let vram: CGFloat = 72
        static let power: CGFloat = 48
        static let nodes: CGFloat = 60
        static let spacing: CGFloat = 10
    }

    /// Heights of the caption row and of the value row under it, shared by
    /// every cell. The value row is as tall as the sparkline needs to stay
    /// readable under its time-scale caption.
    enum Row {
        static let caption: CGFloat = 12
        static let value: CGFloat = 18
        static let spacing: CGFloat = 2
        static let both = caption + spacing + value
    }

    var body: some View {
        let telemetry = job.telemetry
        let gpu = telemetry?.gpuUtilPct ?? job.gpuUtilPct
        let live = freshness == .live
        // A job without any GPU reading (a CPU-only allocation) shows its
        // CPU load and CPU history in the first two columns and leaves the
        // GPU columns empty; a GPU job that lacks single values shows `—`
        // for them. Every column keeps its width on every card, so that the
        // history is as wide, and its time scale the same, everywhere.
        let usesGpu = job.reportsGpuTelemetry
        let showsCpu = job.showsCpuTelemetry
        let load = showsCpu ? telemetry?.cpuUtilPct : gpu
        // Readings out of date at poll time are shown like last-known ones.
        let gpuCurrent = live && !(readings?.gpuExpired ?? false)
        let loadCurrent = live && !(showsCpu ? readings?.cpuExpired ?? false : readings?.gpuExpired ?? false)
        let memory = telemetry?.vramUsedGib.map { memoryCell(usedGib: $0, totalGib: telemetry?.vramTotalGib) }
        VStack(alignment: .trailing, spacing: 5) {
            HStack(alignment: .top, spacing: Column.spacing) {
                MetricCell(
                    caption: showsCpu ? "CPU" : "GPU",
                    value: load.map { String(format: "%.0f%%", $0) },
                    live: loadCurrent,
                    pal: pal
                )
                .contentTransition(.numericText(value: load ?? 0))
                .frame(width: Column.gpu, alignment: .leading)
                ZStack(alignment: .leading) {
                    history(metric: showsCpu ? "CPU" : "GPU", live: loadCurrent)
                }
                .frame(maxWidth: .infinity, alignment: .leading)
                ZStack(alignment: .leading) {
                    if usesGpu {
                        MetricCell(
                            caption: memory?.caption ?? "VRAM GiB",
                            value: memory?.value,
                            live: gpuCurrent,
                            pal: pal
                        )
                    }
                }
                .frame(width: Column.vram, alignment: .leading)
                ZStack(alignment: .leading) {
                    if usesGpu {
                        MetricCell(
                            caption: "POWER",
                            value: telemetry?.powerW.map { formatPower(watts: $0) },
                            live: gpuCurrent,
                            pal: pal
                        )
                    }
                }
                .frame(width: Column.power, alignment: .leading)
                NodeCells(observed: job.observedNodes, expected: job.expectedNodes, live: live, pal: pal)
                    .frame(width: Column.nodes, alignment: .leading)
            }
            .frame(height: Row.both)
            .help(readings?.summary.map { "Latest readings: \($0)" } ?? "")
            if live, let note = readingsNote {
                HStack(spacing: 4) {
                    Circle()
                        .strokeBorder(pal.textMuted, lineWidth: 1.1)
                        .frame(width: 6, height: 6)
                        .accessibilityHidden(true)
                    Text(note)
                        .font(.system(size: 10, weight: .medium))
                        .monospacedDigit()
                        .foregroundStyle(pal.textSecondary)
                }
                .help("The job was polled live, but this collector has not reported since. "
                    + (readings?.summary.map { "Readings: \($0)." } ?? ""))
            }
            if !live, let observedAt = job.observedAtUnix ?? snapshotGeneratedAt {
                Text(formatObservedAt(observedAt))
                    .font(.system(size: 10, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(pal.textMuted)
                    .help(
                        freshness == .authRequired
                            ? "Last observed before sign-in was required"
                            : "Last observed before updates stopped"
                    )
                    .accessibilityLabel("Last observed at \(formatObservedAtTime(observedAt))")
            }
        }
    }

    /// `GPU last seen 14m ago` or `no GPU reading in the last 15m` while the
    /// reading of the collector the strip shows (the CPU for a CPU-only
    /// job) is older than its threshold; `nil` while it is current. Each
    /// collector is aged by its own sample time.
    private var readingsNote: String? {
        guard let readings else { return nil }
        if job.showsCpuTelemetry {
            guard readings.cpuExpired, let cpu = readings.cpu else { return nil }
            return readingAgeLine("CPU", cpu, nowUnix: readings.nowUnix)
        }
        guard readings.gpuExpired, let gpu = readings.gpu else { return nil }
        return readingAgeLine("GPU", gpu, nowUnix: readings.nowUnix)
    }

    /// The history column: the last 15 minutes on every card, named under the
    /// line rather than over it, where the names of the metrics are. Without
    /// a known slot spacing the line fills both rows and claims no time. A
    /// job without samples leaves the column empty.
    @ViewBuilder
    private func history(metric: String, live: Bool) -> some View {
        let samples = job.utilizationHistory
        if samples.contains(where: { $0 != nil }) {
            let slots = job.sparklineSlots
            let asOf = job.telemetry?.historyEndUnix ?? job.observedAtUnix ?? snapshotGeneratedAt
            let sparkline = Sparkline(
                samples: samples,
                metric: metric,
                slots: slots,
                live: live,
                asOfUnix: asOf,
                color: live ? pal.healthyFill : pal.textMuted,
                gapColor: pal.textMuted
            )
            if slots != nil {
                VStack(alignment: .leading, spacing: Row.spacing) {
                    sparkline.frame(height: Row.value)
                    Text(live ? "last 15 min" : "15 min")
                        .font(.system(size: 10))
                        .foregroundStyle(pal.textMuted)
                        .lineLimit(1)
                        .fixedSize()
                        .frame(height: Row.caption, alignment: .leading)
                        .accessibilityHidden(true)
                }
                .help(live
                    ? "\(metric) utilization over the last 15 minutes"
                    : "\(metric) utilization over 15 minutes, \(asOf.map { formatObservedAt($0) } ?? "last known")")
            } else {
                sparkline.frame(height: Row.both)
            }
        }
    }
}

/// The small capitals over a telemetry value (`GPU`, `VRAM`), in the caption
/// row of the strip.
struct MetricCaption: View {
    let text: String
    let pal: DesignPalette

    var body: some View {
        Text(text)
            .font(.system(size: 10, weight: .medium))
            .kerning(0.2)
            .monospacedDigit()
            .foregroundStyle(pal.textMuted)
            .lineLimit(1)
            .fixedSize()
            .frame(height: TelemetryStrip.Row.caption, alignment: .leading)
    }
}

/// A caption over one value. `nil` is drawn as a muted `—`; a value that was
/// not observed live is muted as well.
struct MetricCell: View {
    let caption: String
    let value: String?
    let live: Bool
    let pal: DesignPalette

    var body: some View {
        VStack(alignment: .leading, spacing: TelemetryStrip.Row.spacing) {
            MetricCaption(text: caption, pal: pal)
            // Shrinks a little rather than spill into the next column.
            Text(value ?? "—")
                .font(.system(size: 11.5, weight: .semibold))
                .monospacedDigit()
                .foregroundStyle(value != nil && live ? pal.textPrimary : pal.textMuted)
                .lineLimit(1)
                .minimumScaleFactor(0.75)
                .frame(height: TelemetryStrip.Row.value, alignment: .bottomLeading)
        }
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(caption)
        .accessibilityValue(value ?? "unknown")
    }
}

/// Utilization history: contiguous runs as a line over a gradient fill, or
/// the bare line once the readings are old; telemetry gaps (`nil`) stay
/// visibly empty instead of dropping to 0 %. The width always stands for
/// `slots` slots with the newest sample at the trailing edge, so a short
/// history starts further right.
struct Sparkline: View {
    let samples: [UInt8?]
    /// What was measured: `GPU` or `CPU`.
    let metric: String
    /// Slots of the last 15 minutes, when the slot spacing is known.
    let slots: Int?
    var live = true
    var asOfUnix: UInt64?
    let color: Color
    let gapColor: Color

    var body: some View {
        let samples = visibleSamples
        let live = self.live
        let color = self.color
        let gapColor = self.gapColor
        Canvas { ctx, size in
            guard samples.count >= 2 else { return }
            let step = size.width / CGFloat(samples.count - 1)
            let inset: CGFloat = 1.5
            func point(_ index: Int, _ value: UInt8) -> CGPoint {
                CGPoint(
                    x: CGFloat(index) * step,
                    y: inset + (1 - CGFloat(min(value, 100)) / 100) * (size.height - 2 * inset)
                )
            }
            var runs: [[(Int, UInt8)]] = []
            var current: [(Int, UInt8)] = []
            for (index, sample) in samples.enumerated() {
                if let sample {
                    current.append((index, sample))
                } else if !current.isEmpty {
                    runs.append(current)
                    current = []
                }
            }
            if !current.isEmpty { runs.append(current) }
            // A job younger than the full span: a dotted baseline marks the
            // slots before its first sample, so the short line reads as the
            // start of a chart and not as a stray mark.
            if let first = runs.first?.first?.0, first > 0 {
                var baseline = Path()
                baseline.move(to: CGPoint(x: 0, y: size.height - 0.75))
                baseline.addLine(to: CGPoint(x: CGFloat(first) * step - 2, y: size.height - 0.75))
                ctx.stroke(
                    baseline,
                    with: .color(gapColor.opacity(0.45)),
                    style: StrokeStyle(lineWidth: 1, lineCap: .round, dash: [0.5, 3])
                )
            }
            // Shade each gap between the neighbouring samples as "no data".
            // The empty slots before the first sample are no gap.
            for (left, right) in zip(runs, runs.dropFirst()) where live {
                let x0 = CGFloat(left.last!.0) * step
                let x1 = CGFloat(right.first!.0) * step
                ctx.fill(
                    Path(CGRect(x: x0 + 1, y: 0, width: max(0, x1 - x0 - 2), height: size.height)),
                    with: .color(gapColor.opacity(0.09))
                )
            }
            for run in runs {
                if run.count == 1 {
                    let p = point(run[0].0, run[0].1)
                    ctx.fill(Path(ellipseIn: CGRect(x: p.x - 1.5, y: p.y - 1.5, width: 3, height: 3)), with: .color(color))
                    continue
                }
                var line = Path()
                line.move(to: point(run[0].0, run[0].1))
                for (index, value) in run.dropFirst() {
                    line.addLine(to: point(index, value))
                }
                if live {
                    var area = line
                    area.addLine(to: CGPoint(x: CGFloat(run.last!.0) * step, y: size.height))
                    area.addLine(to: CGPoint(x: CGFloat(run[0].0) * step, y: size.height))
                    area.closeSubpath()
                    ctx.fill(
                        area,
                        with: .linearGradient(
                            Gradient(colors: [color.opacity(0.32), color.opacity(0.02)]),
                            startPoint: .zero,
                            endPoint: CGPoint(x: 0, y: size.height)
                        )
                    )
                }
                ctx.stroke(line, with: .color(color), style: StrokeStyle(lineWidth: 1.4, lineCap: .round, lineJoin: .round))
            }
        }
        .accessibilityElement()
        .accessibilityLabel("\(metric) utilization history")
        .accessibilityValue(accessibilitySummary)
    }

    private var visibleSamples: [UInt8?] {
        alignedToHistorySlots(samples, slots: slots ?? utilizationHistorySlots)
    }

    /// `GPU utilization over the last 15 minutes: 30 samples from 45 to 95
    /// percent, 3 missing` while live; when last-known, omits "the last" and
    /// names the observation time when known. Time before the first sample is
    /// not missing data.
    private var accessibilitySummary: String {
        let recorded = visibleSamples.drop { $0 == nil }
        let known = recorded.compactMap { $0 }
        let gaps = recorded.count - known.count
        guard let low = known.min(), let high = known.max() else { return "no samples" }
        let range = "\(known.count) samples from \(low) to \(high) percent" + (gaps > 0 ? ", \(gaps) missing" : "")
        if live {
            return slots == nil ? range : "\(metric) utilization over the last 15 minutes: \(range)"
        }
        let suffix = asOfUnix.map { formatObservedAt($0) } ?? "last known"
        return slots == nil ? "\(range), \(suffix)" : "\(metric) utilization over 15 minutes, \(suffix): \(range)"
    }
}

/// Nodes reporting telemetry out of the nodes expected: one cell per node
/// (filled = reporting) for up to four nodes, and the count. A job that is
/// not observed live gets no state colour.
struct NodeCells: View {
    let observed: Int
    let expected: Int
    let live: Bool
    let pal: DesignPalette

    /// More cells than this do not fit the column; the count alone is shown.
    static let maxCells = 4

    var body: some View {
        let reporting = live ? pal.healthyFill : pal.textMuted
        let silent = live ? pal.degradedLabel : pal.textMuted
        VStack(alignment: .leading, spacing: TelemetryStrip.Row.spacing) {
            MetricCaption(text: "NODES", pal: pal)
            HStack(spacing: 3) {
                if expected > 0 {
                    if expected <= Self.maxCells {
                        ForEach(0..<expected, id: \.self) { index in
                            let ok = index < observed
                            RoundedRectangle(cornerRadius: 1.5)
                                .fill(ok ? reporting : Color.clear)
                                .overlay(
                                    RoundedRectangle(cornerRadius: 1.5)
                                        .strokeBorder(ok ? Color.clear : silent, lineWidth: 1)
                                )
                                .frame(width: 7, height: 7)
                        }
                    }
                    Text("\(observed)/\(expected)")
                        .font(.system(size: 11.5, weight: .semibold))
                        .monospacedDigit()
                        .foregroundStyle(!live ? pal.textMuted : (observed < expected ? pal.degradedLabel : pal.textPrimary))
                } else {
                    Text("—")
                        .font(.system(size: 11.5, weight: .semibold))
                        .foregroundStyle(pal.textMuted)
                }
            }
            .fixedSize()
            .frame(height: TelemetryStrip.Row.value, alignment: .bottomLeading)
        }
        .accessibilityElement(children: .ignore)
        .accessibilityLabel("Nodes reporting")
        .accessibilityValue(expected > 0 ? "\(observed) of \(expected)" : "unknown")
    }
}

// MARK: Insights

/// The job's leading pattern finding on one line under the telemetry: what
/// the telemetry looks like, not a problem to act on. It stays quieter than
/// the degraded note and the alert line (no background, no border, neutral
/// text); only the glyph turns amber for a `warn` or `critical` finding. On
/// a card that is not observed live the whole line is muted.
struct InsightRow: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let snapshotGeneratedAt: UInt64?
    let pal: DesignPalette

    var body: some View {
        let insights = job.insights
        let headline = insights.first?.headline ?? ""
        let live = freshness == .live
        let asOf = job.telemetry?.historyEndUnix ?? job.observedAtUnix ?? snapshotGeneratedAt
        HStack(alignment: .firstTextBaseline, spacing: 6) {
            Image(systemName: "waveform.path.ecg")
                .font(.system(size: 10))
                .foregroundStyle(glyphColor(insights.first?.level ?? .info, live: live))
            Text(headline)
                .font(.system(size: 11))
                .monospacedDigit()
                .foregroundStyle(live ? pal.textSecondary : pal.textMuted)
                .lineLimit(1)
                .truncationMode(.tail)
                .help(headline)
            if insights.count > 1 {
                Text("+\(insights.count - 1)")
                    .font(.system(size: 10, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(pal.textMuted)
                    .fixedSize()
                    .help(insights.dropFirst().map(\.headline).joined(separator: "\n"))
            }
            Spacer(minLength: 4)
            if let window = job.insightWindowShort {
                let windowHelp: String = {
                    if live { return "Seen in the \(job.insightWindow ?? window) of telemetry" }
                    if let asOf { return "Seen in \(window) of telemetry, \(formatObservedAt(asOf))" }
                    return "Seen in \(window) of last-known telemetry"
                }()
                Text(window)
                    .font(.system(size: 10, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(pal.textMuted)
                    .fixedSize()
                    .help(windowHelp)
            }
        }
        .accessibilityElement(children: .ignore)
        .accessibilityLabel("Insight")
        .accessibilityValue(job.insightAccessibilityValue ?? "")
    }

    /// Amber (never the action colour) for `warn` and `critical`, neutral
    /// for `info`, muted for a last-known finding.
    private func glyphColor(_ level: PatternFindingBrief.Level, live: Bool) -> Color {
        if !live { return pal.textMuted }
        return level == .info ? pal.textSecondary : pal.degradedLabel
    }
}

/// Every pattern finding of the job in the expanded card: its title and what
/// to try (the full explanation is the tooltip), under a heading that names the telemetry span they
/// were computed over (`INSIGHTS · LAST 15 MIN` while live, or
/// `INSIGHTS · 15 MIN · AS OF HH:MM` when last-known).
struct InsightsSection: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let snapshotGeneratedAt: UInt64?
    let pal: DesignPalette

    var body: some View {
        let live = freshness == .live
        let heading = job.insightsHeading(live: live, fallbackTimestampUnix: snapshotGeneratedAt)
        VStack(alignment: .leading, spacing: 8) {
            Text(heading)
                .font(.system(size: 10, weight: .semibold))
                .kerning(0.7)
                .monospacedDigit()
                .foregroundStyle(pal.textSecondary)
            ForEach(Array(job.insights.enumerated()), id: \.offset) { _, finding in
                VStack(alignment: .leading, spacing: 2) {
                    // Secondary on inset when last-known (never muted prose on
                    // light surfaceInset, keeping >= 4.5:1 contrast).
                    Text(finding.heading)
                        .font(.system(size: 11.5, weight: .medium))
                        .monospacedDigit()
                        .foregroundStyle(live ? pal.textPrimary : pal.textSecondary)
                        .fixedSize(horizontal: false, vertical: true)
                    if let remedy = finding.suggestedRemedy {
                        TryLine(text: remedy, pal: pal)
                    }
                }
                .help(finding.summary)
                .accessibilityElement(children: .combine)
                .accessibilityHint(finding.summary)
            }
        }
        .padding(12)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(RoundedRectangle(cornerRadius: 10, style: .continuous).fill(pal.surfaceInset))
    }
}

/// `Try  Increase DataLoader workers …`: what to change, set apart from what
/// was observed.
struct TryLine: View {
    let text: String
    var lineLimit: Int?
    let pal: DesignPalette

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: 6) {
            Text("Try")
                .font(.system(size: 10.5, weight: .bold))
            Text(text)
                .font(.system(size: 11))
                .lineLimit(lineLimit)
                .fixedSize(horizontal: false, vertical: true)
                .textSelection(.enabled)
                .help(text)
        }
        .foregroundStyle(pal.textPrimary)
    }
}

// MARK: Failure details

struct WhatHappenedGrid: View {
    let job: JobCardSnapshot
    let postMortem: PostMortemSnapshot
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            Text("WHAT HAPPENED")
                .font(.system(size: 10, weight: .semibold))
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
                            .font(.system(size: 11, design: .monospaced))
                    }
                }
                // Records that contradict each other put the rest in doubt.
                if let check = postMortem.recordsCheck, !check.hasPrefix("OK") {
                    row("Records check") { Text(check) }
                }
                if let fix = postMortem.fix, fix != job.suggestedRemedy,
                   let next = postMortem.fixCommand ?? qualifiedNextCommand(fix, for: job)
                {
                    // Shown and copied as it must run for this job: in its
                    // project folder, against its profile and login host,
                    // as the poller resolved it when it did.
                    row("Next") {
                        // The copy button drops below the command rather than
                        // forcing a line break inside a flag (`--job-` / `id`).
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
                            .font(.system(size: 10, weight: .bold))
                            .rotationEffect(.degrees(showsMore ? 90 : 0))
                        Text("More evidence")
                            .font(.system(size: 10.5, weight: .medium))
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
        .background(RoundedRectangle(cornerRadius: 10, style: .continuous).fill(pal.surfaceInset))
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
                .font(.system(size: 10.5, weight: .medium))
                .foregroundStyle(pal.textSecondary)
                .gridColumnAlignment(.leading)
            content()
                .font(.system(size: 11.5))
                .monospacedDigit()
                .foregroundStyle(pal.textPrimary)
                .fixedSize(horizontal: false, vertical: true)
                .textSelection(.enabled)
        }
    }

    /// Sized so `hpc-compose debug --job-id 12345678` stays on one line in the
    /// value column of the 380 pt popover.
    ///
    /// A long command wraps between words only: its hyphens are drawn as
    /// non-breaking ones, so `hpc-compose` and `--accounting` never split.
    /// What is drawn is therefore not selectable; the copy button copies the
    /// command itself.
    private func nextCommandText(_ next: String) -> some View {
        Text(next.replacingOccurrences(of: "-", with: "\u{2011}"))
            .font(.system(size: 10.5, design: .monospaced))
            .foregroundStyle(pal.textPrimary)
            .textSelection(.disabled)
            .accessibilityLabel(next)
    }

    private func copyNextButton() -> some View {
        Button {
            vm.copyNextCommand(postMortem, job: job)
        } label: {
            Image(systemName: "doc.on.doc")
                .font(.system(size: 11))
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
                    .font(.system(size: 10.5, design: .monospaced))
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
                            .font(.system(size: 11, weight: row.collateral ? .regular : .semibold, design: .monospaced))
                            .foregroundStyle(row.collateral ? pal.textSecondary : pal.textPrimary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                        Spacer(minLength: 4)
                        if row.tsUnix > 0 {
                            Text(clockTime(row.tsUnix))
                                .font(.system(size: 10, design: .monospaced))
                                .foregroundStyle(pal.textSecondary)
                                .fixedSize()
                        }
                    }
                    let detail = detail(row)
                    if !detail.isEmpty {
                        Text(detail)
                            .font(.system(size: 10.5))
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

/// Local wall-clock time of a Unix timestamp in the user's locale
/// (`14:02:11`, or `2:02:11 PM` on 12-hour clocks).
func clockTime(_ unix: UInt64) -> String {
    Date(timeIntervalSince1970: TimeInterval(unix)).formatted(date: .omitted, time: .standard)
}

// MARK: Services

struct ServicesList: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    @ObservedObject var vm: BarViewModel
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
        .background(RoundedRectangle(cornerRadius: 10, style: .continuous).fill(pal.surfaceInset))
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
    @ObservedObject var vm: BarViewModel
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
    static let nameFont = NSFont.monospacedSystemFont(ofSize: 11.5, weight: .medium)
    static let nameCharacterWidth = ("0" as NSString).size(withAttributes: [.font: nameFont]).width

    var body: some View {
        let service = entry.service
        let actions = vm.actions(for: job)
        let shellAllowed = actions.canShell(service)
        let logsAllowed = actions.logsUnavailable == nil
        attachServiceActions(service, canShell: shellAllowed, logs: logsAllowed, handoffs: actions.handoffsAllowed) {
            HStack(spacing: 4) {
                // The first row that fits: every fact beside the whole name
                // (the GPU count never costs the name a character), then
                // fewer facts beside `nameFloor` characters of it, the name
                // taking what is left. When not even the last one fits, the
                // name is cut further, or, for a waiting service, the
                // `waiting for …` text is.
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
                RoundedRectangle(cornerRadius: 6, style: .continuous)
                    .fill(pal.healthyFill)
                    .opacity(vm.freshlyReady.contains(GoodNews.serviceKey(job: job, service: service.name)) ? 0.22 : 0)
            )
            .contentShape(Rectangle())
        }
    }

    /// The `⋯` menu with the service's actions: always in the same place,
    /// reachable with Tab and opened with Space.
    private func actionsMenu(_ service: ServiceBrief, canShell: Bool, logs: Bool, handoffs: Bool) -> some View {
        Menu {
            menuItems(service, canShell: canShell, logs: logs, handoffs: handoffs)
        } label: {
            Image(systemName: "ellipsis")
                .font(.system(size: 10.5, weight: .semibold))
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
            vm.open("logs", job: job, service: service.name)
        }
        .disabled(!logs || !handoffs)
        if canShell {
            Button("Shell next to \(service.name)") {
                vm.open("shell", job: job, service: service.name)
            }
        }
        Button("Copy logs command") {
            vm.copyCommand("logs", job: job, service: service.name)
        }
        .disabled(!logs || !handoffs)
    }

    @ViewBuilder
    private func attachServiceActions<Content: View>(
        _ service: ServiceBrief,
        canShell: Bool,
        logs: Bool,
        handoffs: Bool,
        @ViewBuilder content: () -> Content
    ) -> some View {
        let base = content()
            .contextMenu { menuItems(service, canShell: canShell, logs: logs, handoffs: handoffs) }
            .accessibilityElement(children: .contain)
        if !handoffs {
            base
        } else if logs && canShell {
            base
                .accessibilityAction(named: Text("Logs for \(service.name)")) {
                    vm.open("logs", job: job, service: service.name)
                }
                .accessibilityAction(named: Text("Copy logs command for \(service.name)")) {
                    vm.copyCommand("logs", job: job, service: service.name)
                }
                .accessibilityAction(named: Text("Shell next to \(service.name)")) {
                    vm.open("shell", job: job, service: service.name)
                }
        } else if logs {
            base
                .accessibilityAction(named: Text("Logs for \(service.name)")) {
                    vm.open("logs", job: job, service: service.name)
                }
                .accessibilityAction(named: Text("Copy logs command for \(service.name)")) {
                    vm.copyCommand("logs", job: job, service: service.name)
                }
        } else if canShell {
            base
                .accessibilityAction(named: Text("Shell next to \(service.name)")) {
                    vm.open("shell", job: job, service: service.name)
                }
        } else {
            base
        }
    }

    /// One service row, keeping `room` for the service name.
    private func row<Trailing: View>(
        _ service: ServiceBrief,
        name room: NameRoom = .floor,
        @ViewBuilder trailing: () -> Trailing
    ) -> some View {
        // Only a name longer than the floor is ever cut.
        let floorWidth: CGFloat? = room != .whole && service.name.count > Self.nameFloor
            ? (CGFloat(Self.nameFloor) * Self.nameCharacterWidth).rounded(.up)
            : nil
        let pinned = room == .pinnedToFloor
        return HStack(spacing: 6) {
            if entry.depth > 0 {
                // `═▶` once every dependency is settled, `┄▶` while one is not.
                Text(entry.dependenciesSettled ? "═▶" : "┄▶")
                    .font(.system(size: 10, design: .monospaced))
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
                // The ideal width is what `ViewThatFits` reserves for the
                // name; unless pinned, the name itself still grows to its
                // full width when the row has room.
                .frame(
                    minWidth: pinned ? floorWidth : nil,
                    idealWidth: floorWidth,
                    maxWidth: pinned ? floorWidth : nil,
                    alignment: .leading
                )
            if let readiness = service.readinessDisplay {
                Text(readiness)
                    .font(.system(size: 10.5, design: .monospaced))
                    // Green only while the probe is being answered: not on a
                    // card that is not updating, nor after the job has ended.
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
                    .font(.system(size: 10.5, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(pal.degradedLabel)
                    .help("\(service.restarts) restarts")
                    .fixedSize()
            }
            if let code = service.exitCode, ["exited", "failed", "stopped"].contains(service.status) {
                // Compact so the service name keeps its room; the decoded
                // signal is in the tooltip, the headline, and WHAT HAPPENED.
                Text("exit \(code)")
                    .font(.system(size: 10.5, design: .monospaced))
                    .foregroundStyle(code == 0 || service.status == "stopped" ? pal.textSecondary : pal.actionLabel)
                    .help(formatExitStatus(code))
                    .fixedSize()
            } else if service.exitedWithUnknownCode {
                Text("exit ?")
                    .font(.system(size: 10.5, design: .monospaced))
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
                // Stands in for the node of a service that has not started.
                // It never gives way; in the tightest row the dependency's
                // name is cut instead, and the `+1` stays.
                HStack(spacing: 3) {
                    Text(waiting)
                        .lineLimit(1)
                        .truncationMode(.tail)
                        .fixedSize(horizontal: facts != .withoutGpuCountAndNode, vertical: false)
                    if let more = service.waitingMoreLabel {
                        Text(more).fixedSize()
                    }
                }
                .font(.system(size: 10.5))
                .monospacedDigit()
                .foregroundStyle(pal.textSecondary)
                .help(service.waitingHelp)
                .accessibilityElement(children: .combine)
            } else if facts != .withoutGpuCountAndNode, let node = service.node {
                Text(node)
                    .font(.system(size: 10.5, design: .monospaced))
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
                // The raised tone of the readiness pill: a track that shows
                // on the inset surface.
                Rectangle().fill(pal.surfaceCard)
                Rectangle()
                    .fill(lastKnown ? pal.textMuted : pal.healthyFill)
                    .frame(width: Self.meterWidth * percent / 100)
            }
            .frame(width: Self.meterWidth, height: 4)
            .clipShape(Capsule())
            // As wide as the widest reading, so meters line up down the list.
            Text("100%")
                .hidden()
                .overlay(alignment: .trailing) {
                    // Secondary, not muted: this is the inset surface.
                    Text(reading).foregroundStyle(lastKnown ? pal.textSecondary : pal.textPrimary)
                }
                .font(.system(size: 10.5, weight: .medium))
                .monospacedDigit()
            if let count {
                Text("· \(count)")
                    .font(.system(size: 10.5))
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
    /// The job was not observed by the last poll: the glyph keeps its shape
    /// (a running service turns into a ring) and gives up its state colour.
    let lastKnown: Bool
    /// The job has ended. A service last seen running or starting is drawn
    /// as a last-known value, since nothing runs any more; exit marks keep
    /// their colour.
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
                // An exit without a recorded code is neither a success nor
                // a failure.
                guard let code = service.exitCode else { return ("?", pal.textSecondary) }
                return code == 0 ? ("✓", pal.textSecondary) : ("✗", pal.actionLabel)
            case "failed": return ("✗", pal.actionLabel)
            case "stopped": return ("■", pal.textMuted)
            // Unknown, like every value that was not observed.
            default: return ("—", pal.textMuted)
            }
        }()
        let words = service.exitedWithUnknownCode ? "exited, exit code unknown" : service.status
        Text(glyph)
            .font(.system(size: 10.5, weight: .bold))
            .foregroundStyle(hollow ? pal.textMuted : stateColor)
            .frame(width: 12)
            .accessibilityLabel(hollow ? "\(words), last known" : words)
    }
}

/// The further actions in the drawer, all derived from `JobActions`: Logs,
/// Copy (the command the card's main button opens), the dismissal when the
/// card itself does not show it, and at the trailing edge the one action that
/// changes the job (Stop…, Withdraw…, or Rerun…), disabled with the reason
/// when it cannot run.
struct JobActionsRow: View {
    let job: JobCardSnapshot
    let showsDismissal: Bool
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let actions = vm.actions(for: job)
        // Omit Logs when unavailable for this job's lifecycle/backend (e.g.
        // queued jobs have no logs yet); keep preview-disabled Logs on example
        // jobs that normally offer logs.
        let showLogs = actions.primary != "logs"
            && (actions.logsUnavailable == nil || (!actions.handoffsAllowed && job.offeredActions.contains("logs")))
        let hasDismissal = showsDismissal && vm.dismissal(for: job) != nil
        ViewThatFits(in: .horizontal) {
            HStack(spacing: 6) {
                if showLogs { logsButton(actions) }
                copyCommandButton(actions)
                if hasDismissal { DismissalButton(job: job, vm: vm, pal: pal) }
                Spacer(minLength: 0)
                changeButton(actions)
            }
            VStack(alignment: .leading, spacing: 6) {
                HStack(spacing: 6) {
                    if showLogs { logsButton(actions) }
                    copyCommandButton(actions)
                    Spacer(minLength: 0)
                    if !hasDismissal { changeButton(actions) }
                }
                if hasDismissal {
                    HStack(spacing: 6) {
                        DismissalButton(job: job, vm: vm, pal: pal)
                        Spacer(minLength: 0)
                        changeButton(actions)
                    }
                }
            }
        }
        .buttonStyle(CardButtonStyle(pal: pal))
    }

    private func logsButton(_ actions: JobActions) -> some View {
        Button("Logs") { vm.open("logs", job: job) }
            .disabled(actions.logsUnavailable != nil)
            .help(actions.logsUnavailable ?? "Open the job's logs in Terminal (⌘L)")
    }

    private func copyCommandButton(_ actions: JobActions) -> some View {
        Button("Copy Command") { vm.copyCommand(actions.primary, job: job) }
            .disabled(!actions.handoffsAllowed)
            .help(actions.handoffsAllowed ? "Copy the \(actions.primary) command for this job" : actions.primaryHelp)
    }

    @ViewBuilder
    private func changeButton(_ actions: JobActions) -> some View {
        if let title = actions.changeTitle {
            let rerunning = actions.change == .rerun && vm.rerunningJobIds.contains(job.id)
            Button(title) { vm.change(job) }
                .disabled(actions.changeUnavailable != nil || rerunning)
                .help(rerunning ? "Preparing rerun confirmation for job \(job.jobId)…" : actions.changeHelp)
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
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let expanded = vm.expandedArrayIds.contains(group.id)
        let (flagged, others) = splitArrayTasks(shown)
        VStack(alignment: .leading, spacing: 8) {
            VStack(alignment: .leading, spacing: 3) {
                HStack(alignment: .center, spacing: 8) {
                    Image(systemName: group.failed.isEmpty ? "square.stack.3d.up" : "square.stack.3d.up.trianglebadge.exclamationmark")
                        .font(.system(size: 12, weight: .semibold))
                        .foregroundStyle(group.failed.isEmpty ? pal.textSecondary : pal.actionLabel)
                        .frame(width: 16)
                        .accessibilityHidden(true)
                    Text(group.displayName)
                        .font(.system(size: 13, weight: .semibold))
                        .foregroundStyle(pal.textPrimary)
                        .lineLimit(1)
                        .truncationMode(.middle)
                    Spacer(minLength: 6)
                    Text("array \(group.parentId)")
                        .font(.system(size: 11, weight: .medium, design: .monospaced))
                        .foregroundStyle(pal.textPrimary)
                        .fixedSize()
                        .textSelection(.enabled)
                }
                Text("\(group.locationLine) · \(group.tasks.count) tasks")
                    .font(.system(size: 10.5, design: .monospaced))
                    .foregroundStyle(pal.textSecondary)
                    .lineLimit(2)
                    .padding(.leading, 24)
                Text(group.summary)
                    .font(.system(size: 11.5, weight: .medium))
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
                            .font(.system(size: 10, weight: .bold))
                            .rotationEffect(.degrees(expanded ? 90 : 0))
                        Text(flagged.isEmpty ? "\(others.count) tasks" : "\(others.count) other tasks")
                            .font(.system(size: 11.5, weight: .medium))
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
        .background(RoundedRectangle(cornerRadius: 14, style: .continuous).fill(pal.surfaceInset))
        .overlay(
            RoundedRectangle(cornerRadius: 14, style: .continuous)
                .strokeBorder(group.failed.isEmpty ? pal.borderHairline : pal.actionFill.opacity(0.45), lineWidth: 1)
        )
    }
}
