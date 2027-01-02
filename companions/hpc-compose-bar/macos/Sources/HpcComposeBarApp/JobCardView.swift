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
    let vm: BarViewModel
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
                    .font(.system(size: DesignTypography.subhead))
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
        .background(RoundedRectangle(cornerRadius: DesignRadii.card, style: .continuous).fill(pal.surfaceCard))
        .overlay(
            RoundedRectangle(cornerRadius: DesignRadii.card, style: .continuous)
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
                .font(.system(size: DesignTypography.body, weight: .medium))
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
                    .font(.system(size: DesignTypography.caption, weight: .bold))
                    .rotationEffect(.degrees(expanded ? 90 : 0))
                Text(title)
                    .font(.system(size: DesignTypography.subhead, weight: .medium))
                Spacer(minLength: 4)
                if showsReadiness {
                    // A last-known count gets no state colour.
                    let color = freshness != .live
                        ? pal.textMuted
                        : (settled == count ? pal.healthyLabel : pal.degradedLabel)
                    Text("\(settled)/\(count) ready")
                        .font(.system(size: DesignTypography.footnote, weight: .medium))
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
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let actions = vm.actions(for: job)
        let alerts = !job.isAcknowledgedFailure && job.attention == .actionRequired
        Button(actions.primaryTitle) { vm.open(actions.primaryAction, job: job) }
            .buttonStyle(CardButtonStyle(pal: pal, tint: alerts ? pal.actionLabel : pal.textPrimary))
            .disabled(!actions.handoffsAllowed)
            .help(actions.handoffsAllowed ? "\(actions.primaryHelp) (↩)" : actions.primaryHelp)
    }
}

/// Mark as Seen or Snooze 1 Hour, where one applies.
struct DismissalButton: View {
    let job: JobCardSnapshot
    let vm: BarViewModel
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
                    .font(.system(size: DesignTypography.cardTitle, weight: .semibold))
                    .foregroundStyle(pal.textPrimary)
                    .lineLimit(1)
                    .truncationMode(.middle)
                    .help(job.displayName)
                    .layoutPriority(0)
                if isSnoozed, !job.terminal, let until = job.snoozedUntilUnix {
                    let words = "Alerts muted until \(clockTime(until)); a failure still alerts"
                    Image(systemName: "bell.slash")
                        .font(.system(size: DesignTypography.footnote))
                        .foregroundStyle(pal.textSecondary)
                        .help(words)
                        .accessibilityLabel(words)
                }
                Spacer(minLength: 6)
                Text(job.jobId)
                    .font(.system(size: DesignTypography.callout, weight: .medium, design: .monospaced))
                    .foregroundStyle(pal.textPrimary)
                    .fixedSize()
                    .layoutPriority(1)
                    .textSelection(.enabled)
                    .accessibilityLabel("job \(job.jobId)")
                if let onFold {
                    Button(action: onFold) {
                        Image(systemName: "chevron.up")
                            .font(.system(size: DesignTypography.caption, weight: .bold))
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
                    .font(.system(size: DesignTypography.footnote, design: .monospaced))
                    .foregroundStyle(pal.textSecondary)
                    .lineLimit(1)
                    .truncationMode(.middle)
                    .help(job.projectRoot.isEmpty ? job.locationLine : "\(job.locationLine)\n\(job.projectRoot)")
                if let array = job.arraySummary, !array.isEmpty {
                    Text("· \(array)")
                        .font(.system(size: DesignTypography.footnote))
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
                .font(.system(size: DesignTypography.footnote))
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
                return ("xmark.octagon", DesignTypography.cardTitle, pal.textSecondary, "failed, acknowledged")
            }
            switch job.attention {
            case .actionRequired where job.isNearWalltime:
                return (hollow ? "clock.badge.exclamationmark" : "clock.badge.exclamationmark.fill",
                        DesignTypography.cardTitle,
                        hollow ? pal.textMuted : pal.actionFill, "time limit near")
            case .actionRequired where !job.terminal:
                return (hollow ? "exclamationmark.octagon" : "exclamationmark.octagon.fill",
                        DesignTypography.cardTitle,
                        hollow ? pal.textMuted : pal.actionFill, "needs action")
            case .actionRequired:
                return (hollow ? "xmark.octagon" : "xmark.octagon.fill",
                        DesignTypography.cardTitle,
                        hollow ? pal.textMuted : pal.actionFill, "failed")
            case .degraded where job.isNearWalltime:
                return (hollow ? "clock.badge.exclamationmark" : "clock.badge.exclamationmark.fill",
                        DesignTypography.cardTitle,
                        hollow ? pal.textMuted : pal.degradedLabel, "time limit near")
            case .degraded:
                return (hollow ? "exclamationmark.triangle" : "exclamationmark.triangle.fill",
                        DesignTypography.body,
                        hollow ? pal.textMuted : pal.degradedLabel, "degraded")
            case _ where job.lifecycle == .queued:
                return (hollow ? "clock" : "clock.fill",
                        DesignTypography.subhead,
                        hollow ? pal.textMuted : pal.textSecondary, "queued")
            case .healthy:
                return (hollow ? "circle" : "circle.fill", 9, hollow ? pal.textMuted : pal.healthyFill, "running")
            case .progressing:
                return (hollow ? "circle" : "circle.lefthalf.filled",
                        DesignTypography.caption,
                        hollow ? pal.textMuted : pal.textPrimary, "starting")
            case .completed:
                return ("checkmark.circle.fill", DesignTypography.emptyTitle, pal.textSecondary, "completed")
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
                .font(.system(size: DesignTypography.footnote))
                .foregroundStyle(pal.degradedLabel)
                .accessibilityHidden(true)
            Text("In several projects · actions that change it are off")
                .font(.system(size: DesignTypography.footnote))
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
                .font(.system(size: DesignTypography.subhead, weight: .medium))
                .foregroundStyle(freshness == .live ? pal.textPrimary : pal.textSecondary)
                .fixedSize(horizontal: false, vertical: true)
                .textSelection(.enabled)
            Spacer(minLength: 4)
            if let limit = job.wallLimitSeconds, limit > 0 {
                Text("limit \(formatDuration(limit))")
                    .font(.system(size: DesignTypography.callout, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(pal.textMuted)
                    .fixedSize()
            }
        }
        .help(job.schedulerState)
        .accessibilityElement(children: .combine)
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
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let actions = vm.actions(for: job)
        // Omit Logs when unavailable for this job's lifecycle/backend (e.g.
        // queued jobs have no logs yet); keep preview-disabled Logs on example
        // jobs that normally offer logs.
        let showLogs = actions.primaryAction != .logs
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
        Button("Logs") { vm.open(.logs, job: job) }
            .disabled(actions.logsUnavailable != nil)
            .help(actions.logsUnavailable ?? "Open the job's logs in Terminal (⌘L)")
    }

    private func copyCommandButton(_ actions: JobActions) -> some View {
        Button("Copy Command") { vm.copyCommand(actions.primaryAction, job: job) }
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
