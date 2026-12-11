import AppKit
import HpcComposeBarCore
import SwiftUI

/// One job. Finished failures collapse to a factual summary; running jobs
/// show walltime, telemetry, at most one insight line, and a services
/// drawer, plus one alert line when they need action; other finished jobs
/// stay compact.
struct JobCardView: View {
    let job: JobCardSnapshot
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    private var expanded: Bool { vm.expandedJobIds.contains(job.id) }
    private var isFailure: Bool { job.usesFailureLayout }
    private var freshness: Freshness { vm.effectiveFreshness(for: job) }
    private var snapshotGeneratedAt: UInt64? { vm.snapshot?.generatedAtUnix }
    /// The drawer explains what happened whenever failure evidence exists,
    /// also for a job that is still running.
    private var failureDetails: PostMortemSnapshot? {
        job.attention == .actionRequired ? job.postMortem : nil
    }

    var body: some View {
        let effectiveFreshness = freshness
        let generatedAt = snapshotGeneratedAt
        VStack(alignment: .leading, spacing: 10) {
            CardTitleRow(job: job, freshness: effectiveFreshness, pal: pal)
            if !job.terminal, let elapsed = job.wallElapsedSeconds {
                WalltimeRow(job: job, freshness: effectiveFreshness, elapsed: elapsed, pal: pal)
            }
            if isFailure {
                HStack(alignment: .firstTextBaseline, spacing: 10) {
                    alertLine(job.failureHeadline)
                    Spacer(minLength: 0)
                    if let elapsed = job.wallElapsedSeconds {
                        Text("ran \(formatDuration(elapsed))")
                            .font(.system(size: 11, weight: .medium))
                            .monospacedDigit()
                            .foregroundStyle(pal.textMuted)
                            .fixedSize()
                            .accessibilityLabel("Ran for \(formatDuration(elapsed))")
                    }
                }
            } else if !job.terminal {
                if let line = job.liveActionLine {
                    alertLine(line)
                } else if job.attention == .degraded {
                    DegradedNote(job: job, pal: pal)
                }
                TelemetryStrip(job: job, freshness: effectiveFreshness, snapshotGeneratedAt: generatedAt, pal: pal)
                if !job.insights.isEmpty {
                    InsightRow(job: job, freshness: effectiveFreshness, snapshotGeneratedAt: generatedAt, pal: pal)
                }
            } else {
                HStack(spacing: 6) {
                    Text(job.headline)
                        .font(.system(size: 11.5))
                        .monospacedDigit()
                        .foregroundStyle(pal.textSecondary)
                        .lineLimit(2)
                    Spacer(minLength: 4)
                    if let elapsed = job.wallElapsedSeconds {
                        Text(formatDuration(elapsed))
                            .font(.system(size: 11, weight: .medium))
                            .monospacedDigit()
                            .foregroundStyle(pal.textMuted)
                    }
                }
            }
            disclosure(freshness: effectiveFreshness)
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
                    JobActionsRow(job: job, vm: vm, pal: pal)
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
        .accessibilityElement(children: .contain)
    }

    /// The one line of prose that takes the action colour: what failed, or
    /// why a running job needs action.
    private func alertLine(_ text: String) -> some View {
        Text(breakingBetweenClauses(text))
            .font(.system(size: 12, weight: .medium))
            .monospacedDigit()
            .foregroundStyle(pal.actionLabel)
            .fixedSize(horizontal: false, vertical: true)
            .textSelection(.enabled)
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
        let services = "\(count) Service\(count == 1 ? "" : "s")"
        let title: String = {
            if failureDetails != nil { return count > 0 ? "Details & \(services)" : "Details" }
            if count > 0 { return job.terminal ? "\(services) · last observed" : services }
            return "Actions"
        }()
        return Button {
            withAnimation(vm.motionAllowed ? .spring(response: 0.3, dampingFraction: 0.86) : nil) {
                if expanded {
                    vm.expandedJobIds.remove(job.id)
                } else {
                    vm.expandedJobIds.insert(job.id)
                }
            }
        } label: {
            HStack(spacing: 6) {
                Image(systemName: "chevron.right")
                    .font(.system(size: 9, weight: .bold))
                    .rotationEffect(.degrees(expanded ? 90 : 0))
                Text(title)
                    .font(.system(size: 11.5, weight: .medium))
                Spacer(minLength: 4)
                if !isFailure, !job.terminal, count > 0 {
                    let settled = job.serviceRows.filter(\.isSettled).count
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
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .accessibilityLabel(title)
        .accessibilityValue(expanded ? "expanded" : "collapsed")
    }
}

struct CardTitleRow: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let pal: DesignPalette

    var body: some View {
        HStack(spacing: 8) {
            JobStatusGlyph(job: job, freshness: freshness, pal: pal)
                .frame(width: 16)
            Text(job.displayName)
                .font(.system(size: 13, weight: .semibold))
                .foregroundStyle(pal.textPrimary)
                .lineLimit(1)
                .truncationMode(.middle)
                .help(job.displayName)
            Spacer(minLength: 6)
            Text("\(job.clusterLabel) · \(job.jobId)")
                .font(.system(size: 10.5, weight: .medium, design: .monospaced))
                .foregroundStyle(pal.textSecondary)
                .padding(.horizontal, 7)
                .padding(.vertical, 2)
                .background(Capsule().fill(pal.surfaceInset))
                .fixedSize()
        }
    }
}

struct JobStatusGlyph: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let pal: DesignPalette

    var body: some View {
        let hollow = freshness.isHollow
        let (symbol, size, color): (String, CGFloat, Color) = {
            switch job.attention {
            case .actionRequired:
                return (hollow ? "xmark.octagon" : "xmark.octagon.fill", 13, hollow ? pal.textMuted : pal.actionFill)
            case .degraded:
                return (hollow ? "exclamationmark.triangle" : "exclamationmark.triangle.fill", 12,
                        hollow ? pal.textMuted : pal.degradedLabel)
            case .healthy:
                return (hollow ? "circle" : "circle.fill", 9, hollow ? pal.textMuted : pal.healthyFill)
            case .progressing:
                return (hollow ? "circle" : "circle.lefthalf.filled", 10, hollow ? pal.textMuted : pal.textPrimary)
            case .completed:
                return ("checkmark.circle.fill", 12.5, pal.textSecondary)
            case .none:
                return ("circle.fill", 5, pal.textMuted)
            }
        }()
        Image(systemName: symbol)
            .font(.system(size: size, weight: .semibold))
            .foregroundStyle(color)
            .accessibilityLabel(job.attention.rawValue.replacingOccurrences(of: "_", with: " "))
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
                let isDegradedBar = freshness == .live
                    && job.attention != .actionRequired
                    && pressure != .critical
                    && (job.attention == .degraded || pressure == .warning)
                ProgressCapsule(
                    fraction: fraction,
                    color: barColor(pressure),
                    keyline: isDegradedBar ? pal.degradedKeyline : .clear,
                    track: pal.surfaceInset
                )
                .frame(height: 4)
            }
        }
    }

    /// Last-known walltime must not look live, so a job that is not observed
    /// live gets no state colour. From 90 % of the limit the bar takes the
    /// action colour whatever the job's attention is; from 75 % the warning.
    private func barColor(_ pressure: WalltimePressure) -> Color {
        if freshness != .live { return pal.textMuted.opacity(0.7) }
        if job.attention == .actionRequired || pressure == .critical { return pal.actionFill }
        if job.attention == .degraded || pressure == .warning { return pal.degradedFill }
        return pal.healthyFill
    }

    private func labelColor(_ pressure: WalltimePressure) -> Color {
        if freshness != .live { return pal.textMuted }
        return pressure == .critical ? pal.actionLabel : pal.textSecondary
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
                if !detail.isEmpty {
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
        .accessibilityElement(children: .combine)
    }
}

// MARK: Telemetry

/// GPU (or CPU), its history, memory, power, and node coverage in fixed
/// columns and two fixed rows (captions, then values), so the numbers line up
/// from card to card. An unknown value is `—`, never 0. For a job that is
/// not observed live every value is muted, the history loses its colour, and
/// a caption says when the numbers were read.
struct TelemetryStrip: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let snapshotGeneratedAt: UInt64?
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
        static let caption: CGFloat = 10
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
        VStack(alignment: .trailing, spacing: 5) {
            HStack(alignment: .top, spacing: Column.spacing) {
                MetricCell(
                    caption: showsCpu ? "CPU" : "GPU",
                    value: load.map { String(format: "%.0f%%", $0) },
                    live: live,
                    pal: pal
                )
                .contentTransition(.numericText(value: load ?? 0))
                .frame(width: Column.gpu, alignment: .leading)
                ZStack(alignment: .leading) {
                    history(metric: showsCpu ? "CPU" : "GPU", live: live)
                }
                .frame(maxWidth: .infinity, alignment: .leading)
                ZStack(alignment: .leading) {
                    if usesGpu {
                        MetricCell(
                            caption: "VRAM GiB",
                            value: telemetry?.vramUsedGib.map {
                                formatGiBValue(used: $0, total: telemetry?.vramTotalGib)
                            },
                            live: live,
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
                            live: live,
                            pal: pal
                        )
                    }
                }
                .frame(width: Column.power, alignment: .leading)
                NodeCells(observed: job.observedNodes, expected: job.expectedNodes, live: live, pal: pal)
                    .frame(width: Column.nodes, alignment: .leading)
            }
            .frame(height: Row.both)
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

    /// The history column. With a known slot spacing the sparkline sits in
    /// the value row under a caption naming the time it spans (`2.5 MIN`);
    /// without one it fills both rows and carries no caption. A job without
    /// samples leaves the column empty.
    @ViewBuilder
    private func history(metric: String, live: Bool) -> some View {
        let samples = job.utilizationHistory
        if samples.contains(where: { $0 != nil }) {
            let span = job.historySpan
            let asOf = job.telemetry?.historyEndUnix ?? job.observedAtUnix ?? snapshotGeneratedAt
            let sparkline = Sparkline(
                samples: samples,
                metric: metric,
                span: span,
                live: live,
                asOfUnix: asOf,
                color: live ? pal.healthyFill : pal.textMuted,
                gapColor: pal.textMuted
            )
            if let span {
                let captionHelp: String = {
                    if live { return "\(metric) utilization over the last \(span.spoken)" }
                    if let asOf {
                        return "\(metric) utilization over \(span.spoken), \(formatObservedAt(asOf))"
                    }
                    return "\(metric) utilization over \(span.spoken) (last known)"
                }()
                VStack(alignment: .leading, spacing: Row.spacing) {
                    MetricCaption(text: span.caption, pal: pal)
                        .help(captionHelp)
                        .accessibilityHidden(true)
                    sparkline.frame(height: Row.value)
                }
            } else {
                sparkline.frame(height: Row.both)
            }
        }
    }
}

/// The small capitals over a telemetry value (`GPU`, `VRAM`, `2.5 MIN`), in
/// the caption row of the strip.
struct MetricCaption: View {
    let text: String
    let pal: DesignPalette

    var body: some View {
        Text(text)
            .font(.system(size: 8.5, weight: .semibold))
            .kerning(0.6)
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
            Text(value ?? "—")
                .font(.system(size: 11.5, weight: .semibold))
                .monospacedDigit()
                .foregroundStyle(value != nil && live ? pal.textPrimary : pal.textMuted)
                .lineLimit(1)
                .fixedSize()
                .frame(height: TelemetryStrip.Row.value, alignment: .bottomLeading)
        }
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(caption)
        .accessibilityValue(value ?? "unknown")
    }
}

/// Utilization history: contiguous runs as a line over a gradient fill;
/// telemetry gaps (`nil`) stay visibly empty instead of dropping to 0 %. The
/// width always stands for `utilizationHistorySlots` slots with the newest
/// sample at the trailing edge, so a short history starts further right and
/// the time scale is the same on every card.
struct Sparkline: View {
    let samples: [UInt8?]
    /// What was measured: `GPU` or `CPU`.
    let metric: String
    /// The time the full width spans, when the slot spacing is known.
    let span: HistorySpan?
    var live = true
    var asOfUnix: UInt64?
    let color: Color
    let gapColor: Color

    var body: some View {
        let samples = alignedToHistorySlots(self.samples)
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
            for (left, right) in zip(runs, runs.dropFirst()) {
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
                ctx.stroke(line, with: .color(color), style: StrokeStyle(lineWidth: 1.4, lineCap: .round, lineJoin: .round))
            }
        }
        .accessibilityElement()
        .accessibilityLabel("\(metric) utilization history")
        .accessibilityValue(accessibilitySummary)
    }

    /// `GPU utilization over the last 2.5 minutes: 30 samples from 45 to 95
    /// percent, 3 missing` while live; when last-known, omits "the last" and
    /// names the observation time when known.
    private var accessibilitySummary: String {
        let known = samples.compactMap { $0 }
        let gaps = samples.count - known.count
        guard let low = known.min(), let high = known.max() else { return "no samples" }
        let range = "\(known.count) samples from \(low) to \(high) percent" + (gaps > 0 ? ", \(gaps) missing" : "")
        if live {
            guard let span else { return range }
            return "\(metric) utilization over the last \(span.spoken): \(range)"
        }
        let suffix = asOfUnix.map { formatObservedAt($0) } ?? "last known"
        guard let span else { return "\(range), \(suffix)" }
        return "\(metric) utilization over \(span.spoken), \(suffix): \(range)"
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

/// Every pattern finding of the job in the expanded card: its title and the
/// full explanation, under a heading that names the telemetry span they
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
                .font(.system(size: 9.5, weight: .semibold))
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
                    if !finding.summary.isEmpty {
                        // Secondary, not muted: this is the inset surface.
                        Text(finding.summary)
                            .font(.system(size: 11))
                            .monospacedDigit()
                            .foregroundStyle(pal.textSecondary)
                            .fixedSize(horizontal: false, vertical: true)
                            .textSelection(.enabled)
                    }
                }
                .accessibilityElement(children: .combine)
            }
        }
        .padding(12)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(RoundedRectangle(cornerRadius: 10, style: .continuous).fill(pal.surfaceInset))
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
                .font(.system(size: 9.5, weight: .semibold))
                .kerning(0.7)
                .foregroundStyle(pal.textSecondary)
            Grid(alignment: .leadingFirstTextBaseline, horizontalSpacing: 12, verticalSpacing: 7) {
                row("State") {
                    VStack(alignment: .leading, spacing: 2) {
                        Text(breakingBetweenClauses(postMortem.outcome))
                        if let phase = postMortem.phaseAtFailure {
                            Text("phase \(phase)")
                                .foregroundStyle(pal.textSecondary)
                        }
                    }
                }
                if let first = job.firstFailure {
                    row("First failure") {
                        Text(breakingBetweenClauses(firstFailureText(first)))
                    }
                }
                if let evidence = postMortem.likelyCause {
                    row("Evidence") {
                        Text(evidence)
                            .font(.system(size: 11, design: .monospaced))
                    }
                }
                if !postMortem.eventChain.isEmpty {
                    row("Event chain") {
                        EventChainLines(lines: Array(postMortem.eventChain.suffix(5)), pal: pal)
                    }
                } else if !postMortem.timeline.isEmpty {
                    row("Event chain") {
                        EventChain(rows: postMortem.timeline, pal: pal)
                    }
                }
                if let rule = job.reasonKind {
                    row("Rule") {
                        Text(rule)
                            .font(.system(size: 11, design: .monospaced))
                    }
                }
                if let verdict = postMortem.verifyVerdict {
                    row("Verify") {
                        Text(verdict)
                    }
                }
                if let next = postMortem.fix {
                    row("Next") {
                        // The copy button drops below the command rather than
                        // forcing a line break inside a flag (`--job-` / `id`).
                        ViewThatFits(in: .horizontal) {
                            HStack(alignment: .firstTextBaseline, spacing: 6) {
                                nextCommandText(next)
                                copyNextButton(next)
                            }
                            VStack(alignment: .leading, spacing: 4) {
                                nextCommandText(next)
                                copyNextButton(next)
                            }
                        }
                    }
                }
            }
        }
        .padding(12)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(RoundedRectangle(cornerRadius: 10, style: .continuous).fill(pal.surfaceInset))
    }

    private func row<Content: View>(_ label: String, @ViewBuilder content: () -> Content) -> some View {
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
    private func nextCommandText(_ next: String) -> some View {
        Text(next)
            .font(.system(size: 10.5, design: .monospaced))
            .foregroundStyle(pal.textPrimary)
    }

    private func copyNextButton(_ next: String) -> some View {
        Button {
            vm.copyText(next)
        } label: {
            Image(systemName: "doc.on.doc")
                .font(.system(size: 10))
        }
        .buttonStyle(.borderless)
        .help("Copy command")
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

struct ServiceRow: View {
    let job: JobCardSnapshot
    let freshness: Freshness
    let entry: ServiceTreeEntry
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette
    @ViewState private var hovering = false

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

    private func canShell(_ service: ServiceBrief) -> Bool {
        !job.terminal && ["running", "ready", "starting"].contains(service.status)
    }

    var body: some View {
        let service = entry.service
        let shellAllowed = canShell(service)
        attachServiceActions(service, canShell: shellAllowed) {
            Group {
                if hovering {
                    row(service) { quickActions(service, canShell: shellAllowed) }
                } else {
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
                }
            }
            .padding(.horizontal, 10)
            .frame(height: 26)
            .contentShape(Rectangle())
            .onHover { hovering = $0 }
        }
    }

    @ViewBuilder
    private func attachServiceActions<Content: View>(
        _ service: ServiceBrief,
        canShell: Bool,
        @ViewBuilder content: () -> Content
    ) -> some View {
        let base = content()
            .contextMenu {
                Button("Logs for \(service.name)") {
                    vm.open("logs", job: job, service: service.name)
                }
                if canShell {
                    Button("Shell next to \(service.name)") {
                        vm.open("shell", job: job, service: service.name)
                    }
                }
                Button("Copy logs command") {
                    vm.copyCommand("logs", job: job, service: service.name)
                }
            }
            .accessibilityElement(children: .contain)
            .accessibilityAction(named: Text("Logs for \(service.name)")) {
                vm.open("logs", job: job, service: service.name)
            }
            .accessibilityAction(named: Text("Copy logs command for \(service.name)")) {
                vm.copyCommand("logs", job: job, service: service.name)
            }
        if canShell {
            base.accessibilityAction(named: Text("Shell next to \(service.name)")) {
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

    private func quickActions(_ service: ServiceBrief, canShell: Bool) -> some View {
        HStack(spacing: 2) {
            iconButton("doc.text", help: "Logs for \(service.name)") {
                vm.open("logs", job: job, service: service.name)
            }
            if canShell {
                iconButton("terminal", help: "Shell next to \(service.name)") {
                    vm.open("shell", job: job, service: service.name)
                }
            }
            iconButton("doc.on.doc", help: "Copy the logs command for \(service.name)") {
                vm.copyCommand("logs", job: job, service: service.name)
            }
        }
    }

    private func iconButton(_ symbol: String, help: String, action: @escaping () -> Void) -> some View {
        Button(action: action) {
            Image(systemName: symbol)
                .font(.system(size: 10.5, weight: .medium))
                .foregroundStyle(pal.textSecondary)
                .frame(width: 22, height: 20)
                .background(RoundedRectangle(cornerRadius: 5).fill(pal.surfaceCard))
        }
        .buttonStyle(.plain)
        .help(help)
        .accessibilityLabel(help)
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
                return (service.exitCode ?? 0) == 0 ? ("✓", pal.textSecondary) : ("✗", pal.actionLabel)
            case "failed": return ("✗", pal.actionLabel)
            case "stopped": return ("■", pal.textMuted)
            // Unknown, like every value that was not observed.
            default: return ("—", pal.textMuted)
            }
        }()
        Text(glyph)
            .font(.system(size: 10.5, weight: .bold))
            .foregroundStyle(hollow ? pal.textMuted : stateColor)
            .frame(width: 12)
            .accessibilityLabel(hollow ? "\(service.status), last known" : service.status)
    }
}

struct JobActionsRow: View {
    let job: JobCardSnapshot
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette
    @ViewState private var confirmingCancel = false

    var body: some View {
        let failure = job.attention == .actionRequired
        let primary = failure && job.terminal ? "debug" : (job.terminal ? "status" : "watch")
        let primaryTitle = ["debug": "Open Debug", "status": "Status", "watch": "Watch"][primary] ?? primary
        let primaryForeground = failure ? pal.actionLabel : pal.textPrimary
        let primaryBorder = failure ? pal.actionLabel.opacity(0.55) : pal.borderControl.opacity(0.75)
        HStack(spacing: 6) {
            Button(action: { vm.open(primary, job: job) }) {
                Text(primaryTitle)
                    .font(.system(size: 11, weight: .semibold))
                    .foregroundStyle(primaryForeground)
                    .padding(.horizontal, 10)
                    .frame(height: 22)
                    .background(RoundedRectangle(cornerRadius: 6, style: .continuous).fill(pal.surfaceCard))
                    .overlay(
                        RoundedRectangle(cornerRadius: 6, style: .continuous)
                            .strokeBorder(primaryBorder, lineWidth: 1)
                    )
                    .contentShape(Rectangle())
            }
            .buttonStyle(.plain)
            Button("Logs") { vm.open("logs", job: job) }
                .buttonStyle(.bordered)
                .controlSize(.small)
            Button("Copy") { vm.copyCommand(primary, job: job) }
                .buttonStyle(.bordered)
                .controlSize(.small)
                .help("Copy the \(primary) command")
            Spacer()
            Button(job.terminal ? "Rerun…" : "Cancel…") {
                if job.terminal {
                    vm.open("rerun", job: job)
                } else {
                    confirmingCancel = true
                }
            }
            .buttonStyle(.borderless)
            .font(.system(size: 11))
            .foregroundStyle(pal.textSecondary)
            .confirmationDialog(
                "Cancel job \(job.jobId) on \(job.clusterLabel)?",
                isPresented: $confirmingCancel,
                titleVisibility: .visible
            ) {
                Button("Cancel Job", role: .destructive) {
                    vm.open("cancel-graceful", job: job)
                }
                Button("Keep Running", role: .cancel) {}
            } message: {
                Text("Opens a terminal to run graceful cancel for job \(job.jobId) on \(job.clusterLabel) without --yes.")
            }
        }
    }
}
