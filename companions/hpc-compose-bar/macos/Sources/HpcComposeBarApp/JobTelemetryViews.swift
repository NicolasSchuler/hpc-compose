import HpcComposeBarCore
import SwiftUI

// MARK: Walltime & degraded status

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
                        .font(.system(size: DesignTypography.caption, weight: .medium, design: .monospaced))
                        .foregroundStyle(pal.textSecondary)
                        .padding(.horizontal, 6)
                        .padding(.vertical, 1)
                        .background(RoundedRectangle(cornerRadius: DesignRadii.badge).fill(pal.surfaceInset))
                }
                Spacer(minLength: 4)
                Text(walltimeText)
                    .font(.system(size: DesignTypography.callout, weight: .medium))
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
func walltimeColor(_ pressure: WalltimePressure, freshness: Freshness, pal: DesignPalette) -> Color {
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
                .font(.system(size: DesignTypography.footnote))
                .foregroundStyle(pal.degradedLabel)
            VStack(alignment: .leading, spacing: 2) {
                Text(job.headline)
                    .font(.system(size: DesignTypography.subhead, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(pal.textPrimary)
                if !detail.isEmpty, expanded {
                    Text(detail)
                        .font(.system(size: DesignTypography.footnote))
                        .monospacedDigit()
                        .foregroundStyle(pal.textSecondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
            }
            Spacer(minLength: 0)
        }
        .padding(8)
        .background(RoundedRectangle(cornerRadius: DesignRadii.row, style: .continuous).fill(pal.degradedTint))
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
        let usesGpu = job.reportsGpuTelemetry
        let showsCpu = job.showsCpuTelemetry
        let load = showsCpu ? telemetry?.cpuUtilPct : gpu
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
                        .font(.system(size: DesignTypography.caption, weight: .medium))
                        .monospacedDigit()
                        .foregroundStyle(pal.textSecondary)
                }
                .help("The job was polled live, but this collector has not reported since. "
                    + (readings?.summary.map { "Readings: \($0)." } ?? ""))
            }
            if !live, let observedAt = job.observedAtUnix ?? snapshotGeneratedAt {
                Text(formatObservedAt(observedAt))
                    .font(.system(size: DesignTypography.caption, weight: .medium))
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

    private var readingsNote: String? {
        guard let readings else { return nil }
        if job.showsCpuTelemetry {
            guard readings.cpuExpired, let cpu = readings.cpu else { return nil }
            return readingAgeLine("CPU", cpu, nowUnix: readings.nowUnix)
        }
        guard readings.gpuExpired, let gpu = readings.gpu else { return nil }
        return readingAgeLine("GPU", gpu, nowUnix: readings.nowUnix)
    }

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
                        .font(.system(size: DesignTypography.caption))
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
            .font(.system(size: DesignTypography.caption, weight: .medium))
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
                .font(.system(size: DesignTypography.subhead, weight: .semibold))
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
            func point(_ sample: SparklineRun.Sample) -> CGPoint {
                CGPoint(
                    x: CGFloat(sample.index) * step,
                    y: inset + (1 - CGFloat(min(sample.value, 100)) / 100) * (size.height - 2 * inset)
                )
            }
            let runs = sparklineRuns(in: samples)
            // A job younger than the full span: a dotted baseline marks the
            // slots before its first sample, so the short line reads as the
            // start of a chart and not as a stray mark.
            if let first = runs.first?.first.index, first > 0 {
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
                let x0 = CGFloat(left.last.index) * step
                let x1 = CGFloat(right.first.index) * step
                ctx.fill(
                    Path(CGRect(x: x0 + 1, y: 0, width: max(0, x1 - x0 - 2), height: size.height)),
                    with: .color(gapColor.opacity(0.09))
                )
            }
            for run in runs {
                if run.count == 1 {
                    let p = point(run.first)
                    ctx.fill(Path(ellipseIn: CGRect(x: p.x - 1.5, y: p.y - 1.5, width: 3, height: 3)), with: .color(color))
                    continue
                }
                var line = Path()
                line.move(to: point(run.first))
                for sample in run.rest {
                    line.addLine(to: point(sample))
                }
                if live {
                    var area = line
                    area.addLine(to: CGPoint(x: CGFloat(run.last.index) * step, y: size.height))
                    area.addLine(to: CGPoint(x: CGFloat(run.first.index) * step, y: size.height))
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
                            RoundedRectangle(cornerRadius: DesignRadii.nodeCell)
                                .fill(ok ? reporting : Color.clear)
                                .overlay(
                                    RoundedRectangle(cornerRadius: DesignRadii.nodeCell)
                                        .strokeBorder(ok ? Color.clear : silent, lineWidth: 1)
                                )
                                .frame(width: 7, height: 7)
                        }
                    }
                    Text("\(observed)/\(expected)")
                        .font(.system(size: DesignTypography.subhead, weight: .semibold))
                        .monospacedDigit()
                        .foregroundStyle(!live ? pal.textMuted : (observed < expected ? pal.degradedLabel : pal.textPrimary))
                } else {
                    Text("—")
                        .font(.system(size: DesignTypography.subhead, weight: .semibold))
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
                .font(.system(size: DesignTypography.caption))
                .foregroundStyle(glyphColor(insights.first?.level ?? .info, live: live))
            Text(headline)
                .font(.system(size: DesignTypography.callout))
                .monospacedDigit()
                .foregroundStyle(live ? pal.textSecondary : pal.textMuted)
                .lineLimit(1)
                .truncationMode(.tail)
                .help(headline)
            if insights.count > 1 {
                Text("+\(insights.count - 1)")
                    .font(.system(size: DesignTypography.caption, weight: .medium))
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
                    .font(.system(size: DesignTypography.caption, weight: .medium))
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

    private func glyphColor(_ level: PatternFindingBrief.Level, live: Bool) -> Color {
        if !live { return pal.textMuted }
        return level == .info ? pal.textSecondary : pal.degradedLabel
    }
}

/// Every pattern finding of the job in the expanded card: its title and what
/// to try (the full explanation is the tooltip), under a heading that names
/// the telemetry span they were computed over.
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
                .font(.system(size: DesignTypography.caption, weight: .semibold))
                .kerning(0.7)
                .monospacedDigit()
                .foregroundStyle(pal.textSecondary)
            ForEach(Array(job.insights.enumerated()), id: \.offset) { _, finding in
                VStack(alignment: .leading, spacing: 2) {
                    Text(finding.heading)
                        .font(.system(size: DesignTypography.subhead, weight: .medium))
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
        .background(RoundedRectangle(cornerRadius: DesignRadii.insetSection, style: .continuous).fill(pal.surfaceInset))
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
                .font(.system(size: DesignTypography.footnote, weight: .bold))
            Text(text)
                .font(.system(size: DesignTypography.callout))
                .lineLimit(lineLimit)
                .fixedSize(horizontal: false, vertical: true)
                .textSelection(.enabled)
                .help(text)
        }
        .foregroundStyle(pal.textPrimary)
    }
}
