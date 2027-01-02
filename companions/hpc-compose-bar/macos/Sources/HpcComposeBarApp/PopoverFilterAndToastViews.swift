import HpcComposeBarCore
import SwiftUI

// MARK: Counts, totals, search, toast, and empty states

/// The counts are the filters: every job is counted once (`JobTally`), and a
/// click on a count lists exactly those jobs; a second click lists all again.
struct TallyFilter: View {
    let vm: BarViewModel
    let pal: DesignPalette
    @Namespace private var pill

    var body: some View {
        let tally = vm.tally
        HStack(spacing: 2) {
            ForEach(JobTally.Bucket.allCases, id: \.self) { bucket in
                tile(bucket, tally)
            }
        }
        .padding(3)
        .background(RoundedRectangle(cornerRadius: DesignRadii.insetSection, style: .continuous).fill(pal.surfaceInset))
        .padding(.horizontal, 12)
        .padding(.top, 8)
        .padding(.bottom, 2)
        .accessibilityElement(children: .contain)
        .accessibilityLabel("Jobs by state")
    }

    private func tile(_ bucket: JobTally.Bucket, _ tally: JobTally) -> some View {
        let selected = vm.filter == .bucket(bucket)
        let empty = tally[bucket] == 0
        return Button {
            vm.clearSelection()
            withAnimation(vm.motionAllowed ? .spring(response: 0.3, dampingFraction: 0.8) : nil) {
                vm.filter = vm.filter.toggled(bucket)
            }
        } label: {
            VStack(spacing: 1) {
                HStack(spacing: 5) {
                    dot(bucket, tally)
                    Text("\(tally[bucket])")
                        .font(.system(size: DesignTypography.tallyValue, weight: .semibold))
                        .monospacedDigit()
                        .foregroundStyle(empty ? pal.textMuted : pal.textPrimary)
                    if bucket == .finished, tally.unseenCompletions > 0 {
                        Circle()
                            .fill(pal.healthyFill)
                            .frame(width: 4, height: 4)
                            .offset(x: -2, y: -4)
                    }
                }
                Text(bucket.title)
                    .font(.system(size: DesignTypography.caption, weight: selected ? .semibold : .medium))
                    .foregroundStyle(selected ? pal.textPrimary : pal.textSecondary)
                    .lineLimit(1)
                    .fixedSize()
            }
            .frame(maxWidth: .infinity)
            .frame(height: 38)
            .background {
                if selected {
                    RoundedRectangle(cornerRadius: DesignRadii.row, style: .continuous)
                        .fill(pal.surfaceCard)
                        .overlay(
                            RoundedRectangle(cornerRadius: DesignRadii.row, style: .continuous)
                                .strokeBorder(pal.borderControl.opacity(0.75), lineWidth: 1)
                        )
                        .matchedGeometryEffect(id: "selected-count", in: pill)
                }
            }
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        // A chosen count stays clickable when its last job leaves it.
        .disabled(empty && !selected)
        .help("\(bucket.title): \(tally.detail(bucket))")
        .accessibilityLabel(bucket.title)
        .accessibilityValue(tally.detail(bucket))
        .accessibilityHint(selected ? "Shows all jobs" : "Shows only these jobs")
        .accessibilityAddTraits(selected ? .isSelected : [])
    }

    /// Filled while every job behind the count is observed live, a ring as
    /// soon as one is only last known.
    @ViewBuilder
    private func dot(_ bucket: JobTally.Bucket, _ tally: JobTally) -> some View {
        let color: Color = switch bucket {
        case _ where tally[bucket] == 0: pal.textMuted.opacity(0.45)
        case .needsYou: pal.actionFill
        case .degraded: pal.degradedLabel
        case .healthy: pal.healthyFill
        case .waiting, .finished: pal.textSecondary
        }
        if tally.lastKnown(bucket) > 0 {
            Circle().strokeBorder(color, lineWidth: 1.5).frame(width: 7, height: 7)
        } else {
            Circle().fill(color).frame(width: 6, height: 6).frame(width: 7)
        }
    }
}

/// One line with the GPU and power totals of the running jobs. Shown by its
/// own setting, whatever the pet does.
struct FleetTotalsLine: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let glance = vm.fleetGlance(of: vm.snapshot)
        HStack(spacing: 6) {
            Image(systemName: "bolt.horizontal")
                .font(.system(size: DesignTypography.caption, weight: .semibold))
                .foregroundStyle(pal.textMuted)
                .accessibilityHidden(true)
            Text(utilizationLine(glance))
                .font(.system(size: DesignTypography.callout, weight: .medium))
                .monospacedDigit()
                .foregroundStyle(glance.gpuUtilPct == nil && glance.powerW == nil ? pal.textMuted : pal.textPrimary)
                .lineLimit(1)
            Spacer(minLength: 0)
        }
        .padding(.horizontal, 18)
        .padding(.top, 6)
        .help(glance.contributorDetail.map { "Totals \($0)" }
            ?? "GPU and power of running jobs whose readings are live and current")
        .accessibilityElement(children: .combine)
        .accessibilityValue(glance.contributorDetail ?? "")
    }

    private func utilizationLine(_ glance: FleetGlance) -> String {
        var parts: [String] = []
        if let pct = glance.gpuUtilPct {
            parts.append(String(format: "GPU %.0f%%", pct) + (glance.gpusCounted > 1 ? " on \(glance.gpusCounted) GPUs" : ""))
        }
        if let power = glance.powerW { parts.append(formatPower(watts: power)) }
        if parts.isEmpty {
            if glance.gpuJobsReporting == 0 {
                if glance.runningJobs > 0 { return "No GPU readings from running jobs" }
                switch glance.monitoringState {
                case .noProjects?: return "No projects tracked"
                case .firstSync?: return "Waiting for the first poll"
                default:
                    return glance.everyProjectPolled ? "No running jobs" : "No running jobs seen · not every project updated"
                }
            }
            return "GPU readings not current (\(glance.gpuJobsReporting) \(glance.gpuJobsReporting == 1 ? "job" : "jobs"))"
        }
        let totals = parts.joined(separator: " · ")
        return glance.contributorNote.map { "\(totals) \($0)" } ?? totals
    }
}

/// Filters the job list by name, job or task id, project, profile, or login
/// host; offered once the list is long.
struct SearchField: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        @Bindable var selection = vm.selection
        HStack(spacing: 6) {
            Image(systemName: "magnifyingglass")
                .font(.system(size: DesignTypography.callout))
                .foregroundStyle(pal.textMuted)
                .accessibilityHidden(true)
            TextField("Search jobs, ids, clusters", text: $selection.searchText)
                .textFieldStyle(.plain)
                .font(.system(size: DesignTypography.body))
                .accessibilityLabel("Search jobs")
            if !selection.searchText.isEmpty {
                Button(action: { selection.searchText = "" }) {
                    Image(systemName: "xmark.circle.fill")
                        .font(.system(size: DesignTypography.callout))
                        .foregroundStyle(pal.textMuted)
                        .clickTarget()
                }
                .buttonStyle(.plain)
                .padding(.trailing, -8)
                .help("Clear search (Esc)")
                .accessibilityLabel("Clear search")
            }
        }
        .padding(.horizontal, 10)
        .frame(height: minimumClickTarget)
        .background(RoundedRectangle(cornerRadius: DesignRadii.searchField, style: .continuous).fill(pal.surfaceInset))
        .padding(.horizontal, 12)
        .padding(.top, 6)
    }
}

/// In-popover alert for unacknowledged job transitions (one per job, or one
/// per array) or a cluster sign-in change.
struct ToastView: View {
    let toast: AlertToast
    let detail: String
    let more: Int
    let isPopoverShown: Bool
    let pal: DesignPalette
    let onInspect: () -> Void
    let onDismiss: () -> Void

    var body: some View {
        let icon = iconColor
        let label = labelColor
        HStack(alignment: .center, spacing: 8) {
            Image(systemName: symbol)
                .font(.system(size: DesignTypography.tallyValue, weight: .semibold))
                .foregroundStyle(icon)
                .frame(width: 16)
                .accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 2) {
                // What happened is never cut; the name gives way first.
                HStack(alignment: .firstTextBaseline, spacing: 4) {
                    Text(toast.verb)
                        .font(.system(size: DesignTypography.body, weight: .bold))
                        .monospacedDigit()
                        .foregroundStyle(pal.textPrimary)
                        .lineLimit(1)
                        .fixedSize(horizontal: true, vertical: false)
                    Text("· \(toast.subject)")
                        .font(.system(size: DesignTypography.body, weight: .medium))
                        .monospacedDigit()
                        .foregroundStyle(pal.textPrimary)
                        .lineLimit(1)
                        .truncationMode(.tail)
                        .help(toast.subject)
                }
                TimelineView(.animation(minimumInterval: BarTimings.liveClockIntervalSeconds, paused: !isPopoverShown)) { context in
                    let line = ([relativeAge(now: context.date)] + (more > 0 ? ["+\(more) more"] : []) + [detail])
                        .joined(separator: " · ")
                    Text(breakingBetweenClauses(line))
                        .font(.system(size: DesignTypography.callout))
                        .monospacedDigit()
                        .foregroundStyle(pal.textSecondary)
                        .lineLimit(2)
                        .truncationMode(.tail)
                        .fixedSize(horizontal: false, vertical: true)
                        .help(line)
                }
            }
            Spacer(minLength: 4)
            if let primaryAction {
                Button(primaryAction, action: onInspect)
                    .buttonStyle(CardButtonStyle(pal: pal, tint: label))
            }
            Button(action: onDismiss) {
                Image(systemName: "xmark")
                    .font(.system(size: DesignTypography.caption, weight: .semibold))
                    .foregroundStyle(pal.textSecondary)
                    .clickTarget()
            }
            .buttonStyle(.plain)
            .help("Dismiss this notice; the job card keeps its state")
            .accessibilityLabel("Dismiss")
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 8)
        .background(
            RoundedRectangle(cornerRadius: DesignRadii.card, style: .continuous)
                .fill(pal.surfaceCard)
                .shadow(color: .black.opacity(0.22), radius: 12, y: 5)
        )
        .overlay(
            RoundedRectangle(cornerRadius: DesignRadii.card, style: .continuous)
                .strokeBorder(icon.opacity(0.6), lineWidth: 1)
        )
        .accessibilityElement(children: .contain)
        .accessibilityLabel("\(toast.verb), \(toast.subject): \(self.detail)")
    }

    private var primaryAction: String? {
        switch toast {
        case .job, .array: return "Inspect"
        case .session(let transition): return transition.kind == .signInRequired ? "Sign in" : nil
        }
    }

    private var iconColor: Color {
        switch toast.tone {
        case .failure, .needsAction: return pal.actionFill
        case .degraded: return pal.degradedLabel
        case .success, .ready, .recovered: return pal.healthyFill
        case .signIn: return pal.authGlyph
        }
    }

    private var labelColor: Color {
        switch toast.tone {
        case .failure, .needsAction: return pal.actionLabel
        case .degraded: return pal.degradedLabel
        case .success, .ready, .recovered: return pal.healthyLabel
        case .signIn: return pal.authBannerLabel
        }
    }

    private var symbol: String {
        switch toast.tone {
        case .failure: return "xmark.octagon.fill"
        case .needsAction: return "exclamationmark.octagon.fill"
        case .degraded: return "exclamationmark.triangle.fill"
        case .success: return "checkmark.circle.fill"
        case .ready: return "checkmark.seal.fill"
        case .recovered: return "circle.fill"
        case .signIn: return "key.fill"
        }
    }

    private func relativeAge(now: Date) -> String {
        let age = Int(clamping: unixTimestamp(now).saturatingSub(toast.atUnix))
        return age < 5 ? "just now" : "\(compactAge(age)) ago"
    }
}

/// What the list says when it has nothing to show (see
/// `BarViewModel.emptyState(for:)`), with the actions that help.
struct EmptyListView: View {
    let state: EmptyListState
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        VStack(spacing: 6) {
            Image(systemName: state.symbol)
                .font(.system(size: DesignTypography.emptySymbol))
                .foregroundStyle(pal.textMuted)
                .accessibilityHidden(true)
            Text(state.title)
                .font(.system(size: DesignTypography.emptyTitle, weight: .medium))
                .foregroundStyle(pal.textPrimary)
                .multilineTextAlignment(.center)
            Text(state.detail)
                .font(.system(size: DesignTypography.callout))
                .foregroundStyle(pal.textSecondary)
                .multilineTextAlignment(.center)
                .fixedSize(horizontal: false, vertical: true)
                .help(state.note ?? "")
                .accessibilityHint(state.note ?? "")
            if !state.actions.isEmpty {
                HStack(spacing: 8) {
                    ForEach(Array(state.actions.enumerated()), id: \.offset) { _, action in
                        button(action)
                    }
                }
                .buttonStyle(CardButtonStyle(pal: pal))
                .padding(.top, 4)
            }
            if !state.projects.isEmpty {
                ProjectLinesView(lines: state.projects, pal: pal)
                    .padding(.top, 6)
            }
        }
        .frame(maxWidth: .infinity)
        .padding(.horizontal, 12)
        .padding(.vertical, 20)
    }

    @ViewBuilder
    private func button(_ action: EmptyListState.Action) -> some View {
        switch action {
        case .refresh(let title):
            Button(title) { vm.refreshNow() }
                .disabled(vm.isPolling)
        case .clearSearch:
            Button("Clear search") { vm.searchText = "" }
        case .showAll:
            Button("Show all jobs") { vm.filter = .all }
        case .openConfig:
            Button("Open projects.toml") { vm.openProjectsFile() }
        }
    }
}

/// The tracked projects that did not update, one block each: the project
/// and its state, where it runs and when it last updated, and why; what the
/// title above already says is left out. Four at most, then how many more.
struct ProjectLinesView: View {
    let lines: [ProjectLine]
    let pal: DesignPalette
    static let shown = 4

    var body: some View {
        VStack(alignment: .leading, spacing: 7) {
            ForEach(lines.prefix(Self.shown), id: \.self) { line in
                VStack(alignment: .leading, spacing: 1) {
                    HStack(alignment: .firstTextBaseline, spacing: 5) {
                        Circle()
                            .strokeBorder(pal.textMuted, lineWidth: 1.1)
                            .frame(width: 6, height: 6)
                            .accessibilityHidden(true)
                        Text(line.name)
                            .font(.system(size: DesignTypography.callout, weight: .semibold))
                            .foregroundStyle(pal.textPrimary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                        Text(line.status ?? line.facts)
                            .font(.system(size: DesignTypography.callout))
                            .monospacedDigit()
                            .foregroundStyle(pal.textSecondary)
                            .lineLimit(1)
                    }
                    if line.status != nil {
                        Text(line.facts)
                            .font(.system(size: DesignTypography.footnote))
                            .monospacedDigit()
                            .foregroundStyle(pal.textSecondary)
                            .padding(.leading, 11)
                    }
                    if let note = line.note {
                        Text(note)
                            .font(.system(size: DesignTypography.caption, design: .monospaced))
                            .foregroundStyle(pal.textSecondary)
                            .lineLimit(2)
                            .fixedSize(horizontal: false, vertical: true)
                            .padding(.leading, 11)
                            .help(note)
                            .textSelection(.enabled)
                    }
                }
                .accessibilityElement(children: .combine)
            }
            if lines.count > Self.shown {
                Text("+\(lines.count - Self.shown) more not updating")
                    .font(.system(size: DesignTypography.footnote))
                    .foregroundStyle(pal.textSecondary)
                    .padding(.leading, 11)
            }
        }
        .padding(10)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(RoundedRectangle(cornerRadius: DesignRadii.row, style: .continuous).fill(pal.surfaceInset))
    }
}
