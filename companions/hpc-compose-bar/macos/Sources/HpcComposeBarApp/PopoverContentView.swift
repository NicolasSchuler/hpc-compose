import AppKit
import HpcComposeBarCore
import SwiftUI

/// In the macOS 27 SDK `@State` names an attached macro whose implementation
/// ships only with Xcode, so Command Line Tools builds cannot expand it. This
/// alias selects SwiftUI's `State` property wrapper directly, which behaves
/// the same on every SDK.
typealias ViewState<Value> = SwiftUI.State<Value>

enum PopoverLayout {
    static let width: CGFloat = 380
    /// The tallest popover of an offscreen render, which has no screen.
    static let offscreenMaxHeight: CGFloat = 640
    /// The tallest popover on the current screen: most of it, but no more
    /// than a list anyone would scan.
    @MainActor static var screenMaxHeight: CGFloat {
        min((NSScreen.main?.visibleFrame.height ?? 900) * 0.8, 900)
    }
    static let headerHeight: CGFloat = 52
    static let errorHeight: CGFloat = 26
    static let minListHeight: CGFloat = 120
    /// Header metrics shared by the header row and its buttons.
    static let headerPadding: CGFloat = 14
    static let headerSpacing: CGFloat = 10
    static let headerButtonWidth: CGFloat = 26
    static let petButtonWidth: CGFloat = 32
}

private struct ListContentHeightKey: PreferenceKey {
    static let defaultValue: CGFloat = 0
    static func reduce(value: inout CGFloat, nextValue: () -> CGFloat) {
        value = max(value, nextValue())
    }
}

/// Measured height of everything above the job list.
private struct TopChromeHeightKey: PreferenceKey {
    static let defaultValue: CGFloat = 0
    static func reduce(value: inout CGFloat, nextValue: () -> CGFloat) {
        value = max(value, nextValue())
    }
}

/// Measured height of everything below the job list.
private struct BottomChromeHeightKey: PreferenceKey {
    static let defaultValue: CGFloat = 0
    static func reduce(value: inout CGFloat, nextValue: () -> CGFloat) {
        value = max(value, nextValue())
    }
}

/// The popover: header, the example-data notice, the counts that filter the
/// list, the GPU totals, search, the alert toast (pinned above the list so it never covers a
/// card), job cards, diagnostics, and the accounts list. The list gets the
/// height the measured chrome above and below leaves. Also rendered
/// offscreen through `NSHostingView` (see `OffscreenRenderRequest`).
struct PopoverContentView: View {
    @ObservedObject var vm: BarViewModel
    /// The tallest the popover gets; `nil` follows the screen it is on.
    var maxHeight: CGFloat?
    @Environment(\.colorScheme) private var colorScheme
    @AppStorage(BarDefaults.petEnabled) private var petEnabled = true
    @AppStorage(BarDefaults.menuBarIcon) private var menuBarIcon = MenuBarIconStyle.chip.rawValue
    @ViewState private var listContentHeight: CGFloat = 0
    @ViewState private var topChromeHeight: CGFloat = 0
    @ViewState private var bottomChromeHeight: CGFloat = 0

    var body: some View {
        let pal = DesignPalette.forScheme(colorScheme)
        let listHeight = min(
            max(listContentHeight, PopoverLayout.minListHeight),
            max(
                PopoverLayout.minListHeight,
                (maxHeight ?? PopoverLayout.screenMaxHeight) - topChromeHeight - bottomChromeHeight
            )
        )
        let hasJobs = vm.snapshot?.jobs.isEmpty == false

        VStack(spacing: 0) {
            VStack(spacing: 0) {
                PopoverHeader(vm: vm, pal: pal, petEnabled: $petEnabled, menuBarIcon: $menuBarIcon)
                Hairline(pal: pal)
                if vm.isShowingExample {
                    ExampleDataBanner(vm: vm, pal: pal)
                    Hairline(pal: pal)
                }
                // Without jobs there is nothing to count or to filter.
                if hasJobs {
                    TallyFilter(vm: vm, pal: pal)
                    if vm.showFleetSummary {
                        FleetTotalsLine(vm: vm, pal: pal)
                            .transition(.opacity)
                    }
                }
                if vm.offersSearch {
                    SearchField(vm: vm, pal: pal)
                }
                if let toast = vm.toast {
                    ToastView(
                        toast: toast,
                        detail: toast.detail(jobs: vm.snapshot?.jobs ?? []),
                        more: vm.pendingToasts.count - 1,
                        isPopoverShown: vm.isPopoverShown,
                        pal: pal,
                        onInspect: { vm.inspectToast() },
                        onDismiss: { vm.dismissToast() }
                    )
                    .id(toast.id)
                    .padding(.horizontal, 12)
                    .padding(.top, 8)
                    .transition(.move(edge: .top).combined(with: .opacity))
                }
            }
            .background(GeometryReader { geo in
                Color.clear.preference(key: TopChromeHeightKey.self, value: geo.size.height)
            })
            jobList(pal: pal)
                .frame(height: listHeight)
            VStack(spacing: 0) {
                if let error = vm.lastError {
                    ErrorRow(text: error, pal: pal)
                        .frame(height: PopoverLayout.errorHeight)
                }
                if !vm.sortedSessions.isEmpty {
                    Hairline(pal: pal)
                    AccountsSection(vm: vm, pal: pal)
                }
            }
            .background(GeometryReader { geo in
                Color.clear.preference(key: BottomChromeHeightKey.self, value: geo.size.height)
            })
        }
        .frame(width: PopoverLayout.width)
        .background(pal.surfaceBase)
        .onPreferenceChange(TopChromeHeightKey.self) { height in
            MainActor.assumeIsolated { topChromeHeight = height }
        }
        .onPreferenceChange(BottomChromeHeightKey.self) { height in
            MainActor.assumeIsolated { bottomChromeHeight = height }
        }
    }

    private func jobList(pal: DesignPalette) -> some View {
        let entries = vm.listEntries(for: vm.filter)
        let compact = usesCompactRows(entries)
        return ScrollViewReader { proxy in
            ScrollView {
                VStack(spacing: compact ? 5 : 10) {
                    if entries.isEmpty {
                        EmptyListView(state: vm.emptyState(for: vm.filter), vm: vm, pal: pal)
                    }
                    // Every entry and every card has its own identity: the
                    // snapshot is reduced to one card per job on decoding.
                    ForEach(entries) { entry in
                        switch entry {
                        case .job(let job):
                            JobListItem(job: job, compact: compact, vm: vm, pal: pal)
                                .id(job.id)
                        case .array(let group, let shown):
                            ArrayGroupView(group: group, shown: shown, compact: compact, vm: vm, pal: pal)
                        }
                    }
                }
                .padding(.horizontal, 12)
                .padding(.vertical, 12)
                .background(GeometryReader { geo in
                    Color.clear.preference(key: ListContentHeightKey.self, value: geo.size.height)
                })
            }
            .onPreferenceChange(ListContentHeightKey.self) { height in
                MainActor.assumeIsolated { listContentHeight = height }
            }
            .onChange(of: vm.scrollTargetJobId, initial: true) { _, _ in
                scrollToTargetIfShown(using: proxy)
            }
            .onChange(of: vm.isPopoverShown) { _, shown in
                if shown { scrollToTargetIfShown(using: proxy) }
            }
        }
    }

    private func scrollToTargetIfShown(using proxy: ScrollViewProxy) {
        guard vm.isPopoverShown, let target = vm.scrollTargetJobId else { return }
        withAnimation(vm.motionAllowed ? .spring(response: 0.35, dampingFraction: 0.9) : nil) {
            proxy.scrollTo(target, anchor: .top)
        }
        vm.scrollTargetJobId = nil
    }
}

struct Hairline: View {
    let pal: DesignPalette

    var body: some View {
        Rectangle()
            .fill(pal.borderHairline)
            .frame(height: 1)
    }
}

// MARK: Header

struct PopoverHeader: View {
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette
    @Binding var petEnabled: Bool
    @Binding var menuBarIcon: String

    var body: some View {
        HStack(spacing: PopoverLayout.headerSpacing) {
            Image(nsImage: MenuBarIconRenderer.render(attention: .none, freshness: .live, pet: false))
                .renderingMode(.template)
                .foregroundStyle(pal.textPrimary)
                .frame(width: 30, height: 30)
                .background(RoundedRectangle(cornerRadius: 8, style: .continuous).fill(pal.surfaceCard))
                .overlay(
                    RoundedRectangle(cornerRadius: 8, style: .continuous)
                        .strokeBorder(pal.borderHairline, lineWidth: 1)
                )
                .accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 2) {
                Text("hpc-compose")
                    .font(.system(size: 13.5, weight: .semibold))
                    .foregroundStyle(pal.textPrimary)
                FreshnessPill(vm: vm, pal: pal)
            }
            Spacer(minLength: 0)
            if petEnabled {
                PetCompanionButton(vm: vm, pal: pal)
            }
            Button(action: { vm.refreshNow() }) {
                Group {
                    if vm.isPolling {
                        ProgressView()
                            .controlSize(.small)
                            .scaleEffect(0.75)
                    } else {
                        Image(systemName: "arrow.clockwise")
                            .font(.system(size: 12, weight: .medium))
                    }
                }
                .foregroundStyle(pal.textSecondary)
                .frame(width: PopoverLayout.headerButtonWidth, height: 26)
                .contentShape(Rectangle())
            }
            .buttonStyle(.plain)
            .disabled(vm.isPolling)
            .keyboardShortcut("r", modifiers: .command)
            .help("Refresh your tracked jobs now (⌘R)")
            .accessibilityLabel("Refresh now")

            Menu {
                Toggle("GPU and power totals", isOn: $vm.showFleetSummary)
                Toggle("Show Batch in popover", isOn: $petEnabled)
                Picker("Menu bar icon", selection: $menuBarIcon) {
                    ForEach(MenuBarIconStyle.allCases) { style in
                        Text(style.title).tag(style.rawValue)
                    }
                }
                Toggle("Launch at login", isOn: Binding(
                    get: { vm.launchAtLogin.isEnabled },
                    set: { vm.setLaunchAtLogin($0) }
                ))
                .disabled(!vm.launchAtLogin.canChange)
                .help(vm.launchAtLogin.note ?? "")
                Divider()
                if vm.isShowingExample {
                    Button("Leave example data") { vm.exitExampleData() }
                } else {
                    Button("Show example data") { vm.showExampleData() }
                }
                if vm.notificationsDenied {
                    Divider()
                    Button("Notifications off — open Settings") {
                        vm.openNotificationSettings()
                    }
                }
                Divider()
                Button("Refresh now") { vm.refreshNow() }
                Button("Settings…") { vm.onRequestSettings?() }
                    .keyboardShortcut(",", modifiers: .command)
                Button("Quit hpc-compose-bar") { NSApp.terminate(nil) }
            } label: {
                Image(systemName: "ellipsis.circle")
                    .font(.system(size: 13))
                    .foregroundStyle(pal.textSecondary)
                    .frame(width: PopoverLayout.headerButtonWidth, height: 26)
            }
            .menuStyle(.borderlessButton)
            .menuIndicator(.hidden)
            .fixedSize()
            .accessibilityLabel("Options")
        }
        .padding(.horizontal, PopoverLayout.headerPadding)
        .frame(height: PopoverLayout.headerHeight)
    }
}

/// `● Live · 4s ago` with a 2 s opacity pulse while every cluster session is
/// live, a hollow `○ 2 of 3 clusters live · 4s ago` when a cluster without
/// running jobs is not, a hollow `○ Delayed · 12m ago` once the snapshot is
/// older than two poll intervals, `Offline · last update 2h ago`, and the
/// sign-in key with `Sign-in needed · 2 of 3 clusters live` as soon as one cluster needs
/// a sign-in. While the poller writes fresh data but did not update every
/// project, the monitoring state takes the place of `Live` (`2 of 3
/// projects updating`, `Polling paused`, `Cannot reach hpc-compose`).
/// Example data says so instead of claiming to be live.
struct FreshnessPill: View {
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette
    @ViewState private var pulse = false

    var body: some View {
        let freshness = vm.effectiveFreshness
        let everyProjectPolled = vm.snapshot?.monitoringState?.everyProjectPolled ?? true
        let everySessionLive = vm.everySessionEffectivelyLive && everyProjectPolled
        let example = vm.isShowingExample
        let animate = !example && freshness == .live && everySessionLive && vm.isPopoverShown && vm.motionAllowed
        TimelineView(.animation(minimumInterval: 1, paused: !vm.isPopoverShown)) { context in
            HStack(spacing: 5) {
                if example {
                    Image(systemName: "eye")
                        .font(.system(size: 8.5, weight: .semibold))
                        .foregroundStyle(pal.degradedLabel)
                } else {
                    indicator(freshness, everySessionLive: everySessionLive)
                }
                Text(example ? "Example data · not your jobs" : label(freshness, now: context.date))
                    .font(.system(size: 11, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(example ? pal.degradedLabel : (freshness == .live ? pal.textSecondary : tint(freshness)))
                    .lineLimit(1)
                    // Shrinks a little before it would lose its last word.
                    .minimumScaleFactor(0.85)
            }
        }
        .onAppear { pulse = animate }
        .onChange(of: animate) { _, nowAnimating in pulse = nowAnimating }
        .accessibilityElement(children: .combine)
    }

    @ViewBuilder
    private func indicator(_ freshness: Freshness, everySessionLive: Bool) -> some View {
        switch freshness {
        case .live where !everySessionLive:
            Circle()
                .strokeBorder(pal.textMuted, lineWidth: 1.3)
                .frame(width: 7, height: 7)
        case .live:
            Circle()
                .fill(pal.healthyFill)
                .frame(width: 7, height: 7)
                .opacity(pulse ? 0.35 : 1)
                .animation(
                    pulse ? .easeInOut(duration: 1).repeatForever(autoreverses: true) : .default,
                    value: pulse
                )
        case .stale:
            Circle()
                .strokeBorder(tint(freshness), lineWidth: 1.3)
                .frame(width: 7, height: 7)
        case .offline:
            // Offline is a struck-through hollow dot, delayed a whole one.
            Circle()
                .strokeBorder(tint(freshness), lineWidth: 1.3)
                .frame(width: 7, height: 7)
                .overlay(
                    Rectangle()
                        .fill(tint(freshness))
                        .frame(width: 9, height: 1.3)
                        .rotationEffect(.degrees(-45))
                )
        case .authRequired:
            Image(systemName: "key.fill")
                .font(.system(size: 8.5, weight: .semibold))
                .foregroundStyle(pal.authGlyph)
        }
    }

    private func tint(_ freshness: Freshness) -> Color {
        switch freshness {
        case .live: return pal.healthyLabel
        case .stale: return pal.textMuted
        case .offline: return pal.textMuted
        case .authRequired: return pal.authBannerLabel
        }
    }

    private func label(_ freshness: Freshness, now: Date) -> String {
        vm.headerFreshnessLabel(freshness, now: now)
    }
}

func compactAge(_ seconds: Int) -> String {
    shortAge(UInt64(max(0, seconds)))
}

/// The notice above example data: it is not the user's jobs, and nothing in
/// it can be acted on. The user's own polling and alerts carry on.
struct ExampleDataBanner: View {
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        HStack(spacing: 10) {
            Image(systemName: "eye.trianglebadge.exclamationmark")
                .font(.system(size: 13, weight: .semibold))
                .foregroundStyle(pal.degradedLabel)
                .accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 1) {
                Text("Example data — not your jobs")
                    .font(.system(size: 12, weight: .semibold))
                    .foregroundStyle(pal.textPrimary)
                Text(vm.monitoredIsExample
                    ? "Written by poll --demo. Actions are off; Leave polls your own jobs again."
                    : "Actions are off. Your own jobs keep updating.")
                    .font(.system(size: 10.5))
                    .foregroundStyle(pal.textSecondary)
            }
            Spacer(minLength: 4)
            Button("Leave") { vm.exitExampleData() }
                .controlSize(.small)
                .keyboardShortcut(.cancelAction)
                .help("Back to your own jobs")
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 8)
        .background(pal.degradedTint)
        .accessibilityElement(children: .contain)
    }
}

// MARK: Counts, totals, search, toast

/// The counts are the filters: every job is counted once (`JobTally`), and a
/// click on a count lists exactly those jobs; a second click lists all again.
struct TallyFilter: View {
    @ObservedObject var vm: BarViewModel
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
        .background(RoundedRectangle(cornerRadius: 10, style: .continuous).fill(pal.surfaceInset))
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
            withAnimation(vm.motionAllowed ? .spring(response: 0.3, dampingFraction: 0.8) : nil) {
                vm.filter = vm.filter.toggled(bucket)
            }
        } label: {
            VStack(spacing: 1) {
                HStack(spacing: 5) {
                    dot(bucket, tally)
                    Text("\(tally[bucket])")
                        .font(.system(size: 14, weight: .semibold))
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
                    .font(.system(size: 10, weight: selected ? .semibold : .medium))
                    .foregroundStyle(selected ? pal.textPrimary : pal.textSecondary)
                    .lineLimit(1)
                    .fixedSize()
            }
            .frame(maxWidth: .infinity)
            .frame(height: 38)
            .background {
                if selected {
                    RoundedRectangle(cornerRadius: 8, style: .continuous)
                        .fill(pal.surfaceCard)
                        .overlay(
                            RoundedRectangle(cornerRadius: 8, style: .continuous)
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
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let glance = vm.fleetGlance(of: vm.snapshot)
        HStack(spacing: 6) {
            Image(systemName: "bolt.horizontal")
                .font(.system(size: 10, weight: .semibold))
                .foregroundStyle(pal.textMuted)
                .accessibilityHidden(true)
            Text(utilizationLine(glance))
                .font(.system(size: 11, weight: .medium))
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

    /// `GPU 92% on 8 GPUs · 1.14 kW from 1 of 2 jobs`, `No running jobs`, or
    /// `GPU readings not current (2 jobs)`. Why a job is left out is in the
    /// tooltip.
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
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        HStack(spacing: 6) {
            Image(systemName: "magnifyingglass")
                .font(.system(size: 11))
                .foregroundStyle(pal.textMuted)
                .accessibilityHidden(true)
            TextField("Search jobs, ids, clusters", text: $vm.searchText)
                .textFieldStyle(.plain)
                .font(.system(size: 12))
                .accessibilityLabel("Search jobs")
            if !vm.searchText.isEmpty {
                Button(action: { vm.searchText = "" }) {
                    Image(systemName: "xmark.circle.fill")
                        .font(.system(size: 11))
                        .foregroundStyle(pal.textMuted)
                }
                .buttonStyle(.plain)
                .help("Clear search")
                .accessibilityLabel("Clear search")
            }
        }
        .padding(.horizontal, 10)
        .frame(height: 26)
        .background(RoundedRectangle(cornerRadius: 7, style: .continuous).fill(pal.surfaceInset))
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
        let detail = more > 0 ? "\(self.detail) (+\(more) more)" : self.detail
        HStack(alignment: .center, spacing: 8) {
            Image(systemName: symbol)
                .font(.system(size: 14, weight: .semibold))
                .foregroundStyle(icon)
                .frame(width: 16)
                .accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 2) {
                // What happened is never cut; the name gives way first.
                HStack(alignment: .firstTextBaseline, spacing: 4) {
                    Text(toast.verb)
                        .font(.system(size: 12, weight: .bold))
                        .monospacedDigit()
                        .foregroundStyle(pal.textPrimary)
                        .lineLimit(1)
                        .fixedSize(horizontal: true, vertical: false)
                    Text("· \(toast.subject)")
                        .font(.system(size: 12, weight: .medium))
                        .monospacedDigit()
                        .foregroundStyle(pal.textPrimary)
                        .lineLimit(1)
                        .truncationMode(.tail)
                        .help(toast.subject)
                }
                TimelineView(.animation(minimumInterval: 1, paused: !isPopoverShown)) { context in
                    let line = "\(relativeAge(now: context.date)) · \(detail)"
                    Text(breakingBetweenClauses(line))
                        .font(.system(size: 11))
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
                Button(action: onInspect) {
                    Text(primaryAction)
                        .font(.system(size: 11, weight: .semibold))
                        .foregroundStyle(label)
                        .padding(.horizontal, 10)
                        .frame(height: 24)
                        .background(RoundedRectangle(cornerRadius: 6, style: .continuous).fill(pal.surfaceCard))
                        .overlay(
                            RoundedRectangle(cornerRadius: 6, style: .continuous)
                                .strokeBorder(label.opacity(0.5), lineWidth: 1)
                        )
                        .contentShape(Rectangle())
                }
                .buttonStyle(.plain)
            }
            Button(action: onDismiss) {
                Image(systemName: "xmark")
                    .font(.system(size: 10, weight: .semibold))
                    .foregroundStyle(pal.textSecondary)
                    .frame(width: 20, height: 20)
            }
            .buttonStyle(.plain)
            .help("Dismiss this notice; the job card keeps its state")
            .accessibilityLabel("Dismiss")
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 8)
        .background(
            RoundedRectangle(cornerRadius: 12, style: .continuous)
                .fill(pal.surfaceCard)
                .shadow(color: .black.opacity(0.22), radius: 12, y: 5)
        )
        .overlay(
            RoundedRectangle(cornerRadius: 12, style: .continuous)
                .strokeBorder(icon.opacity(0.6), lineWidth: 1)
        )
        .accessibilityElement(children: .contain)
        .accessibilityLabel("\(toast.verb), \(toast.subject): \(self.detail)")
    }

    /// Label of the button running `onInspect`; a reconnect needs no action.
    private var primaryAction: String? {
        switch toast {
        case .job, .array: return "Inspect"
        case .session(let transition): return transition.kind == .signInRequired ? "Sign in" : nil
        }
    }

    /// Icon and border accent: uses `degradedLabel` so Light-mode degraded
    /// icons meet non-text contrast against `surfaceCard`.
    private var iconColor: Color {
        switch toast.tone {
        case .failure, .needsAction: return pal.actionFill
        case .degraded: return pal.degradedLabel
        case .success, .ready, .recovered: return pal.healthyFill
        case .signIn: return pal.authGlyph
        }
    }

    /// WCAG 2.1 AA text/button foreground against `surfaceCard`.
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
        // The job card's healthy glyph (`JobStatusGlyph`), or the account
        // row's live dot once reconnected.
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
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        VStack(spacing: 6) {
            Image(systemName: state.symbol)
                .font(.system(size: 18))
                .foregroundStyle(pal.textMuted)
                .accessibilityHidden(true)
            Text(state.title)
                .font(.system(size: 12.5, weight: .medium))
                .foregroundStyle(pal.textPrimary)
                .multilineTextAlignment(.center)
            Text(state.detail)
                .font(.system(size: 11))
                .foregroundStyle(pal.textSecondary)
                .multilineTextAlignment(.center)
                .fixedSize(horizontal: false, vertical: true)
            if !state.actions.isEmpty {
                HStack(spacing: 8) {
                    ForEach(Array(state.actions.enumerated()), id: \.offset) { _, action in
                        button(action)
                    }
                }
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
                .controlSize(.small)
                .disabled(vm.isPolling)
        case .showExample:
            Button("Show example data") { vm.showExampleData() }
                .controlSize(.small)
                .disabled(vm.isLoadingExample)
                .help("Preview the bar with made-up jobs; your own state is not touched")
        case .clearSearch:
            Button("Clear search") { vm.searchText = "" }
                .controlSize(.small)
        case .showAll:
            Button("Show all jobs") { vm.filter = .all }
                .controlSize(.small)
        case .openConfig:
            Button("Open config") { vm.openProjectsFile() }
                .controlSize(.small)
                .help("Open projects.toml in your editor")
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
                            .font(.system(size: 11, weight: .semibold))
                            .foregroundStyle(pal.textPrimary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                        Text(line.status ?? line.facts)
                            .font(.system(size: 11))
                            .monospacedDigit()
                            .foregroundStyle(pal.textSecondary)
                            .lineLimit(1)
                    }
                    if line.status != nil {
                        Text(line.facts)
                            .font(.system(size: 10.5))
                            .monospacedDigit()
                            .foregroundStyle(pal.textSecondary)
                            .padding(.leading, 11)
                    }
                    if let note = line.note {
                        Text(note)
                            .font(.system(size: 10, design: .monospaced))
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
                    .font(.system(size: 10.5))
                    .foregroundStyle(pal.textSecondary)
                    .padding(.leading, 11)
            }
        }
        .padding(10)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(RoundedRectangle(cornerRadius: 8, style: .continuous).fill(pal.surfaceInset))
    }
}

struct ErrorRow: View {
    let text: String
    let pal: DesignPalette

    var body: some View {
        HStack(spacing: 6) {
            Image(systemName: "exclamationmark.triangle.fill")
                .font(.system(size: 10))
                .foregroundStyle(pal.degradedLabel)
            Text(text)
                .font(.system(size: 10.5))
                .foregroundStyle(pal.textSecondary)
                .lineLimit(1)
                .truncationMode(.tail)
            Spacer(minLength: 0)
        }
        .padding(.horizontal, 16)
        .help(text)
    }
}

// MARK: Accounts

/// The one list of cluster accounts: each cluster session with its state,
/// what that means for its jobs, and the one button that helps (Sign in,
/// Retry). Sessions that need a sign-in come first; more than
/// `BarViewModel.listedSessions` collapse behind Show all. While every
/// session is live there is nothing to do here, so the list folds into one
/// line until it is opened.
struct AccountsSection: View {
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        if vm.everyAccountHealthy {
            VStack(spacing: 0) {
                healthyLine
                if vm.accountsExpanded { rows }
            }
            .background(pal.surfaceInset)
        } else {
            rows
        }
    }

    /// `✓ 3 clusters connected ⌄`.
    private var healthyLine: some View {
        let count = vm.sortedSessions.count
        let title = count == 1 ? "1 cluster connected" : "\(count) clusters connected"
        return Button(action: toggle) {
            HStack(spacing: 5) {
                Text(title)
                    .font(.system(size: 11, weight: .medium))
                    .monospacedDigit()
                Image(systemName: "checkmark")
                    .font(.system(size: 9.5, weight: .bold))
                    .foregroundStyle(pal.healthyLabel)
                Spacer(minLength: 4)
                Image(systemName: "chevron.down")
                    .font(.system(size: 9, weight: .bold))
                    .rotationEffect(.degrees(vm.accountsExpanded ? 180 : 0))
            }
            .foregroundStyle(pal.textSecondary)
            .padding(.horizontal, 16)
            .frame(height: 28)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .accessibilityLabel(title)
        .accessibilityValue(vm.accountsExpanded ? "expanded" : "collapsed")
    }

    private func toggle() {
        withAnimation(vm.motionAllowed ? .easeInOut(duration: 0.2) : nil) {
            vm.accountsExpanded.toggle()
        }
    }

    private var rows: some View {
        let all = vm.sortedSessions
        let listed = vm.listedSessions
        return TimelineView(.animation(minimumInterval: 1, paused: !vm.isPopoverShown)) { context in
            let now = unixTimestamp(context.date)
            VStack(spacing: 0) {
                HStack(spacing: 6) {
                    Text("ACCOUNTS")
                        .font(.system(size: 9.5, weight: .semibold))
                        .kerning(0.5)
                        .foregroundStyle(pal.textSecondary)
                    Text(summary(all))
                        .font(.system(size: 10.5))
                        .monospacedDigit()
                        .foregroundStyle(pal.textSecondary)
                        .lineLimit(1)
                    Spacer(minLength: 4)
                    if all.count > BarViewModel.listedSessions, !vm.everyAccountHealthy {
                        Button(vm.accountsExpanded ? "Show fewer" : "Show all \(all.count)", action: toggle)
                        .buttonStyle(.plain)
                        .font(.system(size: 10.5, weight: .semibold))
                        .foregroundStyle(pal.textPrimary)
                        .accessibilityLabel(vm.accountsExpanded ? "Show fewer accounts" : "Show all \(all.count) accounts")
                    }
                }
                .padding(.horizontal, 16)
                .padding(.top, 7)
                .padding(.bottom, 3)
                ForEach(listed) { session in
                    AccountRow(vm: vm, session: session, now: now, pal: pal)
                }
                if !vm.hiddenSessions.isEmpty {
                    let hidden = vm.hiddenSessions
                    let hiddenAuth = hidden.filter { vm.effectiveFreshness(for: $0) == .authRequired }.count
                    Text(hiddenAuth > 0
                        ? "+\(hidden.count) more · \(hiddenAuth) need sign-in"
                        : "+\(hidden.count) more, all shown with Show all")
                        .font(.system(size: 10.5))
                        .foregroundStyle(pal.textSecondary)
                        .frame(maxWidth: .infinity, alignment: .leading)
                        .padding(.horizontal, 16)
                        .padding(.bottom, 6)
                        .help(hidden.map { "\($0.profile) (\($0.loginHost))" }.joined(separator: ", "))
                }
            }
            .padding(.bottom, 4)
            .background(pal.surfaceInset)
        }
    }

    /// `1 of 5 connected · 3 need sign-in`.
    private func summary(_ sessions: [ClusterSessionSnapshot]) -> String {
        let live = sessions.filter { vm.effectiveFreshness(for: $0) == .live }.count
        let signIn = sessions.filter { vm.effectiveFreshness(for: $0) == .authRequired }.count
        var parts = ["\(live) of \(sessions.count) connected"]
        if signIn > 0 { parts.append("\(signIn) need\(signIn == 1 ? "s" : "") sign-in") }
        return parts.joined(separator: " · ")
    }
}

/// One cluster account: state glyph, name and login host, then what the
/// state means, and Sign in or Retry where that helps.
struct AccountRow: View {
    @ObservedObject var vm: BarViewModel
    let session: ClusterSessionSnapshot
    let now: UInt64
    let pal: DesignPalette

    var body: some View {
        let freshness = vm.effectiveFreshness(for: session)
        let detail = detailLine(freshness)
        HStack(spacing: 8) {
            statusIndicator(freshness)
            VStack(alignment: .leading, spacing: 1) {
                HStack(spacing: 4) {
                    Text(session.profile)
                        .font(.system(size: 12, weight: .medium))
                        .foregroundStyle(pal.textPrimary)
                        .lineLimit(1)
                        .layoutPriority(1)
                    if session.loginHost != session.profile {
                        Text(session.loginHost)
                            .font(.system(size: 10.5, design: .monospaced))
                            .foregroundStyle(pal.textSecondary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                    }
                }
                Text(detail.text)
                    .font(.system(size: 10.5))
                    .monospacedDigit()
                    .foregroundStyle(freshness == .authRequired ? pal.authBannerLabel : pal.textSecondary)
                    .lineLimit(2)
                    .truncationMode(.tail)
                    .fixedSize(horizontal: false, vertical: true)
                    .help(detail.help)
            }
            Spacer(minLength: 4)
            actionButton(freshness)
        }
        .padding(.horizontal, 16)
        .padding(.vertical, 4)
        .accessibilityElement(children: .contain)
    }

    /// Automatic polling of the account stopped by the keepalive policy.
    private var isPaused: Bool { vm.snapshot?.isPaused(session) ?? false }

    /// `updated 2h ago`: the newest successful poll of a project on the
    /// account; `nil` from a poller that does not report its projects.
    private var lastUpdate: String? {
        guard let snapshot = vm.snapshot, !snapshot.projects(on: session).isEmpty else { return nil }
        let newest = snapshot.projects(on: session).compactMap(\.lastSuccessUnix).max()
        return newest.map { "updated \(shortAge(now.saturatingSub($0))) ago" } ?? "never updated"
    }

    /// What the state means for the jobs on the cluster.
    private func detailLine(_ freshness: Freshness) -> (text: String, help: String) {
        let active = vm.snapshot?.activeJobs(on: session) ?? 0
        let jobs = active == 1 ? "1 active job" : "\(active) active jobs"
        switch freshness {
        case .authRequired:
            let detail = vm.snapshot?.signInDetail(on: session) ?? session.signInDetail(affectedJobs: active)
            let text = (["Sign-in needed", detail] + [lastUpdate].compactMap { $0 }).joined(separator: " · ")
            return (text, session.note ?? "Open an SSH sign-in for \(session.loginHost)")
        case .live:
            if let deadline = session.connectionDeadline(nowUnix: now) {
                return ("Connected · \(jobs) · \(deadline)", session.connectionDeadlineHelp)
            }
            return ("Connected · \(jobs)", "Polled through \(session.loginHost)")
        case .stale, .offline:
            if isPaused {
                let text = (["Polling paused · no running jobs"] + [lastUpdate].compactMap { $0 }).joined(separator: " · ")
                return (text, session.note ?? "Automatic polling stops while nothing runs; only a manual refresh finds new jobs")
            }
            let state = freshness == .offline ? "Not reachable" : "Delayed"
            // A note that only repeats the state adds nothing.
            let reason = session.note.flatMap { $0 == ProjectPollState.unreachable.words ? nil : $0 }
            let text = ([state] + (active > 0 ? ["\(jobs) not updating"] : []) + [lastUpdate, reason].compactMap { $0 })
                .joined(separator: " · ")
            return (text, session.note ?? "\(session.loginHost) did not answer the last poll")
        }
    }

    @ViewBuilder
    private func actionButton(_ freshness: Freshness) -> some View {
        switch freshness {
        case .authRequired:
            Button(action: { vm.signIn(session: session) }) {
                HStack(spacing: 4) {
                    Image(systemName: "key.fill")
                        .font(.system(size: 9.5, weight: .semibold))
                        .accessibilityHidden(true)
                    Text("Sign in")
                        .font(.system(size: 11, weight: .semibold))
                }
                .foregroundStyle(pal.authBannerLabel)
                .padding(.horizontal, 9)
                .frame(height: 24)
                .background(RoundedRectangle(cornerRadius: 6).fill(pal.authTint))
                .contentShape(Rectangle())
            }
            // A plain `Button` stays in the key view loop, so the sign-in is
            // reachable with Tab and runs on Space.
            .buttonStyle(.plain)
            .disabled(vm.isShowingExample)
            .help(signInHelp)
            .accessibilityLabel("Sign in to \(session.profile)")
        case .stale, .offline:
            Button(isPaused ? "Check" : "Retry") { vm.refreshNow() }
                .controlSize(.small)
                .disabled(vm.isPolling || vm.isShowingExample)
                .help(isPaused
                    ? "Poll now; automatic polling resumes while a job runs"
                    : "Poll \(session.loginHost) again now")
                .accessibilityLabel("\(isPaused ? "Check" : "Retry") \(session.profile)")
        case .live:
            EmptyView()
        }
    }

    private var signInHelp: String {
        if vm.isShowingExample { return "Example data: actions are off" }
        let base = session.note ?? "Open an SSH sign-in for \(session.loginHost)"
        let root = vm.signInProjectRoot(
            profile: session.profile,
            loginHost: session.loginHost,
            settingsProfile: session.effectiveSettingsProfile
        )
        if root == nil, session.effectiveSettingsProfile != nil {
            return base + ". No project folder known for this account yet; the sign-in runs with your global settings."
        }
        return base
    }

    @ViewBuilder
    private func statusIndicator(_ freshness: Freshness) -> some View {
        switch freshness {
        case .authRequired:
            Image(systemName: "key.fill")
                .font(.system(size: 10, weight: .semibold))
                .foregroundStyle(pal.authGlyph)
                .frame(width: 12)
                .accessibilityLabel("sign-in needed")
        case .live:
            Circle()
                .fill(pal.healthyFill)
                .frame(width: 6.5, height: 6.5)
                .frame(width: 12)
                .accessibilityLabel("connected")
        case .stale:
            // Last known, not observed: a hollow dot.
            Circle()
                .strokeBorder(pal.textMuted, lineWidth: 1.3)
                .frame(width: 6.5, height: 6.5)
                .frame(width: 12)
                .accessibilityLabel(isPaused ? "polling paused" : "delayed")
        case .offline:
            Circle()
                .strokeBorder(pal.textMuted, lineWidth: 1.3)
                .frame(width: 6.5, height: 6.5)
                .overlay(
                    Rectangle()
                        .fill(pal.textMuted)
                        .frame(width: 8.5, height: 1.2)
                        .rotationEffect(.degrees(-45))
                )
                .frame(width: 12)
                .accessibilityLabel(isPaused ? "polling paused" : "not reachable")
        }
    }
}

// MARK: Settings

struct BarSettingsView: View {
    enum Tab: String, CaseIterable {
        case general, projects, notifications, about
    }

    @ObservedObject var vm: BarViewModel
    @ViewState var tab: Tab = .general
    @AppStorage(BarDefaults.petEnabled) private var petEnabled = true
    @AppStorage(BarDefaults.fleetSummary) private var fleetSummary = true
    @AppStorage(BarDefaults.menuBarIcon) private var menuBarIcon = MenuBarIconStyle.chip.rawValue
    @AppStorage(BarDefaults.soundForUrgentOnly) private var soundForUrgentOnly = true

    var body: some View {
        TabView(selection: $tab) {
            general.tabItem { Label("General", systemImage: "gearshape") }.tag(Tab.general)
            projects.tabItem { Label("Projects", systemImage: "folder") }.tag(Tab.projects)
            notifications.tabItem { Label("Notifications", systemImage: "bell") }.tag(Tab.notifications)
            about.tabItem { Label("About", systemImage: "info.circle") }.tag(Tab.about)
        }
        .frame(width: 480, height: 430)
        .task {
            vm.refreshLaunchAtLogin()
            await vm.loadToolInfo()
        }
    }

    private var general: some View {
        Form {
            Section {
                Toggle("Launch at login", isOn: Binding(
                    get: { vm.launchAtLogin.isEnabled },
                    set: { vm.setLaunchAtLogin($0) }
                ))
                .disabled(!vm.launchAtLogin.canChange)
            } footer: {
                if let note = vm.launchAtLogin.note { footnote(note) }
            }
            Section {
                Picker("Menu bar icon", selection: $menuBarIcon) {
                    ForEach(MenuBarIconStyle.allCases) { style in
                        Text(style.title).tag(style.rawValue)
                    }
                }
                Toggle("Show Batch in popover", isOn: $petEnabled)
                Toggle("GPU and power totals", isOn: $fleetSummary)
            }
            Section("Polling") {
                Text(vm.toolInfo.config?.pollingSummary ?? configUnavailable)
                footnote("Set poll_interval_seconds and keepalive_policy in config.toml.")
            }
        }
        .formStyle(.grouped)
    }

    private var projects: some View {
        let tracked = vm.monitoredIsExample ? [] : vm.monitoredSnapshot?.projects ?? []
        return Form {
            Section {
                if tracked.isEmpty { Text("No projects tracked yet").foregroundStyle(.secondary) }
                ForEach(Array(tracked.enumerated()), id: \.offset) { _, project in
                    let remote = !(project.remote ?? "").isEmpty
                    HStack(alignment: .firstTextBaseline, spacing: 8) {
                        VStack(alignment: .leading, spacing: 2) {
                            Text(project.alias)
                            Text(project.projectRoot)
                                .font(.system(size: 11, design: .monospaced))
                                .foregroundStyle(.secondary)
                                .lineLimit(1)
                                .truncationMode(.middle)
                                .help(project.projectRoot)
                                .textSelection(.enabled)
                        }
                        Spacer(minLength: 8)
                        VStack(alignment: .trailing, spacing: 2) {
                            Label(remote ? project.placement : "Local", systemImage: remote ? "network" : "laptopcomputer")
                                .font(.system(size: 11))
                                .help(project.remote ?? "Runs on this machine")
                            Text(project.state.words)
                                .font(.system(size: 11))
                                .foregroundStyle(.secondary)
                                .help(project.note ?? "")
                        }
                    }
                }
            }
            Section {
                Button("Open projects.toml") { vm.openProjectsFile() }
            } footer: {
                footnote("Add and remove projects in \(BarViewModel.projectsFile.path).")
            }
        }
        .formStyle(.grouped)
    }

    private var notifications: some View {
        let clock = Calendar.current.dateComponents([.hour, .minute], from: Date())
        let minute = (clock.hour ?? 0) * 60 + (clock.minute ?? 0)
        return Form {
            if vm.notificationsDenied {
                Section {
                    LabeledContent("Notifications are off for this app") {
                        Button("Open System Settings") { vm.openNotificationSettings() }
                    }
                }
            }
            Section {
                Toggle("Sound for urgent alerts only", isOn: $soundForUrgentOnly)
            } footer: {
                footnote("Urgent: a job failed, or a running job needs you.")
            }
            Section {
                LabeledContent("Quiet hours") {
                    Text(vm.toolInfo.config?.quietHoursSummary(minuteOfDay: minute) ?? configUnavailable)
                }
            } footer: {
                footnote("Other alerts wait until quiet hours end; urgent ones do not. Set [quiet_hours] in config.toml.")
            }
        }
        .formStyle(.grouped)
    }

    private var about: some View {
        Form {
            tool("hpc-compose-bar", version: vm.toolInfo.barVersion, path: vm.toolInfo.barPath)
            tool("hpc-compose", version: vm.toolInfo.hpcComposeVersion, path: vm.toolInfo.hpcComposePath)
        }
        .formStyle(.grouped)
    }

    private func tool(_ name: String, version: String?, path: String?) -> some View {
        Section(name) {
            LabeledContent("Version", value: version ?? "unknown")
            LabeledContent("Path") {
                Text(path ?? "not found")
                    .font(.system(size: 11, design: .monospaced))
                    .lineLimit(2)
                    .truncationMode(.middle)
                    .textSelection(.enabled)
            }
        }
    }

    private var configUnavailable: String {
        vm.toolInfo.configError.map { "config.toml could not be read: \($0)" } ?? "Reading config.toml…"
    }

    private func footnote(_ text: String) -> some View {
        Text(text)
            .font(.system(size: 11))
            .foregroundStyle(.secondary)
            .fixedSize(horizontal: false, vertical: true)
    }
}
