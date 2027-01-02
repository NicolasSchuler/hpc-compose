import AppKit
import HpcComposeBarCore
import SwiftUI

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
/// list, the GPU totals, search, the alert toast (pinned above the list so it
/// never covers a card), job cards, diagnostics, and the accounts list. The
/// list gets the height the measured chrome above and below leaves. Also
/// rendered offscreen through `NSHostingView` (see `OffscreenRenderRequest`).
struct PopoverContentView: View {
    let vm: BarViewModel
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
                    FleetTotalsSlot(vm: vm, pal: pal)
                }
                SearchSlot(vm: vm, pal: pal)
                ToastSlot(vm: vm, pal: pal)
            }
            .background(GeometryReader { geo in
                Color.clear.preference(key: TopChromeHeightKey.self, value: geo.size.height)
            })
            JobListSection(vm: vm, pal: pal)
                .frame(height: listHeight)
            VStack(spacing: 0) {
                ErrorSlot(vm: vm, pal: pal)
                AccountsSlot(vm: vm, pal: pal)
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
        .onPreferenceChange(ListContentHeightKey.self) { height in
            MainActor.assumeIsolated { listContentHeight = height }
        }
    }
}

/// Isolates `settings.showFleetSummary` observation from `PopoverContentView`.
private struct FleetTotalsSlot: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        if vm.showFleetSummary {
            FleetTotalsLine(vm: vm, pal: pal)
                .transition(.opacity)
        }
    }
}

/// Isolates `selection.searchText` observation for the search field slot.
private struct SearchSlot: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        if vm.offersSearch {
            SearchField(vm: vm, pal: pal)
        }
    }
}

/// Isolates `toasts.pendingToasts` observation so toast ticks/dismissals never
/// invalidate the header, tally, job list, or accounts views.
private struct ToastSlot: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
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
}

/// Isolates `polling.lastError` observation from the rest of the popover.
private struct ErrorSlot: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        if let error = vm.lastError {
            ErrorRow(text: error, pal: pal)
                .frame(height: PopoverLayout.errorHeight)
        }
    }
}

/// Isolates `clock.clockTick` session-sorting observation from `PopoverContentView`.
private struct AccountsSlot: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        if !vm.sortedSessions.isEmpty {
            Hairline(pal: pal)
            AccountsSection(vm: vm, pal: pal)
        }
    }
}

/// Isolates `selection` observation (filter, search, selection, scroll target)
/// inside the scrollable job list.
private struct JobListSection: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let entries = vm.listEntries(for: vm.filter)
        let compact = usesCompactRows(entries)
        ScrollViewReader { proxy in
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
            .onChange(of: vm.scrollTargetJobId, initial: true) { _, _ in
                scrollToTargetIfShown(using: proxy)
            }
            .onChange(of: vm.isPopoverShown) { _, shown in
                if shown { scrollToTargetIfShown(using: proxy) }
            }
            .onChange(of: vm.selectedJobId) { _, selected in
                if let selected { proxy.scrollTo(selected) }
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

// MARK: Header

struct PopoverHeader: View {
    let vm: BarViewModel
    let pal: DesignPalette
    @Binding var petEnabled: Bool
    @Binding var menuBarIcon: String

    var body: some View {
        @Bindable var settings = vm.settings
        HStack(spacing: PopoverLayout.headerSpacing) {
            Image(nsImage: MenuBarIconRenderer.render(attention: .none, freshness: .live, pet: false))
                .renderingMode(.template)
                .foregroundStyle(pal.textPrimary)
                .frame(width: 30, height: 30)
                .background(RoundedRectangle(cornerRadius: DesignRadii.row, style: .continuous).fill(pal.surfaceCard))
                .overlay(
                    RoundedRectangle(cornerRadius: DesignRadii.row, style: .continuous)
                        .strokeBorder(pal.borderHairline, lineWidth: 1)
                )
                .accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 2) {
                Text("hpc-compose")
                    .font(.system(size: DesignTypography.popoverTitle, weight: .semibold))
                    .foregroundStyle(pal.textPrimary)
                // Example data and an empty list say below what they are.
                if vm.snapshot != nil, !vm.isShowingExample {
                    FreshnessPill(vm: vm, pal: pal)
                }
            }
            Spacer(minLength: 0)
            if petEnabled {
                PetCompanionButton(vm: vm, pal: pal)
            }
            HeaderRefreshButton(vm: vm, pal: pal)
            Menu {
                Toggle("GPU and power totals", isOn: $settings.showFleetSummary)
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
                    .font(.system(size: DesignTypography.cardTitle))
                    .foregroundStyle(pal.textSecondary)
                    .frame(width: PopoverLayout.headerButtonWidth, height: minimumClickTarget)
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

/// Isolates `polling.isPolling` observation to the refresh icon button alone.
private struct HeaderRefreshButton: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        Button(action: { vm.refreshNow() }) {
            Group {
                if vm.isPolling {
                    ProgressView()
                        .controlSize(.small)
                        .scaleEffect(0.75)
                } else {
                    Image(systemName: "arrow.clockwise")
                        .font(.system(size: DesignTypography.body, weight: .medium))
                }
            }
            .foregroundStyle(pal.textSecondary)
            .frame(width: PopoverLayout.headerButtonWidth, height: minimumClickTarget)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .disabled(vm.isPolling)
        .keyboardShortcut("r", modifiers: .command)
        .help("Refresh your tracked jobs now (⌘R)")
        .accessibilityLabel("Refresh now")
    }
}

/// `● Live · 4s ago` with a 2 s opacity pulse while every cluster session is
/// live, a hollow `○ 2 of 3 clusters live · 4s ago` when a cluster without
/// running jobs is not, a hollow `○ Delayed · 12m ago` once the snapshot is
/// older than two poll intervals, `Offline · last update 2h ago`, and the
/// sign-in key with `Sign-in needed · 2 of 3 clusters live` as soon as one
/// cluster needs a sign-in.
struct FreshnessPill: View {
    let vm: BarViewModel
    let pal: DesignPalette
    @ViewState private var pulse = false

    var body: some View {
        let freshness = vm.effectiveFreshness
        let everyProjectPolled = vm.snapshot?.monitoringState?.everyProjectPolled ?? true
        let everySessionLive = vm.everySessionEffectivelyLive && everyProjectPolled
        let animate = freshness == .live && everySessionLive && vm.isPopoverShown && vm.motionAllowed
        TimelineView(.animation(minimumInterval: BarTimings.liveClockIntervalSeconds, paused: !vm.isPopoverShown)) { context in
            HStack(spacing: 5) {
                indicator(freshness, everySessionLive: everySessionLive)
                Text(label(freshness, now: context.date))
                    .font(.system(size: DesignTypography.callout, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(freshness == .live ? pal.textSecondary : tint(freshness))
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
                    pulse
                        ? .easeInOut(duration: BarTimings.pulseDurationSeconds).repeatForever(autoreverses: true)
                        : .default,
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
                .font(.system(size: DesignTypography.microGlyph, weight: .semibold))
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

/// The notice above example data: it is not the user's jobs, and nothing in
/// it can be acted on. The user's own polling and alerts carry on.
struct ExampleDataBanner: View {
    let vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        HStack(spacing: 10) {
            Image(systemName: "eye.trianglebadge.exclamationmark")
                .font(.system(size: DesignTypography.cardTitle, weight: .semibold))
                .foregroundStyle(pal.degradedLabel)
                .accessibilityHidden(true)
            Text("Example data, not your jobs")
                .font(.system(size: DesignTypography.body, weight: .semibold))
                .foregroundStyle(pal.textPrimary)
            Spacer(minLength: 4)
            Button("Leave") { vm.exitExampleData() }
                .buttonStyle(CardButtonStyle(pal: pal))
                .keyboardShortcut(.cancelAction)
                .help("Back to your own jobs")
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 5)
        .background(pal.degradedTint)
        .help(vm.monitoredIsExample
            ? "Written by poll --demo. Actions are off; Leave polls your own jobs again."
            : "Actions are off. Your own jobs keep updating.")
        .accessibilityElement(children: .contain)
    }
}

struct ErrorRow: View {
    let text: String
    let pal: DesignPalette

    var body: some View {
        HStack(spacing: 6) {
            Image(systemName: "exclamationmark.triangle.fill")
                .font(.system(size: DesignTypography.caption))
                .foregroundStyle(pal.degradedLabel)
            Text(text)
                .font(.system(size: DesignTypography.footnote))
                .foregroundStyle(pal.textSecondary)
                .lineLimit(1)
                .truncationMode(.tail)
            Spacer(minLength: 0)
        }
        .padding(.horizontal, 16)
        .help(text)
    }
}
