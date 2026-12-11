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
    static let maxHeight: CGFloat = 640
    static let headerHeight: CGFloat = 52
    static let tabsHeight: CGFloat = 40
    static let summaryHeight: CGFloat = 46
    static let errorHeight: CGFloat = 26
    static let sessionRowHeight: CGFloat = 30
    static let moreSessionsRowHeight: CGFloat = 22
    static let minListHeight: CGFloat = 120
    /// One sign-in banner row and the gap above it.
    static let signInBannerHeight: CGFloat = 44
    static let signInBannerSpacing: CGFloat = 8
    /// Header metrics shared by the header row and the pet's speech bubble.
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

private struct ToastHeightKey: PreferenceKey {
    static let defaultValue: CGFloat = 0
    static func reduce(value: inout CGFloat, nextValue: () -> CGFloat) {
        value = max(value, nextValue())
    }
}

/// The popover: header, fleet summary, filter tabs, the alert toast and the
/// sign-in banners (pinned above the list so they never cover a card), job
/// cards, diagnostics, and cluster sessions. Also rendered offscreen through
/// `NSHostingView` (see `OffscreenRenderRequest`).
struct PopoverContentView: View {
    @ObservedObject var vm: BarViewModel
    @Environment(\.colorScheme) private var colorScheme
    @AppStorage(BarDefaults.petEnabled) private var petEnabled = true
    @AppStorage(BarDefaults.menuBarIcon) private var menuBarIcon = MenuBarIconStyle.chip.rawValue
    @ViewState private var listContentHeight: CGFloat = 0
    @ViewState private var toastHeight: CGFloat = 0

    var body: some View {
        let pal = DesignPalette.forScheme(colorScheme)
        let sessions = vm.listedSessions
        let hiddenSessions = vm.hiddenSessions
        let signIns = vm.signInSessions
        let chrome = PopoverLayout.headerHeight + 1 + PopoverLayout.tabsHeight
            + (vm.showFleetSummary ? PopoverLayout.summaryHeight + 1 : 0)
            + (vm.toast != nil ? toastHeight : 0)
            + CGFloat(signIns.count) * (PopoverLayout.signInBannerHeight + PopoverLayout.signInBannerSpacing)
            + (vm.lastError != nil ? PopoverLayout.errorHeight : 0)
            + (sessions.isEmpty ? 0 : 1 + CGFloat(sessions.count) * PopoverLayout.sessionRowHeight
                + (hiddenSessions.isEmpty ? 0 : PopoverLayout.moreSessionsRowHeight))
        let listHeight = min(
            max(listContentHeight, PopoverLayout.minListHeight),
            PopoverLayout.maxHeight - chrome
        )

        VStack(spacing: 0) {
            PopoverHeader(vm: vm, pal: pal, petEnabled: $petEnabled, menuBarIcon: $menuBarIcon)
                .zIndex(2)
            Hairline(pal: pal)
            if vm.showFleetSummary {
                FleetSummaryStrip(vm: vm, pal: pal)
                    .frame(height: PopoverLayout.summaryHeight)
                    .transition(.opacity)
                Hairline(pal: pal)
            }
            FilterTabs(vm: vm, pal: pal)
                .frame(height: PopoverLayout.tabsHeight)
            if let toast = vm.toast {
                ToastView(
                    toast: toast,
                    more: vm.pendingToasts.count - 1,
                    isPopoverShown: vm.isPopoverShown,
                    pal: pal,
                    onInspect: { vm.inspectToast() },
                    onDismiss: { vm.dismissToast() }
                )
                .id(toast.id)
                .padding(.horizontal, 12)
                .padding(.top, 8)
                .background(GeometryReader { geo in
                    Color.clear.preference(key: ToastHeightKey.self, value: geo.size.height)
                })
                .transition(.move(edge: .top).combined(with: .opacity))
            }
            ForEach(signIns) { session in
                SignInBanner(
                    session: session,
                    affectedJobs: vm.snapshot?.activeJobs(on: session) ?? 0,
                    pal: pal,
                    onSignIn: { vm.signIn(session: session) }
                )
                .frame(height: PopoverLayout.signInBannerHeight)
                .padding(.horizontal, 12)
                .padding(.top, PopoverLayout.signInBannerSpacing)
            }
            jobList(pal: pal)
                .frame(height: listHeight)
            if let error = vm.lastError {
                ErrorRow(text: error, pal: pal)
                    .frame(height: PopoverLayout.errorHeight)
            }
            if !sessions.isEmpty {
                Hairline(pal: pal)
                SessionFooter(vm: vm, sessions: sessions, hiddenSessions: hiddenSessions, pal: pal)
            }
        }
        .frame(width: PopoverLayout.width)
        .background(pal.surfaceBase)
        .onPreferenceChange(ToastHeightKey.self) { height in
            MainActor.assumeIsolated { toastHeight = height }
        }
    }

    private func jobList(pal: DesignPalette) -> some View {
        let jobs = vm.jobs(for: vm.filter)
        return ScrollViewReader { proxy in
            ScrollView {
                VStack(spacing: 10) {
                    if jobs.isEmpty {
                        EmptyListView(filter: vm.filter, hasSnapshot: vm.snapshot != nil, pal: pal)
                    }
                    ForEach(jobs) { job in
                        JobCardView(job: job, vm: vm, pal: pal)
                            .id(job.id)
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
    @ViewState private var petHovering = false

    /// Width of the pet and the two buttons right of it, with their gaps
    /// and the header's trailing padding.
    private static let trailingControlsWidth = PopoverLayout.headerPadding
        + 2 * (PopoverLayout.headerButtonWidth + PopoverLayout.headerSpacing)
        + PopoverLayout.petButtonWidth

    var body: some View {
        let petHovered = petEnabled && (petHovering || vm.previewPetHover)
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
            Spacer(minLength: 8)
            if petEnabled {
                PetCompanionButton(vm: vm, pal: pal, hovering: $petHovering)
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
            .help("Refresh now (⌘R)")
            .accessibilityLabel("Refresh now")

            Menu {
                Toggle("Companion pet in popover", isOn: $petEnabled)
                Picker("Menu bar icon", selection: $menuBarIcon) {
                    ForEach(MenuBarIconStyle.allCases) { style in
                        Text(style.title).tag(style.rawValue)
                    }
                }
                if vm.notificationsDenied {
                    Divider()
                    Button("Notifications off — open Settings") {
                        vm.openNotificationSettings()
                    }
                }
                Divider()
                Button("Refresh now") { vm.refreshNow() }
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
        // The pet's speech bubble stays inside the header: left of the pet,
        // over the title while it shows, and never over the tabs or cards.
        .overlay(alignment: .trailing) {
            if petHovered {
                SpeechBubble(
                    text: FleetGlance(snapshot: vm.snapshot).bubble,
                    maxWidth: PopoverLayout.width - PopoverLayout.headerPadding - Self.trailingControlsWidth,
                    pal: pal
                )
                .padding(.trailing, Self.trailingControlsWidth)
                .transition(.scale(scale: 0.85, anchor: .trailing).combined(with: .opacity))
                .allowsHitTesting(false)
            }
        }
    }
}

/// `● Live · 4s ago` with a 2 s opacity pulse while every cluster session is
/// live, a hollow `○ 2/3 clusters live · 4s ago` when a cluster without
/// running jobs is not, a hollow `○ Delayed` once the snapshot is older than
/// two poll intervals, and the sign-in key with `Sign-in needed · 2/3 live`
/// as soon as one cluster needs a sign-in.
struct FreshnessPill: View {
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette
    @ViewState private var pulse = false

    var body: some View {
        let freshness = vm.effectiveFreshness
        let everySessionLive = vm.snapshot?.everySessionLive ?? true
        let animate = freshness == .live && everySessionLive && vm.isPopoverShown && vm.motionAllowed
        TimelineView(.animation(minimumInterval: 1, paused: !vm.isPopoverShown)) { context in
            HStack(spacing: 5) {
                indicator(freshness, everySessionLive: everySessionLive)
                Text(label(freshness, now: context.date))
                    .font(.system(size: 11, weight: .medium))
                    .monospacedDigit()
                    .foregroundStyle(freshness == .live ? pal.textSecondary : tint(freshness))
                    .lineLimit(1)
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
        case .stale, .offline:
            Circle()
                .strokeBorder(tint(freshness), lineWidth: 1.3)
                .frame(width: 7, height: 7)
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
        guard let snapshot = vm.snapshot else { return "No data yet" }
        let age = Int(clamping: unixTimestamp(now).saturatingSub(snapshot.generatedAtUnix))
        let ago = age < 2 ? "just now" : "\(compactAge(age)) ago"
        switch freshness {
        case .live: return "\(snapshot.everySessionLive ? "Live" : snapshot.liveSessionSummary) · \(ago)"
        case .stale: return "Delayed · \(ago)"
        case .offline: return "Offline"
        case .authRequired: return snapshot.signInSummary
        }
    }
}

func compactAge(_ seconds: Int) -> String {
    if seconds < 60 { return "\(seconds)s" }
    if seconds < 3600 { return "\(seconds / 60)m" }
    return "\(seconds / 3600)h"
}

// MARK: Tabs, summary, toast

struct FilterTabs: View {
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette
    @Namespace private var pill

    var body: some View {
        HStack(spacing: 2) {
            ForEach(JobFilter.allCases) { filter in
                let selected = vm.filter == filter
                let count = vm.jobs(for: filter).count
                Button {
                    withAnimation(vm.motionAllowed ? .spring(response: 0.3, dampingFraction: 0.8) : nil) {
                        vm.filter = filter
                    }
                } label: {
                    HStack(spacing: 5) {
                        Text(filter.rawValue)
                            .font(.system(size: 11.5, weight: selected ? .semibold : .medium))
                        Text("\(count)")
                            .font(.system(size: 10.5, weight: .semibold))
                            .monospacedDigit()
                            .foregroundStyle(filter == .alerts && count > 0 ? pal.actionLabel : pal.textSecondary)
                    }
                    .foregroundStyle(selected ? pal.textPrimary : pal.textSecondary)
                    .frame(maxWidth: .infinity)
                    .frame(height: 24)
                    .background {
                        if selected {
                            Capsule()
                                .fill(pal.surfaceCard)
                                .overlay(Capsule().strokeBorder(pal.borderHairline, lineWidth: 1))
                                .shadow(color: .black.opacity(0.12), radius: 2, y: 1)
                                .matchedGeometryEffect(id: "selected-filter", in: pill)
                        }
                    }
                    .contentShape(Capsule())
                }
                .buttonStyle(.plain)
                .accessibilityLabel("\(filter.rawValue), \(count) jobs")
                .accessibilityAddTraits(selected ? .isSelected : [])
            }
        }
        .padding(3)
        .background(Capsule().fill(pal.surfaceInset))
        .padding(.horizontal, 12)
        .padding(.top, 8)
        .padding(.bottom, 2)
    }
}

struct FleetSummaryStrip: View {
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette

    var body: some View {
        let counts = vm.snapshot?.counts
        let glance = FleetGlance(snapshot: vm.snapshot)
        let utilization = [
            glance.gpuUtilPct.map { String(format: "%.0f%%", $0) },
            glance.powerW.map { formatPower(watts: $0) },
        ].compactMap { $0 }.joined(separator: " · ")
        // Fixed columns, each as wide as its label plus a gap, so counts keep
        // their place when they change. The widths leave room for the widest
        // reading, `100% · 12.3 kW`, at the trailing edge.
        HStack(spacing: 0) {
            // Every job that is not finished, whatever its state.
            count(glance.activeJobs, "ACTIVE", pal.healthyFill)
                .frame(width: 48, alignment: .leading)
            count(counts?.degraded ?? 0, "DEGRADED", pal.degradedFill)
                .frame(width: 62, alignment: .leading)
            // Every job that needs action, running ones included.
            count(counts?.actionRequired ?? 0, "NEEDS ACTION", pal.actionFill)
                .frame(width: 80, alignment: .leading)
            count(counts?.completedUnseen ?? 0, "DONE", pal.textSecondary)
                .fixedSize()
            Spacer(minLength: 8)
            // Fully observed live jobs only (see `FleetGlance`).
            VStack(alignment: .trailing, spacing: 2) {
                value(utilization.isEmpty ? "—" : utilization, active: !utilization.isEmpty)
                caption("GPU · POWER")
            }
            .fixedSize()
            .accessibilityElement(children: .combine)
        }
        .padding(.horizontal, 16)
        .background(pal.surfaceCard.opacity(0.65))
    }

    /// A job count with its state dot, above the caption naming the state.
    private func count(_ number: Int, _ label: String, _ dot: Color) -> some View {
        VStack(alignment: .leading, spacing: 2) {
            HStack(spacing: 5) {
                Circle()
                    .fill(number > 0 ? dot : pal.textMuted.opacity(0.45))
                    .frame(width: 6, height: 6)
                    .accessibilityHidden(true)
                value("\(number)", active: number > 0)
            }
            caption(label)
        }
        .accessibilityElement(children: .combine)
    }

    private func value(_ text: String, active: Bool) -> some View {
        Text(text)
            .font(.system(size: 14, weight: .semibold))
            .monospacedDigit()
            .foregroundStyle(active ? pal.textPrimary : pal.textMuted)
            .lineLimit(1)
            .fixedSize()
    }

    private func caption(_ text: String) -> some View {
        Text(text)
            .font(.system(size: 9, weight: .semibold))
            .kerning(0.4)
            .foregroundStyle(pal.textSecondary)
            .lineLimit(1)
            .fixedSize()
    }
}

/// In-popover alert for an unacknowledged job transition or cluster sign-in
/// change.
struct ToastView: View {
    let toast: AlertToast
    let more: Int
    let isPopoverShown: Bool
    let pal: DesignPalette
    let onInspect: () -> Void
    let onDismiss: () -> Void

    var body: some View {
        let icon = iconColor
        let label = labelColor
        let summary = more > 0 ? "\(toast.summary) (+\(more))" : toast.summary
        HStack(alignment: .center, spacing: 8) {
            Image(systemName: symbol)
                .font(.system(size: 14, weight: .semibold))
                .foregroundStyle(icon)
                .frame(width: 16)
                .accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 2) {
                HStack(spacing: 5) {
                    Text(toast.title)
                        .font(.system(size: 12, weight: .semibold))
                        .monospacedDigit()
                        .foregroundStyle(pal.textPrimary)
                        .lineLimit(1)
                        .truncationMode(.middle)
                        .help(toast.title)
                    TimelineView(.animation(minimumInterval: 1, paused: !isPopoverShown)) { context in
                        Text("· \(relativeAge(now: context.date))")
                            .font(.system(size: 10.5))
                            .monospacedDigit()
                            .foregroundStyle(pal.textMuted)
                            .fixedSize()
                    }
                }
                Text(breakingBetweenClauses(summary))
                    .font(.system(size: 11))
                    .monospacedDigit()
                    .foregroundStyle(pal.textSecondary)
                    .lineLimit(2)
                    .truncationMode(.tail)
                    .fixedSize(horizontal: false, vertical: true)
                    .help(summary)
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
            .help("Dismiss")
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
        .accessibilityLabel("\(toast.title): \(toast.summary)")
    }

    /// Label of the button running `onInspect`; a reconnect needs no action.
    private var primaryAction: String? {
        switch toast {
        case .job: return "Inspect"
        case .session(let transition): return transition.kind == .signInRequired ? "Sign in" : nil
        }
    }

    /// Icon and border accent: uses `degradedLabel` so Light-mode degraded
    /// icons meet non-text contrast against `surfaceCard`.
    private var iconColor: Color {
        switch toast {
        case .job(let transition):
            switch transition.kind {
            case .failed: return pal.actionFill
            case .degraded: return transition.urgent ? pal.actionFill : pal.degradedLabel
            case .completed, .ready, .recovered: return pal.healthyFill
            }
        case .session(let transition):
            return transition.kind == .signInRequired ? pal.authGlyph : pal.healthyFill
        }
    }

    /// WCAG 2.1 AA text/button foreground against `surfaceCard`.
    private var labelColor: Color {
        switch toast {
        case .job(let transition):
            switch transition.kind {
            case .failed: return pal.actionLabel
            case .degraded: return transition.urgent ? pal.actionLabel : pal.degradedLabel
            case .completed, .ready, .recovered: return pal.healthyLabel
            }
        case .session(let transition):
            return transition.kind == .signInRequired ? pal.authBannerLabel : pal.healthyLabel
        }
    }

    private var symbol: String {
        switch toast {
        case .job(let transition):
            switch transition.kind {
            case .failed: return "xmark.octagon.fill"
            case .degraded: return transition.urgent ? "exclamationmark.octagon.fill" : "exclamationmark.triangle.fill"
            case .completed: return "checkmark.circle.fill"
            case .ready: return "checkmark.seal.fill"
            // The job card's healthy glyph (`JobStatusGlyph`).
            case .recovered: return "circle.fill"
            }
        case .session(let transition):
            // The session row's sign-in key, or its live dot once reconnected.
            return transition.kind == .signInRequired ? "key.fill" : "circle.fill"
        }
    }

    private func relativeAge(now: Date) -> String {
        let age = Int(clamping: unixTimestamp(now).saturatingSub(toast.atUnix))
        return age < 5 ? "just now" : "\(compactAge(age)) ago"
    }
}

struct EmptyListView: View {
    let filter: JobFilter
    let hasSnapshot: Bool
    let pal: DesignPalette

    var body: some View {
        let (symbol, title, detail): (String, String, String) = {
            if !hasSnapshot {
                return ("cpu", "No snapshot yet", "Run `hpc-compose-bar poll --demo` to preview the bar.")
            }
            switch filter {
            case .all:
                return ("cpu", "No tracked jobs", "Track a project in projects.toml, then refresh.")
            case .active:
                return ("moon.zzz", "No active jobs", "Background polling resumes when a job is running.")
            case .alerts:
                return ("checkmark.seal", "No alerts", "Nothing needs your attention.")
            }
        }()
        VStack(spacing: 6) {
            Image(systemName: symbol)
                .font(.system(size: 18))
                .foregroundStyle(pal.textMuted)
            Text(title)
                .font(.system(size: 12.5, weight: .medium))
                .foregroundStyle(pal.textPrimary)
            Text(LocalizedStringKey(detail))
                .font(.system(size: 11))
                .foregroundStyle(pal.textSecondary)
                .multilineTextAlignment(.center)
        }
        .frame(maxWidth: .infinity)
        .padding(.vertical, 24)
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

// MARK: Sessions

/// One row above the job list for a cluster that needs a sign-in: what is
/// affected, and the button that opens the sign-in. Blue is the sign-in
/// colour and stays on the glyph and the labels.
struct SignInBanner: View {
    let session: ClusterSessionSnapshot
    /// Running jobs that stopped updating with the session.
    let affectedJobs: Int
    let pal: DesignPalette
    let onSignIn: () -> Void

    var body: some View {
        let detail = session.signInDetail(affectedJobs: affectedJobs)
        HStack(spacing: 10) {
            Image(systemName: "key.fill")
                .font(.system(size: 13, weight: .semibold))
                .foregroundStyle(pal.authGlyph)
                .frame(width: 16)
                .accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 2) {
                Text(session.signInTitle)
                    .font(.system(size: 12, weight: .semibold))
                    .foregroundStyle(pal.authBannerLabel)
                    .lineLimit(1)
                    .truncationMode(.middle)
                Text(detail)
                    .font(.system(size: 10.5))
                    .monospacedDigit()
                    .foregroundStyle(pal.textSecondary)
                    .lineLimit(1)
                    .truncationMode(.tail)
            }
            .help("\(session.signInTitle) · \(detail)")
            .accessibilityElement(children: .combine)
            Spacer(minLength: 4)
            Button(action: onSignIn) {
                Text("Sign in")
                    .font(.system(size: 11.5, weight: .semibold))
                    .foregroundStyle(pal.authBannerLabel)
                    .padding(.horizontal, 12)
                    .frame(height: 28)
                    .background(RoundedRectangle(cornerRadius: 7, style: .continuous).fill(pal.surfaceCard))
                    .overlay(
                        RoundedRectangle(cornerRadius: 7, style: .continuous)
                            .strokeBorder(pal.authGlyph.opacity(0.45), lineWidth: 1)
                    )
                    .contentShape(Rectangle())
            }
            // A plain `Button` stays in the key view loop, so the sign-in is
            // reachable with Tab and runs on Space.
            .buttonStyle(.plain)
            .help(session.note ?? "Open an SSH sign-in for \(session.loginHost)")
            .accessibilityLabel("Sign in to \(session.profile)")
        }
        .padding(.leading, 12)
        .padding(.trailing, 8)
        .frame(maxWidth: .infinity, maxHeight: .infinity)
        .background(RoundedRectangle(cornerRadius: 8, style: .continuous).fill(pal.authTint))
    }
}

struct SessionFooter: View {
    @ObservedObject var vm: BarViewModel
    let sessions: [ClusterSessionSnapshot]
    let hiddenSessions: [ClusterSessionSnapshot]
    let pal: DesignPalette

    var body: some View {
        TimelineView(.animation(minimumInterval: 1, paused: !vm.isPopoverShown)) { context in
            let now = unixTimestamp(context.date)
            VStack(spacing: 0) {
                ForEach(sessions) { session in
                    let freshness = vm.effectiveFreshness(for: session)
                    HStack(spacing: 8) {
                        statusIndicator(freshness)
                        Text(session.profile)
                            .font(.system(size: 12, weight: .medium))
                            .foregroundStyle(pal.textPrimary)
                        Spacer()
                        if freshness == .authRequired {
                            Text(session.notifyEmailConfigured ? "Slurm mail active" : "alerts paused")
                                .font(.system(size: 10.5))
                                .foregroundStyle(pal.textSecondary)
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
                                .padding(.vertical, 3)
                                .background(RoundedRectangle(cornerRadius: 6).fill(pal.authTint))
                            }
                            .buttonStyle(.plain)
                            .help(session.note ?? "Open an SSH sign-in for \(session.loginHost)")
                            .accessibilityLabel("Sign in to \(session.profile)")
                        } else if let deadline = session.deadlineUnix, deadline > now {
                            Text("SSH · \(formatSessionCountdown(remainingSeconds: deadline - now)) left")
                                .font(.system(size: 11))
                                .monospacedDigit()
                                .foregroundStyle(pal.textSecondary)
                        } else {
                            Text("—")
                                .font(.system(size: 11, design: .monospaced))
                                .foregroundStyle(pal.textSecondary)
                                .accessibilityLabel("no session timer")
                        }
                    }
                    .padding(.horizontal, 16)
                    .frame(height: PopoverLayout.sessionRowHeight)
                    .accessibilityElement(children: .contain)
                }
                if !hiddenSessions.isEmpty {
                    let hiddenAuth = hiddenSessions.filter { $0.freshness == .authRequired }.count
                    let label = hiddenAuth > 0
                        ? "+\(hiddenSessions.count) more · \(hiddenAuth) sign-in needed"
                        : "+\(hiddenSessions.count) more"
                    let tooltip = hiddenSessions.map { "\($0.profile) (\($0.loginHost))" }.joined(separator: ", ")
                    HStack {
                        Text(label)
                            .font(.system(size: 10.5, weight: .medium))
                            .monospacedDigit()
                            .foregroundStyle(pal.textSecondary)
                        Spacer(minLength: 0)
                    }
                    .padding(.horizontal, 16)
                    .frame(height: PopoverLayout.moreSessionsRowHeight)
                    .help(tooltip)
                    .accessibilityElement(children: .ignore)
                    .accessibilityLabel("\(hiddenSessions.count) more cluster sessions: \(tooltip)")
                }
            }
            .background(pal.surfaceInset)
        }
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
                .accessibilityLabel("live")
        case .stale:
            // Last known, not observed: a hollow dot.
            Circle()
                .strokeBorder(pal.textMuted, lineWidth: 1.3)
                .frame(width: 6.5, height: 6.5)
                .frame(width: 12)
                .accessibilityLabel("delayed")
        case .offline:
            Circle()
                .strokeBorder(pal.textMuted, lineWidth: 1.3)
                .frame(width: 6.5, height: 6.5)
                .frame(width: 12)
                .accessibilityLabel("offline")
        }
    }
}

// MARK: Settings

struct BarSettingsView: View {
    @AppStorage(BarDefaults.petEnabled) private var petEnabled = true
    @AppStorage(BarDefaults.menuBarIcon) private var menuBarIcon = MenuBarIconStyle.chip.rawValue

    var body: some View {
        Form {
            Toggle("Companion pet in popover", isOn: $petEnabled)
            Picker("Menu bar icon", selection: $menuBarIcon) {
                ForEach(MenuBarIconStyle.allCases) { style in
                    Text(style.title).tag(style.rawValue)
                }
            }
        }
        .padding(20)
        .frame(width: 360)
    }
}
