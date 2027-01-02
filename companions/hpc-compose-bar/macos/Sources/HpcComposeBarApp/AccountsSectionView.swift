import HpcComposeBarCore
import SwiftUI

/// The cluster accounts that need something, each with what that means for
/// its jobs and the one button that helps (Sign in, Retry). The header counts
/// the connected ones; Show all lists them too. While every session is live
/// there is nothing to do here, so the list folds into one line.
struct AccountsSection: View {
    let vm: BarViewModel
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
                    .font(.system(size: DesignTypography.callout, weight: .medium))
                    .monospacedDigit()
                Image(systemName: "checkmark")
                    .font(.system(size: DesignTypography.caption, weight: .bold))
                    .foregroundStyle(pal.healthyLabel)
                Spacer(minLength: 4)
                Image(systemName: "chevron.down")
                    .font(.system(size: DesignTypography.caption, weight: .bold))
                    .rotationEffect(.degrees(vm.accountsExpanded ? 180 : 0))
            }
            .foregroundStyle(pal.textSecondary)
            .padding(.horizontal, 16)
            .frame(height: minimumClickTarget)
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
        return TimelineView(.animation(minimumInterval: BarTimings.liveClockIntervalSeconds, paused: !vm.isPopoverShown)) { context in
            let now = unixTimestamp(context.date)
            VStack(spacing: 0) {
                // The line above already says that every account is connected.
                if !vm.everyAccountHealthy {
                    HStack(spacing: 6) {
                        Text("ACCOUNTS")
                            .font(.system(size: DesignTypography.caption, weight: .semibold))
                            .kerning(0.5)
                            .foregroundStyle(pal.textSecondary)
                        Text(summary(all))
                            .font(.system(size: DesignTypography.footnote))
                            .monospacedDigit()
                            .foregroundStyle(pal.textSecondary)
                            .lineLimit(1)
                        Spacer(minLength: 4)
                        if vm.accountsExpanded || listed.count < all.count {
                            Button(vm.accountsExpanded ? "Show fewer" : "Show all", action: toggle)
                                .buttonStyle(.plain)
                                .font(.system(size: DesignTypography.footnote, weight: .semibold))
                                .foregroundStyle(pal.textPrimary)
                                .clickTarget()
                                .accessibilityLabel(vm.accountsExpanded ? "Show fewer accounts" : "Show all \(all.count) accounts")
                        }
                    }
                    .padding(.horizontal, 16)
                    .frame(height: minimumClickTarget)
                }
                ForEach(listed) { session in
                    AccountRow(vm: vm, session: session, now: now, pal: pal)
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
    let vm: BarViewModel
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
                        .font(.system(size: DesignTypography.body, weight: .medium))
                        .foregroundStyle(pal.textPrimary)
                        .lineLimit(1)
                        .layoutPriority(1)
                    if session.loginHost != session.profile {
                        Text(session.loginHost)
                            .font(.system(size: DesignTypography.footnote, design: .monospaced))
                            .foregroundStyle(pal.textSecondary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                    }
                }
                Text(detail.text)
                    .font(.system(size: DesignTypography.footnote))
                    .monospacedDigit()
                    .foregroundStyle(freshness == .authRequired ? pal.authBannerLabel : pal.textSecondary)
                    .lineLimit(1)
                    .truncationMode(.tail)
                    .help(detail.help)
                    .accessibilityHint(detail.help)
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

    private func detailLine(_ freshness: Freshness) -> (text: String, help: String) {
        let active = vm.snapshot?.activeJobs(on: session) ?? 0
        let jobs = active == 1 ? "1 active job" : "\(active) active jobs"
        func joined(_ parts: String?...) -> String { parts.compactMap { $0 }.joined(separator: " · ") }
        switch freshness {
        case .authRequired:
            let detail = vm.snapshot?.signInDetail(on: session) ?? session.signInDetail(affectedJobs: active)
            let affected = detail.components(separatedBy: " · ").first ?? detail
            return (joined(affected, lastUpdate), joined(detail, session.note ?? "Open an SSH sign-in for \(session.loginHost)"))
        case .live:
            let deadline = session.connectionDeadline(nowUnix: now)
            return ("Connected · \(jobs)", joined(deadline, deadline == nil
                ? "Polled through \(session.loginHost)" : session.connectionDeadlineHelp))
        case .stale, .offline:
            if isPaused {
                return (joined("Paused while nothing runs", lastUpdate),
                        session.note ?? "Automatic polling stops while nothing runs; only a manual refresh finds new jobs")
            }
            let state = freshness == .offline ? "Not reachable" : "Delayed"
            return (joined(state, active > 0 ? jobs : nil, lastUpdate),
                    session.note ?? "\(session.loginHost) did not answer the last poll")
        }
    }

    @ViewBuilder
    private func actionButton(_ freshness: Freshness) -> some View {
        switch freshness {
        case .authRequired:
            Button { vm.signIn(session: session) } label: {
                HStack(spacing: 4) {
                    Image(systemName: "key.fill")
                        .font(.system(size: DesignTypography.caption, weight: .semibold))
                        .accessibilityHidden(true)
                    Text("Sign in")
                }
            }
            .buttonStyle(CardButtonStyle(pal: pal, tint: pal.authBannerLabel))
            .disabled(vm.isShowingExample)
            .help(signInHelp)
            .accessibilityLabel("Sign in to \(session.profile)")
        case .stale, .offline:
            Button(isPaused ? "Check" : "Retry") { vm.refreshNow() }
                .buttonStyle(CardButtonStyle(pal: pal))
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
            loginHost: session.loginHost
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
                .font(.system(size: DesignTypography.caption, weight: .semibold))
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
