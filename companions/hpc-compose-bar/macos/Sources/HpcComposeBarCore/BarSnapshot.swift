import Foundation

public struct BarSnapshot: Codable, Sendable, Equatable {
    public let schemaVersion: Int
    public let generatedAtUnix: UInt64
    public let pollIntervalSeconds: UInt64
    public let worstAttention: VisualAttention
    public let fleetFreshness: Freshness
    /// Rust-computed fleet-level `PetState` at `generated_at_unix`
    /// (`pet_state` in `snapshot.rs`); `nil` from older snapshots.
    public let petState: PetState?
    /// Counts over `jobs`; recomputed here when the file listed a job twice.
    public let counts: FleetCounts
    /// One card per job (see `reconcileJobCards`), in file order.
    public let jobs: [JobCardSnapshot]
    /// Cards of the file left out because another card described the same job.
    public let droppedDuplicateJobs: Int
    public let sessions: [ClusterSessionSnapshot]
    /// Wake-after-sleep events coalesced into this poll (`coalesced_wake_events`
    /// in `snapshot.rs`).
    public let coalescedWakeEvents: Int
    /// Latest active snooze expiry across tracked jobs (`snoozed_until_unix`
    /// in `snapshot.rs`).
    public let snoozedUntilUnix: UInt64?
    /// Recent alert transitions, newest first.
    public let transitions: [AlertTransition]
    /// Recent cluster sign-in changes, newest first.
    public let sessionTransitions: [SessionTransition]
    /// The alerts the ledger released to the alert sinks in the last ten
    /// minutes, newest first (`banner_alerts` in `snapshot.rs`). `nil` when
    /// the snapshot has no such field, which is how an `hpc-compose-bar`
    /// that does not record released alerts writes it; a current one always
    /// writes the field, empty when nothing was released.
    public let bannerAlerts: [BannerAlert]?
    /// Earliest Unix timestamp at which a quiet-hours or flap-guard deferred
    /// alert can be released (`next_deferred_release_unix` in `snapshot.rs`).
    public let nextDeferredReleaseUnix: UInt64?
    /// What monitoring can say as a whole; `nil` from an older poller.
    public let monitoringState: MonitoringState?
    /// Every tracked project with its poll state, in `projects.toml` order;
    /// empty from an older poller.
    public let projects: [ProjectStatus]
    /// Newest successful `jobs list` of any project; `nil` if none ever
    /// succeeded (or from an older poller).
    public let lastSuccessUnix: UInt64?
    /// Fabricated example data written by `hpc-compose-bar poll --demo`: no
    /// job in it exists, so hand-offs and job control are off. The next
    /// ordinary poll brings the user's own snapshot back.
    public let demo: Bool
    /// Age after which a collector's latest reading counts as old
    /// (`telemetry_stale_after_seconds`); see `telemetryStaleAfterSeconds`.
    public let telemetryStaleAfterSeconds: UInt64?

    enum CodingKeys: String, CodingKey {
        case schemaVersion = "schema_version"
        case generatedAtUnix = "generated_at_unix"
        case pollIntervalSeconds = "poll_interval_seconds"
        case worstAttention = "worst_attention"
        case fleetFreshness = "fleet_freshness"
        case petState = "pet_state"
        case counts
        case jobs
        case sessions
        case coalescedWakeEvents = "coalesced_wake_events"
        case snoozedUntilUnix = "snoozed_until_unix"
        case transitions
        case sessionTransitions = "session_transitions"
        case bannerAlerts = "banner_alerts"
        case nextDeferredReleaseUnix = "next_deferred_release_unix"
        case monitoringState = "monitoring_state"
        case projects
        case lastSuccessUnix = "last_success_unix"
        case demo
        case telemetryStaleAfterSeconds = "telemetry_stale_after_seconds"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        schemaVersion = try c.decode(Int.self, forKey: .schemaVersion)
        generatedAtUnix = try c.decode(UInt64.self, forKey: .generatedAtUnix)
        pollIntervalSeconds = try c.decode(UInt64.self, forKey: .pollIntervalSeconds)
        fleetFreshness = try c.decode(Freshness.self, forKey: .fleetFreshness)
        let fileCounts = try c.decode(FleetCounts.self, forKey: .counts)
        let fileWorst = try c.decode(VisualAttention.self, forKey: .worstAttention)
        // A job listed twice (a project's earlier cards carried forward, or
        // two projects listing one job) is shown, counted, and acted on once.
        let reconciled = reconcileJobCards(try c.decode([JobCardSnapshot].self, forKey: .jobs))
        jobs = reconciled.jobs
        droppedDuplicateJobs = reconciled.droppedDuplicates
        if reconciled.droppedDuplicates > 0 {
            (worstAttention, counts) = fleetCounts(of: jobs, authRequiredClusters: fileCounts.authRequiredClusters)
            petState = nil
        } else {
            (worstAttention, counts) = (fileWorst, fileCounts)
            petState = c.lenient(PetState.self, forKey: .petState)
        }
        sessions = try c.decode([ClusterSessionSnapshot].self, forKey: .sessions)
        coalescedWakeEvents = c.lenient(Int.self, forKey: .coalescedWakeEvents) ?? 0
        snoozedUntilUnix = c.lenient(UInt64.self, forKey: .snoozedUntilUnix)
        // Transitions are advisory: one this app does not understand (for
        // example a newer kind) is skipped on its own and never hides the
        // jobs or the other transitions.
        transitions = (try? c.decodeIfPresent(LossyArray<AlertTransition>.self, forKey: .transitions))?
            .elements ?? []
        sessionTransitions = (try? c.decodeIfPresent(
            LossyArray<SessionTransition>.self,
            forKey: .sessionTransitions
        ))?.elements ?? []
        // Only a snapshot without the field falls back to banners from the
        // transitions. A field this app cannot read (not an array, or an
        // element of another shape) still says that the poller records what
        // the ledger released, so the unreadable part posts no banner rather
        // than one the ledger may have held back.
        bannerAlerts = c.contains(.bannerAlerts)
            ? c.lenient(LossyArray<BannerAlert>.self, forKey: .bannerAlerts)?.elements ?? []
            : nil
        nextDeferredReleaseUnix = c.lenient(UInt64.self, forKey: .nextDeferredReleaseUnix)
        // A state or project this version does not know is left out on its
        // own; the jobs and the other projects still show.
        monitoringState = c.lenient(MonitoringState.self, forKey: .monitoringState)
        projects = c.lenient(LossyArray<ProjectStatus>.self, forKey: .projects)?.elements ?? []
        lastSuccessUnix = c.lenient(UInt64.self, forKey: .lastSuccessUnix)
        demo = c.lenient(Bool.self, forKey: .demo) ?? false
        telemetryStaleAfterSeconds = c.lenient(UInt64.self, forKey: .telemetryStaleAfterSeconds)
            .flatMap { $0 > 0 ? $0 : nil }
    }

    /// The native banners this snapshot calls for, oldest first, given the
    /// keys of the banners already `announced` and of the toasts already
    /// `acknowledged`.
    ///
    /// A snapshot that lists the alerts the ledger released (`bannerAlerts`
    /// is not `nil`, even when it is empty) gets its banners from that list
    /// only: one per alert that `wantsBanner` and whose `id` is not in
    /// `announced`. Its transitions post nothing, so quiet hours, the flap
    /// guard, the array rate limit, and held-back delivery apply to banners
    /// as to every other alert sink.
    ///
    /// A snapshot without the list falls back to its transitions: one banner
    /// per job or session transition that `wantsBanner` and is neither
    /// announced nor acknowledged.
    public func bannersToPost(announced: [String], acknowledged: [String]) -> [BannerRequest] {
        var known = Set(announced)
        guard let bannerAlerts else {
            known.formUnion(acknowledged)
            let jobBanners = transitions.reversed()
                .filter { $0.wantsBanner && known.insert($0.id).inserted }
                .map { transition in
                    BannerRequest(
                        id: transition.id,
                        title: transition.title,
                        body: transition.body,
                        thread: transition.cardKey,
                        cardKey: transition.cardKey,
                        sound: transition.urgent,
                        // An urgent degradation needs action; no snooze mutes it.
                        dismissal: transition.urgent && transition.kind == .degraded
                            ? nil : AlertDismissal(alertKind: "job.\(transition.kind.rawValue)"),
                        atUnix: transition.atUnix
                    )
                }
            let sessionBanners = sessionTransitions.reversed()
                .filter { $0.wantsBanner && known.insert($0.id).inserted }
                .map { transition in
                    BannerRequest(
                        id: transition.id,
                        title: transition.title,
                        body: transition.body,
                        thread: "session|\(transition.sessionKey)",
                        cardKey: "",
                        sound: false,
                        atUnix: transition.atUnix
                    )
                }
            return jobBanners + sessionBanners
        }
        return bannerAlerts.reversed()
            .filter { $0.wantsBanner && known.insert($0.id).inserted }
            .map { alert in
                let cardKey = alert.jobCardKey.flatMap { $0.isEmpty ? nil : $0 }
                let candidateDismissal = AlertDismissal(alertKind: alert.kind)
                // A coalesced burst names one job and counts the rest; its button
                // would silently cover only the first. Alerts without a card key
                // cannot target a job, and urgent alerts cannot be snoozed.
                let dismissal: AlertDismissal? = (
                    cardKey != nil
                        && !alert.body.hasSuffix(" more)")
                        && !(candidateDismissal == .snooze && alert.urgent)
                ) ? candidateDismissal : nil
                return BannerRequest(
                    id: alert.id,
                    title: alert.title,
                    body: alert.body,
                    thread: cardKey ?? alert.sessionKey.map { "session|\($0)" } ?? alert.id,
                    cardKey: cardKey ?? "",
                    sound: alert.urgent,
                    dismissal: dismissal,
                    atUnix: alert.releasedAtUnix
                )
            }
    }

    /// Banners to post whose timestamp is within `maxAgeSeconds` of `nowUnix`
    /// (prevents replaying expired alerts from a stale cached snapshot on launch).
    public func bannersToPost(
        announced: [String],
        acknowledged: [String],
        nowUnix: UInt64,
        maxAgeSeconds: UInt64
    ) -> [BannerRequest] {
        guard nowUnix.saturatingSub(generatedAtUnix) <= maxAgeSeconds else { return [] }
        return bannersToPost(announced: announced, acknowledged: acknowledged).filter { banner in
            nowUnix.saturatingSub(banner.atUnix) <= maxAgeSeconds
        }
    }

    /// Earliest Unix timestamp at which this snapshot becomes stale
    /// (`generatedAtUnix + max(10, 2 * effectiveInterval) + 1`, saturating).
    public func staleDeadlineUnix(pollIntervalOverride: UInt64? = nil) -> UInt64 {
        let interval = max(pollIntervalSeconds, pollIntervalOverride ?? 0)
        let maxAge = max(10, interval.saturatingMul(2))
        return generatedAtUnix.saturatingAdd(maxAge).saturatingAdd(1)
    }

    /// Whether `nowUnix` is past this snapshot's freshness window (dead poller).
    public func isStale(nowUnix: UInt64, pollIntervalOverride: UInt64? = nil) -> Bool {
        let interval = max(pollIntervalSeconds, pollIntervalOverride ?? 0)
        let maxAge = max(10, interval.saturatingMul(2))
        return nowUnix.saturatingSub(generatedAtUnix) > maxAge
    }

    /// Mirrors `effective_freshness` in `snapshot.rs`: a needed sign-in and
    /// an offline fleet are kept as they are (an old snapshot never turns
    /// Offline into the milder Delayed); any other fleet freshness becomes
    /// `.stale` once the snapshot is older than two poll intervals.
    public func effectiveFreshness(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Freshness {
        if fleetFreshness == .authRequired || fleetFreshness == .offline { return fleetFreshness }
        if isStale(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride) {
            return .stale
        }
        return fleetFreshness
    }

    /// Effective freshness for one job card or cluster session: an item
    /// recorded as `.live` takes on an offline fleet, else a dead poller
    /// (`.stale`), while healthy clusters stay live when a different cluster
    /// needs a sign-in.
    public func effectiveItemFreshness(
        _ itemFreshness: Freshness,
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Freshness {
        guard itemFreshness == .live else { return itemFreshness }
        if fleetFreshness == .offline {
            return .offline
        }
        if isStale(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride) {
            return .stale
        }
        return .live
    }

    /// Sessions stably sorted with `.authRequired` first, then
    /// `.stale`/`.offline`, then `.live` (preserving snapshot order within
    /// each group) so a 4th+ cluster needing sign-in is never hidden.
    public func prioritizedSessions(
        nowUnix: UInt64? = nil,
        pollIntervalOverride: UInt64? = nil
    ) -> [ClusterSessionSnapshot] {
        func rank(_ session: ClusterSessionSnapshot) -> Int {
            let freshness = nowUnix.map {
                effectiveItemFreshness(
                    session.freshness,
                    nowUnix: $0,
                    pollIntervalOverride: pollIntervalOverride
                )
            } ?? session.freshness
            switch freshness {
            case .authRequired: return 0
            case .stale, .offline: return 1
            case .live: return 2
            }
        }
        return sessions.enumerated()
            .sorted { (rank($0.element), $0.offset) < (rank($1.element), $1.offset) }
            .map(\.element)
    }

    /// Running jobs polled through `session` (matching `settingsProfile` when
    /// present, or profile-less jobs on `loginHost`); mirrors `active_jobs_on`
    /// in `snapshot.rs`.
    public func activeJobs(on session: ClusterSessionSnapshot) -> Int {
        jobs.filter { job in
            guard !job.terminal, job.remote == session.loginHost else { return false }
            if let settingsProfile = session.settingsProfile {
                return job.profile == settingsProfile
            }
            return job.profile == nil || job.profile == session.profile
        }.count
    }

    /// Tracked projects polled through `session`, matched like
    /// `activeJobs(on:)`: on `loginHost`, by settings profile when the session
    /// has one, else profile-less projects on that host.
    public func projects(on session: ClusterSessionSnapshot) -> [ProjectStatus] {
        projects.filter { project in
            guard project.remote == session.loginHost else { return false }
            if let settingsProfile = session.settingsProfile {
                return project.profile == settingsProfile
            }
            return project.profile == nil
        }
    }

    /// How old the data behind this snapshot is (mirrors `fleet_data_age` in
    /// `render_text.rs`): since the oldest observation among jobs not observed
    /// live by the last poll, else since `lastSuccessUnix` (clamped to
    /// `generatedAtUnix`), falling back to `generatedAtUnix` only when the
    /// fleet is live or on legacy snapshots that do not record
    /// `monitoringState`/`lastSuccessUnix`. Returns `nil` when no poll has
    /// ever succeeded on a non-live modern snapshot.
    public func fleetDataAge(nowUnix: UInt64) -> UInt64? {
        if let oldestHollowJob = jobs
            .filter({ $0.freshness.isHollow })
            .compactMap(\.observedAtUnix)
            .min()
        {
            return nowUnix.saturatingSub(oldestHollowJob)
        }
        if let lastSuccess = lastSuccessUnix {
            return nowUnix.saturatingSub(min(lastSuccess, generatedAtUnix))
        }
        if fleetFreshness == .live || monitoringState == nil {
            return nowUnix.saturatingSub(generatedAtUnix)
        }
        return nil
    }

    /// Seconds until the next freshness, snooze-expiry, or menu-bar age-label
    /// change, or `nil` when no wakeup is needed at rest. Schedules age-label
    /// ticks from `fleetDataAge` immediately when `effectiveFreshness == .stale`,
    /// avoids minute wakeups for `.offline` and `.authRequired`, and wakes when
    /// the earliest future non-terminal job snooze expires even while polling is
    /// paused or manual.
    public func nextFreshnessTickDelay(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> UInt64? {
        let effective = effectiveFreshness(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
        let deadline = staleDeadlineUnix(pollIntervalOverride: pollIntervalOverride)
        let deadlineDelay: UInt64? = deadline > nowUnix ? deadline - nowUnix : nil
        let hasLiveItems = jobs.contains { $0.freshness == .live }
            || sessions.contains { $0.freshness == .live }
        let freshnessDelay: UInt64?
        switch effective {
        case .live:
            freshnessDelay = deadlineDelay
        case .stale:
            let ageDelay: UInt64? = jobs.contains { !$0.terminal }
                ? fleetDataAge(nowUnix: nowUnix).map { secondsUntilAgeLabelChanges(ageSeconds: $0) }
                : nil
            let itemStaleDelay: UInt64? = hasLiveItems ? deadlineDelay : nil
            switch (ageDelay, itemStaleDelay) {
            case let (a?, b?): freshnessDelay = min(a, b)
            case let (a?, nil): freshnessDelay = a
            case let (nil, b?): freshnessDelay = b
            case (nil, nil): freshnessDelay = nil
            }
        case .authRequired:
            freshnessDelay = hasLiveItems ? deadlineDelay : nil
        case .offline:
            freshnessDelay = nil
        }
        let snoozeDelay: UInt64? = jobs
            .filter { !$0.terminal }
            .compactMap(\.snoozedUntilUnix)
            .filter { $0 > nowUnix }
            .min()
            .map { $0 - nowUnix }
        switch (freshnessDelay, snoozeDelay) {
        case let (a?, b?): return min(a, b)
        case let (a?, nil): return a
        case let (nil, b?): return b
        case (nil, nil): return nil
        }
    }

    /// Header freshness pill copy for `freshness` at `nowUnix`, counting live
    /// cluster sessions with `effectiveItemFreshness` so the header stays
    /// consistent with the accounts footer when a poller stalls while another
    /// cluster needs sign-in.
    public func freshnessLabel(
        _ freshness: Freshness,
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> String {
        let dataAge = fleetDataAge(nowUnix: nowUnix)
        let ago: String? = dataAge.map { seconds in
            seconds < 2 ? "just now" : "\(shortAge(seconds)) ago"
        }
        let agoOrNever = ago ?? "never updated"
        // Without an active job this app polls only when the menu opens, so
        // an old snapshot then means resting, not delayed.
        let resting = freshness == .stale && !jobs.contains { !$0.terminal }
        if freshness == .live || resting, let state = monitoringState {
            let polled = projects.filter { $0.state == .live }.count
            switch state {
            case .active: break
            case .connectedIdle: if resting { return "Idle · last poll \(agoOrNever)" }
            case .partial: return "\(polled) of \(projects.count) projects updating · \(agoOrNever)"
            case .paused: return "Paused · \(agoOrNever)"
            case .unreachable: return "Unreachable · \(agoOrNever)"
            case .unreadable: return "Unreadable records · \(agoOrNever)"
            case .misconfigured: return "projects.toml invalid"
            case .noProjects: return "No projects tracked"
            case .firstSync: return "Waiting for the first poll"
            case .authRequired:
                return signInSummary(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
            }
        }
        switch freshness {
        case .live:
            let allLive = everySessionLive(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
            let prefix = allLive
                ? "Live"
                : liveSessionSummary(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
            return "\(prefix) · \(agoOrNever)"
        case .stale: return ago.map { "Delayed · \($0)" } ?? "Delayed · never updated"
        case .offline:
            guard lastSuccessUnix != nil || monitoringState == nil, let ago else {
                return "Offline · never updated"
            }
            return "Offline · last update \(ago)"
        case .authRequired:
            return signInSummary(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
        }
    }

    /// Resolves the `--profile` and `--project-root` for signing into a
    /// cluster session (`session`), or by `(displayProfile, loginHost)` from a
    /// session transition toast. When a settings profile is present, only jobs
    /// of that exact profile on `loginHost` match (never `job.profile == nil`);
    /// legacy alias-based profile-less fallback runs only when the session
    /// came from a legacy snapshot without `settingsProfile`.
    public func signInTarget(
        profile displayProfile: String,
        loginHost: String,
        session: ClusterSessionSnapshot? = nil
    ) -> SignInTarget {
        let matchedSession = session ?? sessions.first {
            $0.profile == displayProfile && $0.loginHost == loginHost
        }
        let hasExplicitSettingsProfile = matchedSession?.settingsProfile != nil
        let candidateProfile = matchedSession?.effectiveSettingsProfile
            ?? (displayProfile != loginHost && !displayProfile.isEmpty ? displayProfile : nil)
        let sessionRoot = matchedSession?.projectRoot.flatMap { $0.isEmpty ? nil : $0 }

        if let profile = candidateProfile {
            let profiledJobs = jobs.filter { $0.remote == loginHost && $0.profile == profile }
            if !profiledJobs.isEmpty || hasExplicitSettingsProfile {
                let root = sessionRoot ?? profiledJobs.first { !$0.projectRoot.isEmpty }?.projectRoot
                return SignInTarget(profile: profile, projectRoot: root)
            }
            // Legacy snapshot without `settings_profile`: a profile-less remote
            // project used its project alias as `session.profile`.
            let legacyProfileless = jobs.filter {
                $0.remote == loginHost && $0.profile == nil && $0.projectAlias == displayProfile
            }
            if !legacyProfileless.isEmpty {
                let root = sessionRoot ?? legacyProfileless.first { !$0.projectRoot.isEmpty }?.projectRoot
                return SignInTarget(profile: nil, projectRoot: root)
            }
            return SignInTarget(profile: profile, projectRoot: sessionRoot)
        }
        let profilelessJobs = jobs.filter { $0.remote == loginHost && $0.profile == nil }
        let root = sessionRoot ?? profilelessJobs.first { !$0.projectRoot.isEmpty }?.projectRoot
        return SignInTarget(profile: nil, projectRoot: root)
    }

    /// Project root to remember for `session`: the session's own `projectRoot`,
    /// else the first matching job's `projectRoot` on `loginHost` (requiring
    /// exact `job.profile == profile` when `effectiveSettingsProfile` is
    /// non-nil, and `job.profile == nil` otherwise).
    public func projectRoot(for session: ClusterSessionSnapshot) -> String? {
        if let root = session.projectRoot, !root.isEmpty { return root }
        if let profile = session.effectiveSettingsProfile {
            return jobs.first {
                $0.remote == session.loginHost && !$0.projectRoot.isEmpty && $0.profile == profile
            }?.projectRoot
        }
        return jobs.first {
            $0.remote == session.loginHost && !$0.projectRoot.isEmpty && $0.profile == nil
        }?.projectRoot
    }

    /// Automatic polling of the session stopped by the keepalive policy (no
    /// job runs there), as opposed to a cluster that could not be reached:
    /// every project on it is paused. A snapshot without projects falls back
    /// to the session's note.
    public func isPaused(_ session: ClusterSessionSnapshot) -> Bool {
        guard session.freshness != .live, session.freshness != .authRequired else { return false }
        let tracked = projects(on: session)
        if !tracked.isEmpty { return tracked.allSatisfy { $0.state == .paused } }
        return (session.note ?? "").contains("paused")
    }

    /// `2 jobs not updating · Slurm mail configured for 1`: uses Rust-computed
    /// `session.signInDetail` when present in `snapshot.json`, falling back to
    /// computing from active jobs for older snapshots.
    public func signInDetail(on session: ClusterSessionSnapshot) -> String {
        if let precomputed = session.signInDetail, !precomputed.isEmpty {
            return precomputed
        }
        let affected = jobs.filter { job in
            guard !job.terminal, job.remote == session.loginHost else { return false }
            if let settingsProfile = session.settingsProfile { return job.profile == settingsProfile }
            return job.profile == nil || job.profile == session.profile
        }
        guard monitoringState != nil, !affected.isEmpty else {
            return session.signInDetail(affectedJobs: affected.count)
        }
        let count = affected.count == 1 ? "1 job not updating" : "\(affected.count) jobs not updating"
        let mail = affected.filter { $0.notifyEmailConfigured == true }.count
        if mail == 0 { return count }
        return mail == affected.count
            ? "\(count) · Slurm mail configured"
            : "\(count) · Slurm mail configured for \(mail)"
    }

    /// Projects that the last poll did not update, in `projects.toml` order.
    public var projectsNotUpdating: [ProjectStatus] { projects.filter { $0.state != .live } }

    private func effectiveLiveSessions(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Int {
        sessions.filter {
            effectiveItemFreshness(
                $0.freshness,
                nowUnix: nowUnix,
                pollIntervalOverride: pollIntervalOverride
            ) == .live
        }.count
    }

    /// Whether every cluster session is live at `nowUnix` using
    /// `effectiveItemFreshness`. A cluster without running jobs does not hold
    /// the fleet's freshness back, so the fleet can count as live while one of
    /// its sessions is not.
    public func everySessionLive(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> Bool {
        effectiveLiveSessions(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride) == sessions.count
    }

    /// `2 of 3 clusters live`: stands in for `Live` while `everySessionLive`
    /// is false at `nowUnix`.
    public func liveSessionSummary(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> String {
        let count = effectiveLiveSessions(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride)
        return "\(count) of \(sessions.count) clusters live"
    }

    /// `Sign-in needed · 2 of 3 clusters live`: how many cluster sessions are
    /// effectively live at `nowUnix` while at least one needs a sign-in.
    public func signInSummary(
        nowUnix: UInt64,
        pollIntervalOverride: UInt64? = nil
    ) -> String {
        guard !sessions.isEmpty else { return "Sign-in needed" }
        return "Sign-in needed · \(liveSessionSummary(nowUnix: nowUnix, pollIntervalOverride: pollIntervalOverride))"
    }
}

/// Fleet-wide glance for the status item tooltip, the fleet summary, and the
/// pet's tooltip. GPU and power aggregate only live, fully observed running
/// jobs whose GPU readings are current at poll time, so a job with silent
/// nodes or a stalled GPU collector never skews the fleet numbers; how many
/// jobs contributed is kept alongside. The GPU percentage is the mean over
/// GPUs, not over jobs: each job counts with its GPU count (as one GPU while
/// the count is unknown), so eight GPUs at 90 % and one at 10 % read 81 %.
public struct FleetGlance: Equatable, Sendable {
    /// Jobs that are not finished: running and queued.
    public let activeJobs: Int
    public let runningJobs: Int
    public let queuedJobs: Int
    public let degradedJobs: Int
    /// Jobs that need operator action (failed or blocked).
    public let alerts: Int
    public let gpuUtilPct: Double?
    public let powerW: Double?
    /// Running jobs that report GPU telemetry, and how many of them the GPU
    /// and power totals include.
    public let gpuJobsReporting: Int
    public let gpuJobsCounted: Int
    /// Reporting jobs with silent nodes, whose totals would be too low.
    public let gpuJobsPartial: Int
    /// GPUs behind `gpuUtilPct` (one per job whose GPU count is unknown).
    public let gpusCounted: Int
    /// Clusters that run active jobs, sorted: the settings profile, else the
    /// remote host. This machine is not a cluster.
    public let activeClusters: [String]
    /// Whether an active job runs on this machine.
    public let hasLocalJobs: Bool
    /// What monitoring can say as a whole (`BarSnapshot.monitoringState`).
    public let monitoringState: MonitoringState?

    /// `nowUnix` (the snapshot's generation time by default) is the time
    /// the readings' ages are taken at; with it, only jobs still live at
    /// that time count (`pollIntervalOverride` as in `isStale`).
    public init(snapshot: BarSnapshot?, nowUnix: UInt64? = nil, pollIntervalOverride: UInt64? = nil) {
        let jobs = snapshot?.jobs ?? []
        let active = jobs.filter { !$0.terminal }
        activeJobs = active.count
        runningJobs = active.filter { $0.lifecycle == .running }.count
        queuedJobs = active.filter { $0.lifecycle == .queued }.count
        degradedJobs = active.filter { $0.attention == .degraded }.count
        alerts = jobs.filter { $0.attention == .actionRequired }.count
        let now = max(nowUnix ?? 0, snapshot?.generatedAtUnix ?? 0)
        let threshold = snapshot?.telemetryStaleAfterSeconds
        let reporting = active.filter { $0.lifecycle == .running && $0.reportsGpuTelemetry }
        // Live as of now: an offline fleet or a dead poller makes no job's
        // readings current, whatever the job card was written as.
        func liveNow(_ job: JobCardSnapshot) -> Bool {
            guard let snapshot, let nowUnix else { return job.freshness == .live }
            return snapshot.effectiveItemFreshness(
                job.freshness,
                nowUnix: nowUnix,
                pollIntervalOverride: pollIntervalOverride
            ) == .live
        }
        let observed = reporting.filter {
            $0.isFullyObserved && liveNow($0)
                && !$0.readingsAge(nowUnix: now, staleAfterSeconds: threshold).gpuExpired
        }
        let gpus = observed.compactMap { job -> (pct: Double, count: Double)? in
            guard let pct = job.telemetry?.gpuUtilPct ?? job.gpuUtilPct else { return nil }
            return (pct, Double(job.telemetry?.gpuCount ?? 1))
        }
        gpuUtilPct = gpus.isEmpty
            ? nil
            : gpus.reduce(0) { $0 + $1.pct * $1.count } / gpus.reduce(0) { $0 + $1.count }
        let powers = observed.compactMap { $0.telemetry?.powerW }
        powerW = powers.isEmpty ? nil : powers.reduce(0, +)
        gpuJobsReporting = reporting.count
        gpuJobsCounted = observed.count
        gpuJobsPartial = reporting.filter { !$0.isFullyObserved }.count
        gpusCounted = Int(gpus.reduce(0) { $0 + $1.count })
        activeClusters = Set(active.compactMap(\.clusterName)).sorted()
        hasLocalJobs = active.contains { $0.clusterName == nil }
        monitoringState = snapshot?.monitoringState
    }

    /// Every project was polled in the last poll (or the poller does not
    /// report its projects).
    public var everyProjectPolled: Bool { monitoringState?.everyProjectPolled ?? true }

    /// The monitoring state when it qualifies what the jobs say: some or all
    /// projects did not update (`nil` while every project was polled).
    private var monitoringCaveat: String? {
        guard let monitoringState, !monitoringState.everyProjectPolled else { return nil }
        return monitoringState.summary
    }

    /// `2 running · 1 queued`: the active jobs by life cycle; `no active
    /// jobs` without any.
    public var activeBreakdown: String {
        guard activeJobs > 0 else { return "no active jobs" }
        var parts: [String] = []
        if runningJobs > 0 { parts.append("\(runningJobs) running") }
        if queuedJobs > 0 { parts.append("\(queuedJobs) queued") }
        let other = activeJobs - runningJobs - queuedJobs
        if other > 0 { parts.append("\(other) other") }
        return parts.joined(separator: " · ")
    }

    /// `from 2 of 3 jobs`: shown when the GPU and power totals leave out a
    /// running GPU job (silent nodes, old readings, or not observed live).
    public var contributorNote: String? {
        guard gpuJobsReporting > 0, gpuJobsCounted < gpuJobsReporting else { return nil }
        return "from \(gpuJobsCounted) of \(gpuJobsReporting) jobs"
    }

    /// `from 1 of 2 jobs (1 with partial readings left out)`: the note with
    /// the reason, where there is room for it.
    public var contributorDetail: String? {
        contributorNote.map { note in
            let left = gpuJobsReporting - gpuJobsCounted
            let why = gpuJobsPartial == left ? "partial" : (gpuJobsPartial == 0 ? "old" : "partial or old")
            return "\(note) (\(left) with \(why) readings left out)"
        }
    }

    /// Where the active jobs run. A single cluster is named (`haicore`);
    /// otherwise clusters are counted without the local machine: `2 clusters`,
    /// `1 cluster + local`, or `local only`.
    public var placement: String {
        let count = activeClusters.count
        let clusters = count == 1 ? "1 cluster" : "\(count) clusters"
        if count == 0 { return "local only" }
        if hasLocalJobs { return "\(clusters) + local" }
        return count == 1 ? activeClusters[0] : clusters
    }

    private var utilizationParts: [String] {
        var parts: [String] = []
        if let gpuUtilPct { parts.append(String(format: "%.0f%% GPU", gpuUtilPct)) }
        if let powerW { parts.append(formatPower(watts: powerW)) }
        return parts
    }

    /// `hpc-compose · 2 running (1 degraded) · 92% GPU · 1.14 kW · 1 alert`;
    /// with queued jobs `3 active: 2 running · 1 queued`; GPU totals that
    /// leave a job out say from how many (`… · 1.14 kW from 1 of 2 jobs`).
    /// `lastUpdateAge` (seconds) is named while the data is not live.
    public func tooltip(freshness: Freshness, lastUpdateAge: UInt64? = nil) -> String {
        var parts = ["hpc-compose"]
        if activeJobs == 0 {
            parts.append("no active jobs")
        } else {
            let jobs = runningJobs == activeJobs
                ? "\(activeJobs) running"
                : (runningJobs == 0 && queuedJobs == activeJobs
                    ? "\(activeJobs) queued"
                    : "\(activeJobs) active: \(activeBreakdown)")
            parts.append(degradedJobs > 0 ? "\(jobs) (\(degradedJobs) degraded)" : jobs)
            var utilization = utilizationParts
            if let note = contributorNote, !utilization.isEmpty {
                utilization[utilization.count - 1] += " \(note)"
            }
            parts += utilization
        }
        if alerts > 0 { parts.append(alerts == 1 ? "1 alert" : "\(alerts) alerts") }
        if freshness == .live, let caveat = monitoringCaveat { parts.append(caveat) }
        let age = lastUpdateAge.map { " (last update \(shortAge($0)) ago)" } ?? ""
        switch freshness {
        case .live: break
        case .stale: parts.append("data delayed\(age)")
        case .offline: parts.append("offline\(age)")
        case .authRequired: parts.append("sign-in needed")
        }
        return parts.joined(separator: " · ")
    }

    /// `2 active on haicore · 92% GPU · 1.14 kW` (`7 active on 2 clusters +
    /// local · …`, `1 active, local only · …`): the pet's tooltip.
    public var bubble: String {
        guard activeJobs > 0 else {
            if alerts > 0 {
                return alerts == 1 ? "1 job needs attention" : "\(alerts) jobs need attention"
            }
            // Quiet only when every project was polled; otherwise jobs there
            // are unknown, not absent.
            if let caveat = monitoringCaveat { return "No active jobs seen · \(caveat)" }
            return "All quiet — no active jobs"
        }
        let place = activeClusters.isEmpty ? ", \(placement)" : " on \(placement)"
        return (["\(activeJobs) active\(place)"] + utilizationParts).joined(separator: " · ")
    }
}
