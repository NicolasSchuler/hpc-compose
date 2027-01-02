import Foundation

public struct AlertTransition: Codable, Sendable, Equatable, Identifiable {
    public let jobId: String
    public let displayName: String
    public let profile: String?
    public let remote: String?
    public let kind: TransitionKind
    public let summary: String
    public let atUnix: UInt64
    public let urgent: Bool

    enum CodingKeys: String, CodingKey {
        case jobId = "job_id"
        case displayName = "display_name"
        case profile
        case remote
        case kind
        case summary
        case atUnix = "at_unix"
        case urgent
    }

    /// Stable key (`cluster|job|kind|at`) for acknowledgements and banner dedup.
    public var id: String { "\(clusterScope(profile: profile, remote: remote))|\(jobId)|\(kind.rawValue)|\(atUnix)" }

    /// Identifies the job card this transition belongs to (see `JobCardSnapshot.id`).
    public var cardKey: String { jobCardKey(profile: profile, remote: remote, jobId: jobId) }

    /// Same wording as the Rust ledger events (`alert_event_from_transition`).
    public var label: String {
        switch kind {
        case .failed: return "failed"
        case .degraded: return urgent ? "needs action" : "degraded"
        case .completed: return "completed"
        case .ready: return "ready"
        case .recovered: return "recovered"
        }
    }

    public var title: String { "\(displayName) \(label)" }

    /// Same text as the body of the Rust ledger event: `summary` and the job.
    /// A leading clause of `summary` that only repeats `label` is left out.
    public var body: String {
        alertBody(detail: withoutRepeatedLabel(summary, label: label), subject: "job \(jobId)")
    }

    /// Whether the transition gets a native banner when the snapshot does
    /// not list the alerts the ledger released (`BarSnapshot.bannerAlerts`
    /// is `nil`): failures, degradations, and completions do; services
    /// becoming ready and recoveries only show inside the popover. A
    /// snapshot that lists the released alerts gets its banners from those
    /// instead (see `BarSnapshot.bannersToPost`).
    public var wantsBanner: Bool { kind != .ready && kind != .recovered }
}

/// Alert-worthy change of one cluster session (`SessionTransition` in `snapshot.rs`).
public struct SessionTransition: Codable, Sendable, Equatable, Identifiable {
    public let profile: String
    public let loginHost: String
    public let kind: SessionTransitionKind
    public let summary: String
    public let atUnix: UInt64
    /// Non-terminal jobs polled through this session.
    public let affectedJobs: Int

    enum CodingKeys: String, CodingKey {
        case profile
        case loginHost = "login_host"
        case kind
        case summary
        case atUnix = "at_unix"
        case affectedJobs = "affected_jobs"
    }

    /// Stable key (`session|profile|host|kind|at`) for acknowledgements and
    /// banner dedup, distinct from every job transition key.
    public var id: String { "session|\(sessionKey)|\(kind.rawValue)|\(atUnix)" }

    /// Identifies the session row this transition belongs to (see `ClusterSessionSnapshot.id`).
    public var sessionKey: String { "\(profile)|\(loginHost)" }

    /// Same wording as the Rust ledger events (`alert_event_from_session_transition`).
    public var label: String {
        switch kind {
        case .signInRequired: return "sign-in needed"
        case .reconnected: return "signed in"
        }
    }

    public var title: String { "\(profile): \(label)" }

    /// Same text as the body of the Rust ledger event: `summary` without the
    /// leading clause that only repeats the title's label, then the login
    /// host (`2 jobs not updating · Slurm mail still active · <login host>`).
    public var body: String {
        alertBody(detail: withoutRepeatedLabel(summary, label: label), subject: loginHost)
    }

    /// The line under `title` in the popover: `summary` without the leading
    /// clause that only repeats the title's label
    /// (`2 jobs not updating · Slurm mail still active`, `updates resumed`).
    public var detail: String {
        let repeated = "\(label) · "
        return summary.hasPrefix(repeated) ? String(summary.dropFirst(repeated.count)) : summary
    }

    /// Whether the change gets a native banner when the snapshot does not
    /// list the alerts the ledger released (`BarSnapshot.bannerAlerts` is
    /// `nil`): a needed sign-in does; reconnecting only shows inside the
    /// popover. A snapshot that lists the released alerts gets its banners
    /// from those instead (see `BarSnapshot.bannersToPost`).
    public var wantsBanner: Bool { kind == .signInRequired }
}

/// One alert the Rust ledger released to the alert sinks (`BannerAlert` in
/// `snapshot.rs`), so one that passed quiet hours, the flap guard, the array
/// rate limit, and burst coalescing. The app posts its native banners from
/// these (see `BarSnapshot.bannersToPost`).
public struct BannerAlert: Codable, Sendable, Equatable, Identifiable {
    /// The ledger's dedup key of the alert; the banner is remembered under
    /// it once announced.
    public let id: String
    /// Ledger alert kind such as `job.failed` or `session.sign_in_required`.
    public let kind: String
    /// Title as the other sinks got it.
    public let title: String
    /// Body as the other sinks got it; a coalesced burst ends in `(+2 more)`.
    public let body: String
    /// Whether the alert is urgent (a failure, or a running job that needs
    /// action); only these play the notification sound.
    public let urgent: Bool
    /// `JobCardSnapshot.id` of the job a job alert is about.
    public let jobCardKey: String?
    /// `ClusterSessionSnapshot.id` of the session a sign-in alert is about.
    public let sessionKey: String?
    /// When the ledger released the alert to the sinks.
    public let releasedAtUnix: UInt64
    /// Configured sinks that failed to take the alert (`tmux`,
    /// `notify-send`, `ntfy`, `shell_hook`, `macos`).
    public let failedSinks: [String]

    enum CodingKeys: String, CodingKey {
        case id
        case kind
        case title
        case body
        case urgent
        case jobCardKey = "job_card_key"
        case sessionKey = "session_key"
        case releasedAtUnix = "released_at_unix"
        case failedSinks = "failed_sinks"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        kind = try c.decode(String.self, forKey: .kind)
        title = try c.decode(String.self, forKey: .title)
        body = try c.decode(String.self, forKey: .body)
        urgent = try c.decode(Bool.self, forKey: .urgent)
        jobCardKey = try c.decodeIfPresent(String.self, forKey: .jobCardKey)
        sessionKey = try c.decodeIfPresent(String.self, forKey: .sessionKey)
        releasedAtUnix = try c.decode(UInt64.self, forKey: .releasedAtUnix)
        failedSinks = c.lenient([String].self, forKey: .failedSinks) ?? []
    }

    /// Alert kinds that never get a native banner: a job's services becoming
    /// ready and a cluster signing back in only show inside the popover.
    /// The same two kinds are `CONFIRMING_ALERT_KINDS` in `notify.rs`, where
    /// a coalesced burst leads with one of them only when it holds nothing
    /// else, so skipping the banner never hides another alert (a Rust test
    /// pins that this line and that list agree).
    public static let kindsWithoutBanner: Set<String> = ["job.ready", "session.reconnected"]

    /// Whether the alert gets a native banner: every kind does (a recovery
    /// and a kind added by a newer `hpc-compose-bar` included) except
    /// `kindsWithoutBanner`.
    public var wantsBanner: Bool { !Self.kindsWithoutBanner.contains(kind) }
}

/// One native banner to post.
public struct BannerRequest: Sendable, Equatable, Identifiable {
    /// Key the banner is remembered under once announced: the `id` of a
    /// released alert, or of a transition for a snapshot without released
    /// alerts.
    public let id: String
    /// First line of the banner (`vllm-eval failed`, `haicore: sign-in needed`).
    public let title: String
    /// Second line of the banner: what happened, and the job or login host.
    public let body: String
    /// Notification Center groups banners of one thread: one thread per job
    /// card and one per cluster session.
    public let thread: String
    /// `JobCardSnapshot.id` of the card a click on the banner opens; empty
    /// when a click only opens the popover (banners about a cluster session).
    public let cardKey: String
    /// Whether the banner plays the notification sound: urgent alerts, or
    /// every alert when the user asks for it.
    public var sound: Bool
    /// What the banner's button does about the alert; `nil` for none.
    public let dismissal: AlertDismissal?
    /// Unix timestamp when the underlying alert was released or transitioned.
    public let atUnix: UInt64

    public init(
        id: String,
        title: String,
        body: String,
        thread: String,
        cardKey: String,
        sound: Bool,
        dismissal: AlertDismissal? = nil,
        atUnix: UInt64 = 0
    ) {
        self.id = id
        self.title = title
        self.body = body
        self.thread = thread
        self.cardKey = cardKey
        self.sound = sound
        self.dismissal = dismissal
        self.atUnix = atUnix
    }
}

public struct ClusterSessionSnapshot: Codable, Sendable, Identifiable, Equatable {
    /// One row per profile and login host, matching the Rust poller.
    public var id: String { "\(profile)|\(loginHost)" }
    public let profile: String
    /// Explicit `settings.toml` profile name when configured on the tracked
    /// project (`nil` for remote-only projects so hand-offs never pass a
    /// project alias or hostname as `--profile`).
    public let settingsProfile: String?
    public let loginHost: String
    public let freshness: Freshness
    public let deadlineUnix: UInt64?
    public let deadlineBasis: String?
    public let notifyEmailConfigured: Bool
    public let note: String?
    /// Root of the first tracked project polled through this session: the
    /// folder a sign-in runs in, so a settings profile defined by that
    /// project resolves (`project_root`); `nil` from an older poller.
    public let projectRoot: String?
    /// `deadlineUnix` is an estimate (the end of an assumed SSH
    /// `ControlPersist` window after the last poll), not a measured expiry
    /// (`deadline_is_estimate`). Absent or `false` when the deadline is the
    /// configured keepalive cap.
    public let deadlineIsEstimate: Bool?
    /// Rust-computed sign-in impact detail (`sign_in_detail` in `snapshot.rs`)
    /// for `auth_required` sessions; `nil` from older snapshots or live sessions.
    public let signInDetail: String?

    enum CodingKeys: String, CodingKey {
        case profile
        case settingsProfile = "settings_profile"
        case loginHost = "login_host"
        case freshness
        case deadlineUnix = "deadline_unix"
        case deadlineBasis = "deadline_basis"
        case notifyEmailConfigured = "notify_email_configured"
        case note
        case projectRoot = "project_root"
        case deadlineIsEstimate = "deadline_is_estimate"
        case signInDetail = "sign_in_detail"
    }

    /// `settings.toml` profile to pass as `--profile`, if any (mirrors
    /// `ClusterSessionSnapshot::effective_settings_profile` in `snapshot.rs`).
    public var effectiveSettingsProfile: String? {
        if let sp = settingsProfile, !sp.isEmpty { return sp }
        guard !profile.isEmpty, profile != loginHost else { return nil }
        return profile
    }
}

/// Resolved `--profile` and `--project-root` for signing into a cluster session.
public struct SignInTarget: Equatable, Sendable {
    public let profile: String?
    public let projectRoot: String?

    public init(profile: String?, projectRoot: String?) {
        self.profile = profile
        self.projectRoot = projectRoot
    }
}

public extension ClusterSessionSnapshot {
    /// `horeka · sign-in needed`: title of the cluster's sign-in banner.
    var signInTitle: String { "\(profile) · sign-in needed" }

    /// `2 jobs not updating · Slurm mail configured`: what the missing
    /// sign-in means for the cluster's `affectedJobs` running jobs. The mail
    /// clause appears only when Slurm mail is configured for a project on the
    /// cluster and a job could send any.
    func signInDetail(affectedJobs: Int) -> String {
        guard affectedJobs > 0 else { return "no running jobs affected" }
        let jobs = affectedJobs == 1 ? "1 job not updating" : "\(affectedJobs) jobs not updating"
        return notifyEmailConfigured ? "\(jobs) · Slurm mail configured" : jobs
    }

    /// Whether `deadlineUnix` is the poller's estimate of when the shared
    /// SSH connection closes rather than the configured keepalive cap: as
    /// `deadline_is_estimate` says, and always for a deadline of another
    /// basis (only a keepalive cap is ever exact).
    var isDeadlineEstimate: Bool { deadlineIsEstimate == true || deadlineBasis != "keepalive_cap" }

    /// `session may expire in ~9m` while `deadlineUnix` is the poller's
    /// estimate of when the shared SSH connection closes (about ten minutes
    /// after the last poll), `auto-refresh until 18:40` when it is the
    /// configured keepalive cap. Never a measured expiry.
    func connectionDeadline(nowUnix: UInt64, timeZone: TimeZone = .current) -> String? {
        guard let deadline = deadlineUnix, deadline > nowUnix else { return nil }
        if isDeadlineEstimate {
            return "session may expire in ~\(formatSessionCountdown(remainingSeconds: deadline - nowUnix))"
        }
        return "auto-refresh until \(formatObservedAtTime(deadline, timeZone: timeZone))"
    }

    /// Tooltip for `connectionDeadline`.
    var connectionDeadlineHelp: String {
        isDeadlineEstimate
            ? "Estimated: the shared SSH connection to \(loginHost) closes about 10 minutes after the last poll; not a measured ticket expiry"
            : "Automatic polling of \(loginHost) stops when the configured keepalive cap ends"
    }
}

public struct FleetCounts: Codable, Sendable, Equatable {
    public let actionRequired: Int
    public let degraded: Int
    public let progressing: Int
    public let healthy: Int
    public let completedUnseen: Int
    public let authRequiredClusters: Int

    enum CodingKeys: String, CodingKey {
        case actionRequired = "action_required"
        case degraded
        case progressing
        case healthy
        case completedUnseen = "completed_unseen"
        case authRequiredClusters = "auth_required_clusters"
    }
}

/// One tracked project of `projects.toml` as the last poll saw it
/// (`ProjectStatusSnapshot` in `snapshot.rs`).
public struct ProjectStatus: Codable, Sendable, Equatable {
    public let alias: String
    public let projectRoot: String
    public let composeFile: String?
    public let profile: String?
    public let remote: String?
    public let state: ProjectPollState
    /// When `jobs list` last succeeded for the project; `nil` if never.
    public let lastSuccessUnix: UInt64?
    /// Whether the next automatic poll queries the project; `false` while
    /// the keepalive policy pauses it (new jobs then need a refresh).
    public let automaticPolling: Bool
    /// Another entry of `projects.toml` has the same alias.
    public let duplicateAlias: Bool
    /// Why the project is not live (sanitized, at most 160 characters).
    public let note: String?
    /// Local directories to watch for state changes, resolved by Rust via
    /// `hpc-compose context --format json` (`watch_paths` in `snapshot.rs`);
    /// `nil` or empty from older snapshots or for remote projects.
    public let watchPaths: [String]?

    enum CodingKeys: String, CodingKey {
        case alias
        case projectRoot = "project_root"
        case composeFile = "compose_file"
        case profile
        case remote
        case state
        case lastSuccessUnix = "last_success_unix"
        case automaticPolling = "automatic_polling"
        case duplicateAlias = "duplicate_alias"
        case note
        case watchPaths = "watch_paths"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        alias = try c.decode(String.self, forKey: .alias)
        projectRoot = try c.decode(String.self, forKey: .projectRoot)
        composeFile = c.lenient(String.self, forKey: .composeFile)
        profile = c.lenient(String.self, forKey: .profile)
        remote = c.lenient(String.self, forKey: .remote)
        state = try c.decode(ProjectPollState.self, forKey: .state)
        lastSuccessUnix = c.lenient(UInt64.self, forKey: .lastSuccessUnix)
        automaticPolling = c.lenient(Bool.self, forKey: .automaticPolling) ?? true
        duplicateAlias = c.lenient(Bool.self, forKey: .duplicateAlias) ?? false
        note = c.lenient(String.self, forKey: .note)
        watchPaths = c.lenient([String].self, forKey: .watchPaths)
    }

    /// `ml-train`, or `ml-train (/work/ml)` when another project has the
    /// same alias (`ml-train (/work/ml, gpu.yaml)` with a Compose file of
    /// its own).
    public var label: String {
        guard duplicateAlias else { return alias }
        return "\(alias) (\(([projectRoot] + [composeFile].compactMap { $0 }).joined(separator: ", ")))"
    }

    /// Where the project's jobs run: the profile, the login host, or this
    /// machine.
    public var placement: String {
        if let profile, !profile.isEmpty { return profile }
        if let remote, !remote.isEmpty { return remote }
        return "this machine"
    }
}
