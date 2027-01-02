import Foundation
import HpcComposeBarCore

/// Regression checks for pure view-model logic extracted into
/// `HpcComposeBarCore`, local-project FSEvents path selection, and
/// `DesignPalette` token parity against `schema/design-tokens.json`.
@MainActor
func viewModelAndTokenChecks(designTokensPath: String?) throws {
    func jobJSON(
        id: String,
        name: String? = nil,
        state: String = "RUNNING",
        terminal: Bool = false,
        attention: String = "healthy",
        freshness: String = "live",
        profile: String? = "haicore",
        remote: String? = nil,
        root: String = "/work/proj",
        alias: String = "proj",
        extra: String = ""
    ) -> String {
        var fields = [
            "\"job_id\": \"\(id)\"",
            "\"display_name\": \"\(name ?? "job-\(id)")\"",
            "\"project_alias\": \"\(alias)\"",
            "\"project_root\": \"\(root)\"",
            "\"scheduler_state\": \"\(state)\"",
            "\"terminal\": \(terminal)",
            "\"attention\": \"\(attention)\"",
            "\"freshness\": \"\(freshness)\"",
            "\"headline\": \"ok\"",
            "\"observed_at_unix\": 1000",
            "\"observed_nodes\": 1",
            "\"expected_nodes\": 1",
            "\"supports_allocation_conclusions\": true",
        ]
        if let profile { fields.append("\"profile\": \"\(profile)\"") }
        if let remote { fields.append("\"remote\": \"\(remote)\"") }
        if !extra.isEmpty { fields.append(extra) }
        return "{" + fields.joined(separator: ", ") + "}"
    }

    func decodeSnap(
        generatedAt: UInt64 = 1000,
        pollInterval: UInt64 = 30,
        fleet: String = "live",
        jobs: [String] = [],
        sessions: [String] = [],
        transitions: [String] = [],
        sessionTransitions: [String] = [],
        projects: [String] = [],
        monitoringState: String? = nil,
        lastSuccess: UInt64? = nil,
        nextDeferred: UInt64? = nil,
        demo: Bool = false
    ) throws -> BarSnapshot {
        var extra: [String] = []
        if let monitoringState { extra.append("\"monitoring_state\": \"\(monitoringState)\"") }
        if let lastSuccess { extra.append("\"last_success_unix\": \(lastSuccess)") }
        if let nextDeferred { extra.append("\"next_deferred_release_unix\": \(nextDeferred)") }
        if demo { extra.append("\"demo\": true") }
        if !projects.isEmpty { extra.append("\"projects\": [\(projects.joined(separator: ","))]") }
        if !transitions.isEmpty { extra.append("\"transitions\": [\(transitions.joined(separator: ","))]") }
        if !sessionTransitions.isEmpty {
            extra.append("\"session_transitions\": [\(sessionTransitions.joined(separator: ","))]")
        }
        let tail = extra.isEmpty ? "" : ", " + extra.joined(separator: ", ")
        let json = """
        {"schema_version": 1, "generated_at_unix": \(generatedAt), "poll_interval_seconds": \(pollInterval),
         "worst_attention": "none", "fleet_freshness": "\(fleet)",
         "counts": {"action_required": 0, "degraded": 0, "progressing": 0, "healthy": 0,
                    "completed_unseen": 0, "auth_required_clusters": 0},
         "jobs": [\(jobs.joined(separator: ","))],
         "sessions": [\(sessions.joined(separator: ","))]\(tail)}
        """
        return try JSONDecoder().decode(BarSnapshot.self, from: Data(json.utf8))
    }

    // 1. Filtering, searching, and ranking (alerts -> degraded -> active -> terminal, stable within tier).
    let mixed = try decodeSnap(jobs: [
        jobJSON(id: "10", name: "done-run", state: "COMPLETED", terminal: true, attention: "completed", alias: "alpha"),
        jobJSON(id: "20", name: "train-llama", state: "RUNNING", terminal: false, attention: "healthy", profile: "gpu-a", remote: "u@node1.example"),
        jobJSON(id: "30", name: "eval-degraded", state: "RUNNING", terminal: false, attention: "degraded", alias: "beta"),
        jobJSON(id: "40", name: "oom-crash", state: "OUT_OF_MEMORY", terminal: true, attention: "action_required"),
        jobJSON(id: "50", name: "walltime-warn", state: "RUNNING", terminal: false, attention: "action_required"),
    ])
    let rankedAll = filteredAndRankedJobs(from: mixed.jobs, filter: .all)
    check(rankedAll.map(\.jobId) == ["40", "50", "30", "20", "10"],
          "ranking orders actionRequired (stable), degraded, active, terminal: \(rankedAll.map(\.jobId))")
    check(filteredAndRankedJobs(from: mixed.jobs, filter: .bucket(.needsYou)).map(\.jobId) == ["40", "50"],
          "the Need you count lists failures and running jobs that need action")
    check(JobFilter.all.toggled(.degraded) == .bucket(.degraded)
            && JobFilter.bucket(.degraded).toggled(.degraded) == .all
            && JobFilter.bucket(.degraded).toggled(.healthy) == .bucket(.healthy),
          "a second click on a count lists every job again")
    let filteredOut = resolveEmptyListState(
        snapshot: mixed, snapshotReadError: nil, filter: .bucket(.waiting), searchText: "",
        nowUnix: 1050, pollIntervalOverride: 30, willRetryAutomatically: false
    )
    check(filteredOut.title == "No waiting jobs" && filteredOut.actions == [.showAll],
          "a filter that hides every job offers the way back: \(filteredOut.title)")
    check(jobMatches(mixed.jobs[1], query: "  LLAMA ") && jobMatches(mixed.jobs[1], query: "20")
            && jobMatches(mixed.jobs[1], query: "gpu-a") && jobMatches(mixed.jobs[1], query: "node1.example")
            && !jobMatches(mixed.jobs[1], query: "nonexistent"),
          "jobMatches searches name, id, alias, profile, and remote case-insensitively")
    check(filteredAndRankedJobs(from: mixed.jobs, filter: .all, searchText: "beta").map(\.jobId) == ["30"],
          "search filters ranked results")

    // 2. Toasts: array coalescing, urgency ordering, sign-in suppression, demo suppression, key memory.
    let toastSnap = try decodeSnap(
        jobs: [
            jobJSON(id: "501_0", name: "sweep", state: "COMPLETED", terminal: true, attention: "completed"),
            jobJSON(id: "501_1", name: "sweep", state: "OUT_OF_MEMORY", terminal: true, attention: "action_required"),
            jobJSON(id: "600", name: "serve", state: "RUNNING", terminal: false, attention: "degraded"),
            jobJSON(id: "700", name: "urgent-live", state: "RUNNING", terminal: false, attention: "action_required"),
        ],
        sessions: [
            "{\"profile\": \"haicore\", \"login_host\": \"login1.example\", \"freshness\": \"auth_required\", \"notify_email_configured\": false}",
        ],
        transitions: [
            "{\"job_id\": \"501_0\", \"display_name\": \"sweep\", \"profile\": \"haicore\", \"kind\": \"completed\", \"summary\": \"done\", \"at_unix\": 995, \"urgent\": false}",
            "{\"job_id\": \"600\", \"display_name\": \"serve\", \"profile\": \"haicore\", \"kind\": \"degraded\", \"summary\": \"1/2 nodes\", \"at_unix\": 999, \"urgent\": false}",
            "{\"job_id\": \"700\", \"display_name\": \"urgent-live\", \"profile\": \"haicore\", \"kind\": \"degraded\", \"summary\": \"walltime low\", \"at_unix\": 990, \"urgent\": true}",
        ],
        sessionTransitions: [
            "{\"profile\": \"haicore\", \"login_host\": \"login1.example\", \"kind\": \"sign_in_required\", \"summary\": \"sign-in needed\", \"at_unix\": 998, \"affected_jobs\": 1}",
            "{\"profile\": \"horeka\", \"login_host\": \"login2.example\", \"kind\": \"reconnected\", \"summary\": \"signed in · updates resumed\", \"at_unix\": 997, \"affected_jobs\": 0}",
        ]
    )
    let pending = buildPendingToasts(snapshot: toastSnap, acknowledged: [])
    // 501_0 is folded into an array toast that inherits hasFailure from sibling 501_1 (urgent!).
    // haicore|login1 sign_in_required is suppressed because the accounts footer already shows Sign in.
    check(pending.count == 4, "expected 4 pending toasts (array failure, urgent live, degraded, reconnect): \(pending.map(\.id))")
    check(pending[0].urgent && pending[1].urgent && !pending[2].urgent && !pending[3].urgent,
          "urgent toasts always sort ahead of non-urgent ones")
    check(pending[0].tone == .failure && pending[1].tone == .needsAction && pending[2].tone == .degraded && pending[3].tone == .recovered,
          "toast tones distinguish failure, needsAction, degraded, and recovered: \(pending.map(\.tone))")
    let acked = buildPendingToasts(snapshot: toastSnap, acknowledged: pending[0].memberIds + pending[1].memberIds)
    check(acked.count == 2 && !acked.contains(where: \.urgent),
          "acknowledging memberIds suppresses dismissed job and array toasts")
    let demoSnap = try decodeSnap(
        jobs: [jobJSON(id: "700", state: "FAILED", terminal: true, attention: "action_required")],
        transitions: ["{\"job_id\": \"700\", \"display_name\": \"demo\", \"profile\": \"haicore\", \"kind\": \"failed\", \"summary\": \"failed\", \"at_unix\": 990, \"urgent\": true}"],
        demo: true
    )
    check(buildPendingToasts(snapshot: demoSnap, acknowledged: []).isEmpty,
          "demo snapshots never produce toasts")

    // Bounded FIFO transition/banner deduplication.
    var remembered: [String] = []
    check(rememberKey("k1", in: &remembered, maxCount: 3) == true && remembered == ["k1"], "first insert succeeds")
    check(rememberKey("k1", in: &remembered, maxCount: 3) == false && remembered == ["k1"], "duplicate insert is a no-op")
    rememberKey("k2", in: &remembered, maxCount: 3)
    rememberKey("k3", in: &remembered, maxCount: 3)
    rememberKey("k4", in: &remembered, maxCount: 3)
    check(remembered == ["k2", "k3", "k4"], "bounded memory evicts oldest keys: \(remembered)")

    // An empty list says one sentence and offers one step; the rest is in
    // the tooltip.
    func checkBrief(_ state: EmptyListState) {
        let sentences = state.detail.components(separatedBy: ". ").count
        check(sentences == 1 && state.detail.count <= 80 && state.actions.count <= 1,
              "\(state.title): one sentence and at most one button, not \(state.detail) \(state.actions)")
    }

    // 3. Empty states across first-launch, unreadable, search miss, monitoring states, and tabs.
    let firstLaunch = resolveEmptyListState(
        snapshot: nil, snapshotReadError: nil, filter: .all, searchText: "",
        nowUnix: 1000, pollIntervalOverride: 30, willRetryAutomatically: false
    )
    check(firstLaunch.title == "Waiting for the first poll" && firstLaunch.actions == [.refresh("Refresh now")],
          "nil snapshot shows first-poll state")
    let corrupt = resolveEmptyListState(
        snapshot: nil, snapshotReadError: "bad json", filter: .all, searchText: "",
        nowUnix: 1000, pollIntervalOverride: 30, willRetryAutomatically: false
    )
    check(corrupt.title == "Status file unreadable" && corrupt.note?.contains("bad json") == true,
          "readError shows unreadable state")
    let searchMiss = resolveEmptyListState(
        snapshot: mixed, snapshotReadError: nil, filter: .all, searchText: "no-such-job",
        nowUnix: 1050, pollIntervalOverride: 30, willRetryAutomatically: false
    )
    [firstLaunch, corrupt, searchMiss, filteredOut].forEach(checkBrief)
    check(searchMiss.title == "No matching jobs" && searchMiss.actions == [.clearSearch],
          "unmatched search offers clearSearch")

    for (state, expectedTitle) in [
        ("no_projects", "No projects tracked"),
        ("connected_idle", "Connected · no running or queued jobs"),
        ("paused", "Polling paused"),
        ("auth_required", "Sign in to see your jobs"),
        ("unreachable", "hpc-compose does not answer on this machine"),
        ("unreadable", "Job records unreadable"),
        ("misconfigured", "Invalid projects.toml entry"),
        ("partial", "No jobs in the projects that updated"),
    ] {
        let proj = "{\"alias\": \"ml\", \"project_root\": \"/work/ml\", \"state\": \"\(state == "connected_idle" ? "live" : (state == "no_projects" || state == "partial" ? "unreachable" : state))\", \"automatic_polling\": true, \"note\": \"detail\"}"
        let s = try decodeSnap(
            projects: state == "no_projects" ? [] : [proj],
            monitoringState: state,
            lastSuccess: 900
        )
        let empty = resolveEmptyListState(
            snapshot: s, snapshotReadError: nil, filter: .all, searchText: "",
            nowUnix: 1050, pollIntervalOverride: 30, willRetryAutomatically: true
        )
        check(empty.title == expectedTitle, "monitoringState \(state) -> \(empty.title) (expected \(expectedTitle))")
        checkBrief(empty)
    }

    // The title names a shared cause once; each row keeps only what sets its
    // project apart, and repeats neither the state nor the cause.
    func unreachable(_ alias: String, _ host: String, _ note: String) -> String {
        "{\"alias\": \"\(alias)\", \"project_root\": \"/work/\(alias)\", \"profile\": \"\(host)\", "
            + "\"remote\": \"u@\(host).example\", \"state\": \"unreachable\", \"automatic_polling\": true, \"note\": \"\(note)\"}"
    }
    func emptyState(_ projects: [String], _ state: String = "unreachable") throws -> EmptyListState {
        resolveEmptyListState(
            snapshot: try decodeSnap(projects: projects, monitoringState: state, lastSuccess: 900),
            snapshotReadError: nil, filter: .all, searchText: "",
            nowUnix: 1050, pollIntervalOverride: 30, willRetryAutomatically: true
        )
    }
    let timeout = "hpc-compose timed out after 20s"
    let sameCause = try emptyState([unreachable("a", "haicore", timeout), unreachable("b", "haicore", timeout)])
    check(sameCause.title.hasPrefix("Can't reach haicore") && sameCause.title.hasSuffix("connection timed out. Check VPN.")
            && sameCause.projects.allSatisfy { $0.status == nil && $0.note == nil },
          "one cause is said once, in the title: \(sameCause.title)")
    let twoCauses = try emptyState([unreachable("a", "haicore", timeout), unreachable("b", "horeka", timeout)])
    check(twoCauses.title == "Can't reach 2 projects" && twoCauses.projects.allSatisfy { $0.status == nil }
            && twoCauses.projects[1].facts.contains("horeka"),
          "different causes: the title blames no single cluster: \(twoCauses.title)")
    let signedOut = "Not signed in: no SSH session is open (nothing was sent)"
    let signIn = try emptyState(
        ["a", "b"].map { unreachable($0, "horeka", signedOut).replacingOccurrences(of: "\"unreachable\"", with: "\"auth_required\"") },
        "auth_required"
    )
    check(signIn.detail.hasPrefix(signedOut + ".") && signIn.projects.allSatisfy { $0.status == nil && $0.note == nil },
          "the sign-in state says once that nothing was sent: \(signIn.detail)")
    let misconfigured = try emptyState(
        ["{\"alias\": \"ml\", \"project_root\": \"/gone\", \"state\": \"misconfigured\", \"automatic_polling\": true, \"note\": \"project folder not found: /gone\"}"],
        "misconfigured"
    )
    check(misconfigured.title == "Project folder not found: /gone" && misconfigured.actions.first == .openConfig,
          "a missing folder is named, and the first action opens the config")

    // The tally counts every job exactly once, whatever its state.
    var everyState: [String] = []
    for (index, attention) in VisualAttention.allCases.enumerated() {
        for (offset, state) in ["RUNNING", "PENDING", "COMPLETED", "FAILED"].enumerated() {
            for seen in [false, true] {
                everyState.append(jobJSON(
                    id: "\(index)\(offset)\(seen ? 1 : 0)", state: state, terminal: offset > 1,
                    attention: attention.rawValue, extra: "\"seen\": \(seen)"
                ))
            }
        }
    }
    for jobs in [[], mixed.jobs, toastSnap.jobs, try decodeSnap(jobs: everyState).jobs] {
        let tally = JobTally(jobs)
        check(tally.total == jobs.count && JobTally.Bucket.allCases.map { tally[$0] }.reduce(0, +) == jobs.count,
              "the counts are exclusive and add up to \(jobs.count): \(tally.total)")
        check(tally.unseenCompletions <= tally[.finished], "an unseen completion is a finished job")
        // A number and the list it opens are the same jobs.
        for bucket in JobTally.Bucket.allCases {
            check(filteredAndRankedJobs(from: jobs, filter: .bucket(bucket)).count == tally[bucket],
                  "\(bucket) lists as many jobs as it counts")
        }
    }
    let tally = JobTally(mixed.jobs)
    check(tally[.needsYou] == 2 && tally[.degraded] == 1 && tally[.healthy] == 1 && tally[.waiting] == 0
            && tally[.finished] == 1 && tally.unseenCompletions == 1,
          "a job that needs you is neither degraded nor healthy: \(tally)")

    // The app and the text bars (tmux, SwiftBar, Waybar) count the same. The
    // poller calls a queued or starting job `progressing`.
    let live = try decodeSnap(jobs: [
        jobJSON(id: "1", state: "PENDING", attention: "progressing"),
        jobJSON(id: "2", attention: "progressing"),
        jobJSON(id: "3"), jobJSON(id: "4"),
        jobJSON(id: "5", attention: "degraded"),
        jobJSON(id: "6", state: "FAILED", terminal: true, attention: "action_required"),
        jobJSON(id: "7", state: "FAILED", terminal: true, attention: "action_required", extra: "\"seen\": true"),
    ]).jobs
    let ours = JobTally(live) { $0.jobId != "4" }
    let theirs = fleetCounts(of: live, authRequiredClusters: 0).1
    check(ours[.waiting] == theirs.progressing && ours[.healthy] == theirs.healthy && ours[.degraded] == theirs.degraded
            && ours[.needsYou] == theirs.actionRequired && ours[.waiting] == 2,
          "app and text counts agree: \(ours) \(theirs)")
    check(ours.lastKnown(.healthy) == 1 && ours.lastKnown(.waiting) == 0 && ours.detail(.healthy) == "2 jobs, 1 last known",
          "a count says how many of its jobs are only last known: \(ours.detail(.healthy))")

    // One line per job from the fourth job on.
    func entries(_ count: Int) throws -> [JobListEntry] {
        let jobs = try decodeSnap(jobs: (0..<count).map { jobJSON(id: "\($0)") }).jobs
        return groupedJobList(jobs, all: jobs)
    }
    check(try !usesCompactRows(entries(3)) && usesCompactRows(entries(4)), "four jobs are listed one line each, three as cards")

    // Near its time limit a job is running, not failed, and says what helps.
    let near = "\"wall_elapsed_seconds\": 3420, \"wall_limit_seconds\": 3600, \"reason_kinds\": [\"walltime_imminent\"], \"reasons\": [\"95% used\"]"
    let ending = try decodeSnap(jobs: [
        jobJSON(id: "1", attention: "action_required", extra: near),
        jobJSON(id: "2", state: "FAILED", terminal: true, attention: "action_required"),
        jobJSON(id: "3", state: "TIMEOUT", terminal: true, attention: "action_required"),
    ]).jobs
    check(ending[0].isNearWalltime && !ending[1].isNearWalltime && !ending[2].isNearWalltime,
          "only a running job is near its time limit")
    check(ending[0].compactStatus == "3m left" && ending[1].compactStatus == "failed" && ending[2].compactStatus == "time limit",
          "one-line status: \(ending.map(\.compactStatus))")
    check(ending[0].suggestedRemedy == "Raise slurm.time or enable checkpointing."
            && ending[2].suggestedRemedy == ending[0].suggestedRemedy && ending[1].suggestedRemedy == nil,
          "a time limit has a remedy; an unexplained failure has none")

    // What to try, and whether the records agree.
    func outOfMemory(_ postMortem: String) throws -> JobCardSnapshot {
        try decodeSnap(jobs: [jobJSON(
            id: "9", state: "OUT_OF_MEMORY", terminal: true, attention: "action_required",
            extra: "\"post_mortem\": {\"outcome\": \"OUT_OF_MEMORY · sacct\", \"timeline\": []\(postMortem)}"
        )]).jobs[0]
    }
    let measured = try outOfMemory(", \"likely_cause\": \"MaxRSS 498/500 GiB\", \"verify_verdict\": \"consistent · 0 errors · 1 warning\"")
    check(measured.suggestedRemedy == "Raise slurm.mem above 500 GiB or shrink the batch.",
          "the memory remedy names the limit that was hit: \(measured.suggestedRemedy ?? "nil")")
    check(measured.postMortem?.plainOutcome == "OUT_OF_MEMORY" && measured.postMortem?.recordsCheck == "OK (1 warning)",
          "the outcome drops its source and the records check reads as words: \(measured.postMortem?.recordsCheck ?? "nil")")
    let advised = try outOfMemory(", \"recommendation\": \"Use --mem=700G\", \"verify_verdict\": \"consistent · 0 errors · 1 warning · clock skew\"")
    check(advised.suggestedRemedy == "Use --mem=700G" && advised.postMortem?.recordsCheck == "OK (1 warning: clock skew)",
          "hpc-compose's own recommendation comes first, and a warning is summarized")
    let clean = try outOfMemory(", \"verify_verdict\": \"consistent · 0 errors · 0 warnings\"")
    let conflicting = try outOfMemory(", \"verify_verdict\": \"inconsistent · 2 errors\"")
    check(clean.postMortem?.recordsCheck == "OK" && conflicting.postMortem?.recordsCheck == "inconsistent · 2 errors",
          "clean records are OK; conflicting ones never are")

    // Sign-in and action colours are kept for sign-in and action.
    for attention in VisualAttention.allCases {
        for state in PetState.allCases {
            for freshness in Freshness.allCases {
                let role = PetTintRole(state: state, attention: attention, freshness: freshness)
                check((role == .signIn) == (freshness == .authRequired), "sign-in tint only for a sign-in: \(state) \(attention)")
                check(role != .action || attention == .actionRequired, "action tint only for a job that needs action: \(state) \(attention)")
            }
        }
    }
    check(PetTintRole(state: .loading, attention: .progressing, freshness: .live) == .neutral
            && PetTintRole(state: .alert, attention: .degraded, freshness: .live) == .degraded,
          "loading is calm and degraded is amber")
    check(PetState.celebrating.frames == [.celebrateHop] && PetState.celebrating.frames.count == 1
            && PetState.alert.frames == [.alertBounce] && PetState.alert.frames.count == 1,
          "celebrating and alert stay single-frame instead of looping forever")

    // The parts of a toast: a verb that is never cut, the name, the rest.
    let arrayToast = pending.first { if case .array = $0 { return true } else { return false } }
    check(arrayToast?.verb == "Array 501" && arrayToast?.subject == "sweep"
            && arrayToast?.detail(jobs: toastSnap.jobs).hasPrefix("1 failed, 1 done") == true,
          "an array toast: \(arrayToast?.verb ?? "") / \(arrayToast?.subject ?? "") / \(arrayToast?.detail(jobs: toastSnap.jobs) ?? "")")
    check(pending.allSatisfy { !$0.verb.isEmpty && !$0.verb.contains($0.subject) }, "every toast has a verb apart from its name")

    // The effective config decoded from `hpc-compose-bar config --json`.
    let config = try EffectiveConfig.decodeJSON("""
        {
          "schema_version": 1,
          "config_path": "/tmp/config.toml",
          "poll_interval_seconds": 60,
          "glance_mode": "counts",
          "pet_enabled": false,
          "keepalive_policy": {"mode": "cap_hours", "cap_hours": 8},
          "quiet_hours": {"enabled": true, "start": "22:00", "end": "07:00"},
          "hpc_compose_bin": "/opt/bin/hpc-compose",
          "ssh_bin": "ssh",
          "terminal": null
        }
        """)
    check(config.hpcComposeBin == "/opt/bin/hpc-compose" && config.pollingSummary.hasPrefix("Every 1m while a job runs")
            && config.pollingSummary.hasSuffix("for up to 8 h after a sign-in."),
          "polling cadence in words: \(config.pollingSummary)")
    let manualCfg = try EffectiveConfig.decodeJSON("""
        {"schema_version": 1, "keepalive_policy": {"mode": "manual"}, "quiet_hours": {"enabled": false, "start": "22:00", "end": "07:00"}}
        """)
    check(manualCfg.pollingSummary.contains("only when you refresh")
            && manualCfg.quietHoursSummary(minuteOfDay: 0) == "Off",
          "manual policy and disabled quiet hours decode via JSON")
    let emptyCfg = try EffectiveConfig.decodeJSON("{}")
    check(config.quietHoursSummary(minuteOfDay: 23 * 60) == "On, 22:00 to 07:00 (quiet now)"
            && config.quietHoursSummary(minuteOfDay: 7 * 60) == "On, 22:00 to 07:00"
            && emptyCfg.quietHoursSummary(minuteOfDay: 0) == "Off",
          "quiet hours span midnight")

    // Rust-computed presentation fields in snapshot.json are consumed directly by Swift.
    let precomputedJSON = """
    {"schema_version": 1, "generated_at_unix": 1000, "poll_interval_seconds": 30,
     "worst_attention": "action_required", "fleet_freshness": "auth_required",
     "pet_state": "sweating",
     "counts": {"action_required": 1, "degraded": 0, "progressing": 0, "healthy": 0,
                "completed_unseen": 0, "auth_required_clusters": 1},
     "jobs": [{
       "job_id": "88", "display_name": "pre", "project_alias": "p", "project_root": "/work/p",
       "profile": "gpu", "remote": "u@host.example",
       "cluster_label": "custom-cluster-label",
       "failure_headline": "Rust failure headline",
       "scheduler_state": "FAILED", "terminal": true, "attention": "action_required",
       "freshness": "live", "headline": "raw", "observed_nodes": 1, "expected_nodes": 1,
       "supports_allocation_conclusions": true,
       "post_mortem": {
         "outcome": "FAILED",
         "fix": "hpc-compose debug --job-id 88",
         "next_command": "cd /work/p && hpc-compose debug --job-id 88 --profile gpu --remote=u@host.example",
         "timeline": []
       }
     }],
     "sessions": [{
       "profile": "gpu", "login_host": "u@host.example", "freshness": "auth_required",
       "notify_email_configured": false, "sign_in_detail": "3 jobs not updating · Slurm mail configured"
     }]}
    """
    let precomputed = try JSONDecoder().decode(BarSnapshot.self, from: Data(precomputedJSON.utf8))
    check(derivePetState(snapshot: precomputed, nowUnix: 1000) == .sweating,
          "Swift consumes Rust-computed pet_state directly")
    check(precomputed.jobs[0].clusterLabel == "custom-cluster-label",
          "Swift consumes Rust-computed cluster_label directly")
    check(precomputed.jobs[0].failureHeadline == "Rust failure headline",
          "Swift consumes Rust-computed failure_headline directly")
    check(precomputed.jobs[0].postMortem?.resolvedNextCommand(for: precomputed.jobs[0])
            == "cd /work/p && hpc-compose debug --job-id 88 --profile gpu --remote=u@host.example",
          "Swift consumes Rust-computed post_mortem.next_command directly")
    check(precomputed.signInDetail(on: precomputed.sessions[0])
            == "3 jobs not updating · Slurm mail configured",
          "Swift consumes Rust-computed session.sign_in_detail directly")

    // 4. Poll-interval and background wakeup scheduling.
    check(effectivePollIntervalSeconds(configured: 10, lowPowerMode: false) == 30, "normal floor is 30s")
    check(effectivePollIntervalSeconds(configured: 60, lowPowerMode: false) == 60, "custom >30s respected")
    check(effectivePollIntervalSeconds(configured: 30, lowPowerMode: true) == 120, "LPM floor is 120s")
    check(effectivePollIntervalSeconds(configured: 300, lowPowerMode: true) == 300, "custom >120s respected under LPM")

    let idleSnap = try decodeSnap(generatedAt: 1000, pollInterval: 30, jobs: [
        jobJSON(id: "1", state: "COMPLETED", terminal: true, attention: "completed"),
    ])
    check(secondsUntilNextBackgroundPoll(snapshot: idleSnap, nowSeconds: 1010, lastPollAttemptSeconds: nil, lowPowerMode: false) == nil,
          "idle fleet schedules zero background timers")
    let deferredIdle = try decodeSnap(generatedAt: 1000, pollInterval: 30, jobs: [
        jobJSON(id: "1", state: "COMPLETED", terminal: true, attention: "completed"),
    ], nextDeferred: 1050)
    check(secondsUntilNextBackgroundPoll(snapshot: deferredIdle, nowSeconds: 1010, lastPollAttemptSeconds: nil, lowPowerMode: false) == 41,
          "idle fleet with deferred quiet-hours alert wakes at release+1")
    let activeSnap = try decodeSnap(generatedAt: 1000, pollInterval: 30, jobs: [jobJSON(id: "2")])
    check(secondsUntilNextBackgroundPoll(snapshot: activeSnap, nowSeconds: 1010, lastPollAttemptSeconds: nil, lowPowerMode: false) == 20,
          "active fleet wakes at generatedAt + interval")
    check(secondsUntilNextBackgroundPoll(snapshot: activeSnap, nowSeconds: 1010, lastPollAttemptSeconds: nil, lowPowerMode: true) == 110,
          "LPM stretches active poll interval to 120s")

    // 5. Local project FSEvents watch paths: consume Rust-resolved `watch_paths`
    // (with legacy fallback for older snapshots), strictly excluding remote, demo, and misconfigured.
    let watchSnap = try decodeSnap(
        projects: [
            "{\"alias\": \"local-explicit\", \"project_root\": \"/work/repo\", \"compose_file\": \"sub/train.yaml\", \"state\": \"live\", \"automatic_polling\": true, \"watch_paths\": [\"/work/repo/sub/.hpc-compose\", \"/work/repo/sub/.hpc-compose/jobs\"]}",
            "{\"alias\": \"local-explicit-fresh\", \"project_root\": \"/work/repo-fresh\", \"compose_file\": \"sub/train.yaml\", \"state\": \"live\", \"automatic_polling\": true, \"watch_paths\": [\"/work/repo-fresh/sub/.hpc-compose\", \"/work/repo-fresh/sub/.hpc-compose/jobs\"]}",
            "{\"alias\": \"local-legacy-existing\", \"project_root\": \"/work/local-a\", \"state\": \"live\", \"automatic_polling\": true}",
            "{\"alias\": \"local-legacy-fresh\", \"project_root\": \"/work/local-b\", \"state\": \"live\", \"automatic_polling\": true}",
            "{\"alias\": \"remote-cluster\", \"project_root\": \"/work/remote-c\", \"remote\": \"u@haicore.example\", \"state\": \"auth_required\", \"automatic_polling\": false, \"watch_paths\": [\"/work/remote-c/.hpc-compose\"]}",
            "{\"alias\": \"broken-local\", \"project_root\": \"/work/missing\", \"state\": \"misconfigured\", \"automatic_polling\": false, \"watch_paths\": [\"/work/missing/.hpc-compose\"]}",
        ],
        monitoringState: "partial"
    )
    let fakeDirs: Set<String> = [
        "/work/repo",
        "/work/repo/sub",
        "/work/repo/sub/.hpc-compose",
        "/work/repo/sub/.hpc-compose/jobs",
        "/work/repo-fresh",
        "/work/repo-fresh/sub",
        "/work/local-a",
        "/work/local-a/.hpc-compose",
        "/work/local-a/.hpc-compose/jobs",
        "/work/local-b",
        "/work/remote-c",
        "/work/remote-c/.hpc-compose",
        "/work/missing/.hpc-compose",
    ]
    let watched = localProjectWatchPaths(from: watchSnap) { fakeDirs.contains($0) }
    check(watched == [
        "/work/local-a/.hpc-compose",
        "/work/local-a/.hpc-compose/jobs",
        "/work/local-b",
        "/work/repo-fresh/sub",
        "/work/repo/sub/.hpc-compose",
        "/work/repo/sub/.hpc-compose/jobs",
    ],
          "local watcher consumes explicit watch_paths with legacy fallback, excluding remote and misconfigured: \(watched)")
    let demoWatchSnap = try decodeSnap(
        projects: ["{\"alias\": \"local-existing\", \"project_root\": \"/work/local-a\", \"state\": \"live\", \"automatic_polling\": true, \"watch_paths\": [\"/work/local-a/.hpc-compose\"]}"],
        demo: true
    )
    check(localProjectWatchPaths(from: demoWatchSnap) { fakeDirs.contains($0) }.isEmpty,
          "demo snapshots never arm directory watchers")

    // 5b. Concurrent poll trigger coalescing (manual refresh & FSEvents never silently dropped).
    var coalescer = PollCoalescer()
    check(!coalescer.isPolling && !coalescer.pendingPollRequested && !coalescer.pendingPollManual,
          "coalescer starts idle")
    check(coalescer.request(manual: false) == true && coalescer.isPolling,
          "first poll trigger starts immediately")
    // Concurrent automatic trigger queues a non-manual follow-up.
    check(coalescer.request(manual: false) == false && coalescer.pendingPollRequested && !coalescer.pendingPollManual,
          "concurrent automatic trigger queues automatic follow-up")
    // Subsequent manual trigger upgrades pendingPollManual to true.
    check(coalescer.request(manual: true) == false && coalescer.pendingPollRequested && coalescer.pendingPollManual,
          "concurrent manual trigger upgrades queued follow-up to manual")
    // Another automatic trigger must NOT downgrade pendingPollManual.
    check(coalescer.request(manual: false) == false && coalescer.pendingPollRequested && coalescer.pendingPollManual,
          "subsequent automatic trigger preserves manual upgrade")
    // Consuming follow-up returns manual == true and clears pending flags while staying in flight.
    check(coalescer.consumeNextOrFinish() == true && coalescer.isPolling && !coalescer.pendingPollRequested && !coalescer.pendingPollManual,
          "first completion runs one coalesced manual follow-up")
    // A local FSEvents trigger during the manual follow-up queues one automatic follow-up.
    check(coalescer.request(manual: false) == false && coalescer.pendingPollRequested && !coalescer.pendingPollManual,
          "FSEvents during manual poll queues automatic follow-up")
    check(coalescer.consumeNextOrFinish() == false && coalescer.isPolling,
          "second completion runs automatic follow-up")
    check(coalescer.consumeNextOrFinish() == nil && !coalescer.isPolling,
          "idle after coalesced follow-ups finish")
    // Cancellation resets all flags cleanly.
    check(coalescer.request(manual: true) == true, "restarts after returning to idle")
    check(coalescer.request(manual: true) == false, "queues while in flight before cancellation")
    coalescer.cancelAll()
    check(!coalescer.isPolling && !coalescer.pendingPollRequested && !coalescer.pendingPollManual,
          "cancelAll clears in-flight and queued state")

    // 6. DesignPalette token parity against schema/design-tokens.json.
    let resolvedTokensURL: URL? = {
        if let explicit = designTokensPath { return URL(fileURLWithPath: explicit) }
        let candidates = [
            URL(fileURLWithPath: "../../../schema/design-tokens.json"),
            URL(fileURLWithPath: "schema/design-tokens.json"),
        ]
        return candidates.first { FileManager.default.fileExists(atPath: $0.path) }
    }()
    if let url = resolvedTokensURL {
        let data = try Data(contentsOf: url)
        let root = try JSONSerialization.jsonObject(with: data) as? [String: Any]
        guard let palettes = root?["palettes"] as? [String: Any] else {
            check(false, "schema/design-tokens.json missing palettes object")
            return
        }
        func lookup(_ dict: [String: Any], dotPath: String) -> Any? {
            var cursor: Any = dict
            for part in dotPath.split(separator: ".") {
                guard let map = cursor as? [String: Any], let next = map[String(part)] else { return nil }
                cursor = next
            }
            return cursor
        }
        for (schemeName, paletteHex) in [("light", DesignPaletteHex.light), ("dark", DesignPaletteHex.dark)] {
            guard let schemeDict = palettes[schemeName] as? [String: Any] else {
                check(false, "design-tokens.json missing palettes.\(schemeName)")
                continue
            }
            for (dotPath, swiftHex) in paletteHex.tokenMap.sorted(by: { $0.key < $1.key }) {
                let raw = lookup(schemeDict, dotPath: dotPath)
                let expected: String? = (raw is NSNull) ? nil : (raw as? String)?.uppercased()
                check(
                    swiftHex == expected,
                    "DesignPalette.\(schemeName) \(dotPath) mismatch: Swift=\(swiftHex ?? "nil") vs design-tokens.json=\(expected ?? "nil")"
                )
            }
        }
    } else if designTokensPath != nil {
        check(false, "specified --design-tokens file not found")
    }
}
