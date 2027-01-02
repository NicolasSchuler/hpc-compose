import Foundation
import HpcComposeBarCore

/// Regression checks for how the popover presents jobs: one card per job,
/// failures that stay visible once acknowledged, the age of each collector's
/// readings, life cycle and the actions it allows, queued jobs, arrays,
/// commands that reach the same job as the card, and the menu bar's age text.
@MainActor
func presentationChecks(
    minimal: String,
    failed: JobCardSnapshot,
    running: JobCardSnapshot,
    sessions: [ClusterSessionSnapshot]
) throws {
    func jobJSON(
        id: String,
        state: String = "RUNNING",
        terminal: Bool = false,
        attention: String = "healthy",
        freshness: String = "live",
        headline: String = "ok",
        profile: String? = "haicore",
        remote: String? = nil,
        root: String = "/tmp/p",
        alias: String = "p",
        observed: Int = 990,
        seen: Bool? = nil,
        extra: String = ""
    ) -> String {
        var fields = [
            "\"job_id\": \"\(id)\"", "\"display_name\": \"job-\(id)\"", "\"project_alias\": \"\(alias)\"",
            "\"project_root\": \"\(root)\"", "\"scheduler_state\": \"\(state)\"", "\"terminal\": \(terminal)",
            "\"attention\": \"\(attention)\"", "\"freshness\": \"\(freshness)\"", "\"headline\": \"\(headline)\"",
            "\"observed_at_unix\": \(observed)", "\"observed_nodes\": 1", "\"expected_nodes\": 1",
            "\"supports_allocation_conclusions\": true",
        ]
        if let profile { fields.append("\"profile\": \"\(profile)\"") }
        if let remote { fields.append("\"remote\": \"\(remote)\"") }
        if let seen { fields.append("\"seen\": \(seen)") }
        if !extra.isEmpty { fields.append(extra) }
        return "{" + fields.joined(separator: ", ") + "}"
    }
    func snapshotWith(_ jobs: [String]) throws -> BarSnapshot {
        let json = minimal.replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(jobs.joined(separator: ","))]")
        check(json != minimal, "the minimal snapshot gained jobs")
        return try JSONDecoder().decode(BarSnapshot.self, from: Data(json.utf8))
    }
    func card(_ json: String) throws -> JobCardSnapshot {
        try JSONDecoder().decode(JobCardSnapshot.self, from: Data(json.utf8))
    }

    // The card's alert is short: the exit code is in the drawer.
    check(failed.cardAlertLine == "Out of memory: vllm-server was killed on node-01",
          "the card's alert line: \(failed.cardAlertLine ?? "nil")")
    check(running.cardAlertLine == nil, "a healthy job has no alert line")

    // Keys of the popover: only plain keys and ⌘ mean something.
    func key(_ code: UInt16, _ characters: String = "", command: Bool = false, other: Bool = false) -> PopoverKey? {
        PopoverKey(keyCode: code, characters: characters, command: command, otherModifiers: other)
    }
    check(key(125) == .move(1) && key(126) == .move(-1) && key(49) == .toggleDetails && key(36) == .primaryAction
            && key(53) == .leave && key(37, "l", command: true) == .logs && key(8, "c", command: true) == .copyJobId
            && key(18, "1", command: true) == .jump(1) && key(25, "9", command: true) == .jump(9),
          "every documented key is recognized")
    check(key(29, "0", command: true) == nil && key(0, "a") == nil && key(125, other: true) == nil
            && key(12, "q", command: true) == nil && key(15, "r", command: true) == nil,
          "other keys keep their ordinary meaning")
    // Non-US layouts (e.g. AZERTY) produce punctuation instead of ASCII digits
    // on the top number row without Shift; physical ANSI keyCodes still jump.
    let azertyDigits: [(UInt16, String, Int)] = [
        (18, "&", 1), (19, "é", 2), (20, "\"", 3), (21, "'", 4), (23, "(", 5),
        (22, "§", 6), (26, "è", 7), (28, "!", 8), (25, "ç", 9),
    ]
    for (code, ch, expected) in azertyDigits {
        check(key(code, ch, command: true) == .jump(expected),
              "physical keyCode \(code) ('\(ch)') with Command maps to .jump(\(expected))")
    }
    check(key(29, "à", command: true) == nil, "physical keyCode 29 (0/à) does not jump")
    // Reconciling stale selection on Esc (`.leave`): an invisible selection
    // must be cleared cleanly before falling through to filter clear or close.
    var sel: String? = "visible"
    check(resolvePopoverLeave(searchText: "q", selectedJobId: &sel, visibleJobIds: ["visible"], filter: .bucket(.degraded)) == .clearSearch
            && sel == "visible",
          "non-empty search clears first")
    check(resolvePopoverLeave(searchText: "", selectedJobId: &sel, visibleJobIds: ["visible"], filter: .bucket(.degraded)) == .clearSelection
            && sel == nil,
          "visible selection clears before filter")
    sel = "stale-hidden"
    check(resolvePopoverLeave(searchText: "", selectedJobId: &sel, visibleJobIds: ["visible"], filter: .bucket(.degraded)) == .clearFilter
            && sel == nil,
          "stale invisible selection clears and falls through to filter clear")
    sel = "stale-hidden"
    check(resolvePopoverLeave(searchText: "", selectedJobId: &sel, visibleJobIds: ["visible"], filter: .all) == .closePopover
            && sel == nil,
          "stale invisible selection with no filter clears and falls through to close")
    check(movedSelection(in: ["a", "b", "c"], from: nil, by: 1) == "a"
            && movedSelection(in: ["a", "b", "c"], from: nil, by: -1) == "c"
            && movedSelection(in: ["a", "b", "c"], from: "c", by: 1) == "c"
            && movedSelection(in: ["a", "b", "c"], from: "gone", by: 1) == "a"
            && movedSelection(in: [], from: "a", by: 1) == nil,
          "the selection stops at both ends and starts over when its job is gone")
    let tasks = try snapshotWith([
        jobJSON(id: "9_0", state: "COMPLETED", terminal: true, attention: "completed"),
        jobJSON(id: "9_1", state: "FAILED", terminal: true, attention: "action_required"),
        jobJSON(id: "8"),
    ]).jobs
    let taskEntries = groupedJobList(filteredAndRankedJobs(from: tasks, filter: .all), all: tasks)
    let arrayIds = Set(tasks.compactMap(arrayGroupId))
    check(navigableJobs(taskEntries, expandedArrayIds: []).map(\.jobId) == ["9_1", "8"]
            && navigableJobs(taskEntries, expandedArrayIds: arrayIds).map(\.jobId) == ["9_1", "9_0", "8"],
          "the arrow keys skip tasks that are folded away: \(navigableJobs(taskEntries, expandedArrayIds: arrayIds).map(\.jobId))")

    // Alerts the user can put aside: a finished job is marked as seen, a live
    // one snoozed. No snooze mutes a job that needs action, so none is offered.
    let crashed = try card(jobJSON(id: "71", state: "FAILED", terminal: true, attention: "action_required", remote: "u@login"))
    let ailing = try card(jobJSON(id: "72", attention: "degraded", profile: nil))
    check(crashed.dismissal(nowUnix: 1000) == .markSeen
            && AlertDismissal.markSeen.arguments(for: crashed)
                == ["ack", "--job", "71", "--profile", "haicore", "--remote", "u@login"],
          "a failure is marked as seen on its own cluster")
    check(ailing.dismissal(nowUnix: 1000) == .snooze
            && AlertDismissal.snooze.arguments(for: ailing) == ["snooze", "--minutes", "60", "--job", "72"],
          "a degraded job is snoozed")
    let muted = try card(jobJSON(id: "72", attention: "degraded", extra: "\"snoozed_until_unix\": 2000"))
    check(muted.isSnoozed(nowUnix: 1999) && muted.dismissal(nowUnix: 1999) == nil
            && !muted.isSnoozed(nowUnix: 2000) && muted.dismissal(nowUnix: 2000) == .snooze,
          "a snooze is offered again only once it ran out")
    let terminalWithSnooze = try card(jobJSON(
        id: "72b", state: "FAILED", terminal: true, attention: "action_required",
        extra: "\"snoozed_until_unix\": 9999"
    ))
    check(!terminalWithSnooze.isSnoozed(nowUnix: 1000) && terminalWithSnooze.dismissal(nowUnix: 1000) == .markSeen,
          "a terminal job is never treated as snoozed even if an old snapshot carried snoozed_until_unix")
    check(try card(jobJSON(id: "73", attention: "action_required")).dismissal(nowUnix: 1000) == nil
            && card(jobJSON(id: "74", state: "FAILED", terminal: true, attention: "none", seen: true)).dismissal(nowUnix: 1000) == nil,
          "nothing to put aside: a running job needs action, or the failure was seen")
    check(AlertDismissal(alertKind: "job.failed") == .markSeen && AlertDismissal(alertKind: "job.degraded") == .snooze
            && AlertDismissal(alertKind: "job.needs_action") == nil && AlertDismissal(alertKind: "session.sign_in_required") == nil,
          "a banner's button fits its alert")

    // Snoozing a job never acknowledges urgent transitions; marking as seen acknowledges all for that card.
    let urgentTransition = try JSONDecoder().decode(
        AlertTransition.self,
        from: Data("{\"job_id\":\"72\",\"display_name\":\"j\",\"profile\":\"haicore\",\"kind\":\"degraded\",\"summary\":\"walltime\",\"at_unix\":1000,\"urgent\":true}".utf8)
    )
    let nonUrgentTransition = try JSONDecoder().decode(
        AlertTransition.self,
        from: Data("{\"job_id\":\"72\",\"display_name\":\"j\",\"profile\":\"haicore\",\"kind\":\"degraded\",\"summary\":\"node\",\"at_unix\":1000,\"urgent\":false}".utf8)
    )
    let otherJobTransition = try JSONDecoder().decode(
        AlertTransition.self,
        from: Data("{\"job_id\":\"99\",\"display_name\":\"o\",\"profile\":\"haicore\",\"kind\":\"degraded\",\"summary\":\"node\",\"at_unix\":1000,\"urgent\":false}".utf8)
    )
    check(!shouldAcknowledgeTransition(urgentTransition, forCardKey: "haicore|/72", dismissal: .snooze)
            && shouldAcknowledgeTransition(nonUrgentTransition, forCardKey: "haicore|/72", dismissal: .snooze)
            && !shouldAcknowledgeTransition(otherJobTransition, forCardKey: "haicore|/72", dismissal: .snooze)
            && shouldAcknowledgeTransition(urgentTransition, forCardKey: "haicore|/72", dismissal: .markSeen),
          "snooze acknowledges only non-urgent transitions of that card; markSeen acknowledges all of that card")

    // Banner dismissal gating: missing job_card_key, coalesced bursts, and urgent snoozeable alerts get no button.
    let gatedAlertsJSON = minimal.replacingOccurrences(
        of: "\"sessions\": []",
        with: """
        "sessions": [],
        "banner_alerts": [
          {"id": "b1", "kind": "job.failed", "title": "no key", "body": "oom", "urgent": true, "released_at_unix": 999},
          {"id": "b2", "kind": "job.failed", "title": "empty key", "body": "oom", "urgent": true, "job_card_key": "", "released_at_unix": 998},
          {"id": "b3", "kind": "job.failed", "title": "burst", "body": "oom (+2 more)", "urgent": true, "job_card_key": "haicore|/71", "released_at_unix": 997},
          {"id": "b4", "kind": "job.degraded", "title": "urgent deg", "body": "walltime", "urgent": true, "job_card_key": "haicore|/72", "released_at_unix": 996},
          {"id": "b5", "kind": "job.degraded", "title": "deg", "body": "node", "urgent": false, "job_card_key": "haicore|/72", "released_at_unix": 995},
          {"id": "b6", "kind": "job.failed", "title": "fail", "body": "oom", "urgent": true, "job_card_key": "haicore|/71", "released_at_unix": 994}
        ]
        """
    )
    let gatedBanners = try JSONDecoder().decode(BarSnapshot.self, from: Data(gatedAlertsJSON.utf8))
        .bannersToPost(announced: [], acknowledged: [])
    let dismissalById = Dictionary(uniqueKeysWithValues: gatedBanners.map { ($0.id, $0.dismissal) })
    check(dismissalById["b1"] == .some(nil) && dismissalById["b2"] == .some(nil)
            && dismissalById["b3"] == .some(nil) && dismissalById["b4"] == .some(nil)
            && dismissalById["b5"] == .some(.snooze) && dismissalById["b6"] == .some(.markSeen),
          "bannersToPost gates dismissal on non-empty jobCardKey, non-burst body, and non-urgent snooze: \(dismissalById)")

    // The CLI asks again only for a remote job, so only that dialog may
    // promise it; for a local one the dialog is the last confirmation.
    for withdraw in [false, true] {
        let local = StopPrompt(job: try card(jobJSON(id: "70")), withdraw: withdraw)
        let emptyRemote = StopPrompt(job: try card(jobJSON(id: "70", remote: "")), withdraw: withdraw)
        let remote = StopPrompt(job: try card(jobJSON(id: "70", remote: "u@login")), withdraw: withdraw)
        check(local.detail.hasSuffix("Sent as soon as Terminal opens.") && emptyRemote == local,
              "a local stop says it is sent at once: \(local.detail)")
        check(remote.detail.hasSuffix("Terminal asks once more first."),
              "a remote stop says Terminal asks again: \(remote.detail)")
        check(local.title.contains("70") && local.title == remote.title, "the dialog names the job")
    }

    // One card per job: a job the poller lists several times (its earlier
    // cards carried forward) shows once, as its strongest evidence.
    let running77 = jobJSON(id: "77", observed: 990)
    let finished77 = jobJSON(id: "77", state: "COMPLETED", terminal: true, attention: "completed", observed: 980)
    let deduped = try snapshotWith([jobJSON(id: "76"), running77, finished77, running77])
    check(
        deduped.jobs.map(\.jobId) == ["76", "77"] && deduped.jobs[1].terminal && deduped.droppedDuplicateJobs == 2,
        "a job listed several times shows once, as its finished card, in first-seen order: \(deduped.jobs.map(\.jobId))"
    )
    check(
        Set(deduped.jobs.map(\.id)).count == deduped.jobs.count,
        "every card of a reconciled snapshot has its own identity, so expanding one never expands another"
    )
    check(
        deduped.counts.healthy == 1 && deduped.counts.completedUnseen == 1 && deduped.counts.degraded == 0
            && deduped.worstAttention == .healthy,
        "counts and worst attention are recomputed over one card per job"
    )
    let fresher = try snapshotWith([
        jobJSON(id: "78", freshness: "stale", observed: 995),
        jobJSON(id: "78", attention: "degraded", observed: 990),
    ])
    check(fresher.jobs.count == 1 && fresher.jobs[0].freshness == .live && fresher.jobs[0].attention == .degraded,
          "of two running copies, the live observation wins over a later last-known one")
    let distinct = try snapshotWith([jobJSON(id: "1"), jobJSON(id: "2")])
    check(distinct.droppedDuplicateJobs == 0 && distinct.counts.degraded == 1
            && !distinct.jobs.contains(where: \.isTargetAmbiguous),
          "a snapshot without duplicates keeps the poller's counts and every job's target")
    let contested = try snapshotWith([
        jobJSON(id: "4242", root: "/tmp/bench/a", alias: "benchmark-A"),
        jobJSON(id: "4242", root: "/tmp/bench/b", alias: "benchmark-B"),
    ])
    let contestedJob = contested.jobs[0]
    check(contested.jobs.count == 1 && contestedJob.isTargetAmbiguous,
          "a job two projects list shows once, marked as of unknown project")
    let contestedActions = jobActions(for: contestedJob)
    check(contestedActions.changeUnavailable != nil && !contestedActions.shellAllowed && contestedActions.handoffsAllowed,
          "a job two projects list offers no Stop, Rerun, or Shell, but keeps its read-only hand-offs")
    let otherProfile = try snapshotWith([jobJSON(id: "4243"), jobJSON(id: "4243", profile: "horeka")])
    check(otherProfile.jobs.count == 2 && otherProfile.droppedDuplicateJobs == 0,
          "one job id on two settings profiles is two jobs, keyed like the poller (profile, host, job id)")

    // A failure stays a failure once acknowledged.
    let ackedOOM = try card(jobJSON(id: "90", state: "OUT_OF_MEMORY", terminal: true, attention: "none", seen: true))
    check(ackedOOM.hasFailedOutcome && ackedOOM.isAcknowledgedFailure && jobActions(for: ackedOOM).primary == "debug",
          "an acknowledged failure is still drawn, explained, and opened as a failure")
    let seenDone = try card(jobJSON(id: "91", state: "COMPLETED", terminal: true, attention: "none", seen: true))
    check(!seenDone.hasFailedOutcome && jobActions(for: seenDone).primary == "status",
          "a seen completion is no failure")
    check(failed.hasFailedOutcome && !failed.isAcknowledgedFailure, "an open failure is not marked acknowledged")

    // The age of each collector's readings at poll time.
    func list(_ values: [Int?]) -> String { "[" + values.map { $0.map(String.init) ?? "null" }.joined(separator: ",") + "]" }
    func telemetryJob(_ id: String, gpu: [Int?], cpu: [Int?], end: Int) -> String {
        jobJSON(id: id, extra: """
            "telemetry": {"gpu_util_pct": 80, "power_w": 300, "cpu_util_pct": 40, "history_interval_seconds": 5,
             "history_end_unix": \(end), "gpu_util_history": \(list(gpu)), "cpu_util_history": \(list(cpu))}
            """)
    }
    let slots = 180
    let oldGpuJSON = telemetryJob("g1", gpu: [70] + Array(repeating: nil, count: slots - 1),
                                  cpu: Array(repeating: 40, count: slots), end: 1000)
    let oldGpu = try card(oldGpuJSON).readingsAge(nowUnix: 1000)
    check(oldGpu.gpu == .at(105) && oldGpu.gpuExpired && !oldGpu.cpuExpired && !oldGpu.allExpired,
          "a fresh CPU reading never makes a 15-minute-old GPU reading current: \(oldGpu)")
    check(readingAgeLine("GPU", .at(105), nowUnix: 1000) == "GPU last seen 14m ago",
          "an old GPU reading says when it was taken")
    let noGpu = try card(telemetryJob("g2", gpu: [], cpu: Array(repeating: 40, count: slots), end: 1000))
        .readingsAge(nowUnix: 1000)
    check(noGpu.gpu == .before(850) && !noGpu.gpuExpired
            && readingAgeLine("GPU", .before(850), nowUnix: 1000) == "no GPU reading in the last 2m",
          "a GPU history left out beside a CPU history means no GPU sample in the window, which is shorter than the threshold here: \(noGpu)")
    // As `hpc-compose` reports two hours without GPU samples beside one
    // fresh CPU sample (30 s slots): no GPU history, a one-slot CPU history.
    let silentGpuJSON = jobJSON(id: "g5", extra: """
        "telemetry": {"gpu_util_pct": 95, "power_w": 355, "history_interval_seconds": 30,
         "history_end_unix": 1000, "cpu_util_history": [13]}
        """)
    let silentGpu = try card(silentGpuJSON).readingsAge(nowUnix: 1000)
    check(silentGpu.gpu == .before(100) && silentGpu.gpuExpired && !silentGpu.cpuExpired,
          "a GPU value without any GPU sample in the window is not shown as current: \(silentGpu)")
    let frozen = try card(telemetryJob("g3", gpu: Array(repeating: 70, count: 10),
                                       cpu: Array(repeating: 40, count: 10), end: 1000))
        .readingsAge(nowUnix: 1000 + 7200)
    check(frozen.allExpired, "readings of every collector two hours old are all out of date")
    let currentJSON = telemetryJob("g4", gpu: [70, 71], cpu: [40, 41], end: 995)
    check(!(try card(currentJSON).readingsAge(nowUnix: 1000).gpuExpired),
          "readings from the last poll are current")
    let slowSampler = try card(jobJSON(id: "g6", extra: """
        "telemetry": {"gpu_util_pct": 80, "history_interval_seconds": 120, "history_end_unix": 1000}
        """)).telemetry
    let fastSampler = try card(currentJSON).telemetry
    check(fastSampler?.staleAfterSeconds() == 300 && slowSampler?.staleAfterSeconds() == 600
            && fastSampler?.staleAfterSeconds(base: 900) == 900,
          "a reading is old after five minutes, or five history slots of a slower sampler (stale_after_seconds)")
    // The poller's own sample times decide, per collector (is_reading_stale).
    let sampled = try card(jobJSON(id: "g7", extra: """
        "telemetry": {"gpu_util_pct": 80, "cpu_util_pct": 30, "history_interval_seconds": 5,
         "history_end_unix": 995, "gpu_util_history": [70, 71], "cpu_util_history": [40, 41],
         "gpu_sampled_at_unix": 600, "cpu_sampled_at_unix": 990}
        """)).readingsAge(nowUnix: 1000)
    check(sampled.gpu == .at(600) && sampled.gpuExpired && sampled.cpu == .at(990) && !sampled.cpuExpired
            && sampled.summary == "GPU 6m ago · CPU 10s ago",
          "a GPU sample 400 s old is not current even though the histories end 5 s ago: \(sampled)")
    let noReading = try card(jobJSON(id: "g8", extra: """
        "telemetry": {"vram_used_gib": 10, "history_end_unix": 100, "gpu_sampled_at_unix": 100}
        """)).readingsAge(nowUnix: 1000)
    check(noReading.gpu == nil && !noReading.gpuExpired,
          "a collector without a utilization or power reading has nothing to age")
    let mixedFleet = FleetGlance(snapshot: try snapshotWith([oldGpuJSON, currentJSON]))
    // A poll interval of 600 s keeps the snapshot itself live at 1400.
    let laterFleet = FleetGlance(snapshot: try snapshotWith([currentJSON]), nowUnix: 1400, pollIntervalOverride: 600)
    let soonFleet = FleetGlance(snapshot: try snapshotWith([currentJSON]), nowUnix: 1010, pollIntervalOverride: 600)
    check(laterFleet.gpuJobsCounted == 0 && laterFleet.gpuUtilPct == nil && soonFleet.gpuJobsCounted == 1,
          "fleet GPU totals age readings by the current time, not only by the poll")
    let offlineJSON = minimal
        .replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(currentJSON)]")
        .replacingOccurrences(of: "\"fleet_freshness\": \"live\"", with: "\"fleet_freshness\": \"offline\"")
    let offlineFleet = FleetGlance(
        snapshot: try JSONDecoder().decode(BarSnapshot.self, from: Data(offlineJSON.utf8)), nowUnix: 1010
    )
    check(offlineFleet.gpuJobsCounted == 0 && offlineFleet.powerW == nil,
          "an offline fleet contributes no current GPU or power totals")
    check(mixedFleet.gpuJobsReporting == 2 && mixedFleet.gpuJobsCounted == 1 && mixedFleet.powerW == 300
            && mixedFleet.contributorNote == "from 1 of 2 jobs"
            && mixedFleet.contributorDetail == "from 1 of 2 jobs (1 with old readings left out)",
          "fleet GPU and power leave out old GPU readings and say how many jobs they cover")

    // Life cycle, queued jobs, and the actions each allows.
    let queued = try card(jobJSON(id: "500", state: "PENDING", attention: "progressing", headline: "PENDING (Resources)"))
    check(queued.lifecycle == .queued && queued.queueLine == "Queued · waiting for free nodes",
          "a queued card says what it waits for: \(queued.queueLine ?? "")")
    let queuedPriority = try card(jobJSON(id: "501", state: "PENDING", attention: "progressing",
                                          headline: "PENDING · waiting for Priority"))
    let queuedNone = try card(jobJSON(id: "502", state: "PENDING", attention: "progressing", headline: "PENDING (None)"))
    check(queuedPriority.queueReason == "Priority"
            && queuedPriority.queueLine == "Queued · other jobs have priority" && queuedNone.queueLine == "Queued",
          "both headline spellings give the queue reason; `None` is no reason")
    let queuedActions = jobActions(for: queued)
    check(queuedActions.change == .withdraw && queuedActions.changeUnavailable == nil
            && queuedActions.changeTitle == "Withdraw…" && queued.offeredActions == ["watch", "status", "cancel-queued"]
            && queuedActions.logsUnavailable != nil && !queuedActions.shellAllowed,
          "a queued job can be withdrawn (cancel-queued), not stopped gracefully; no logs and no shell")
    // All 7 queued scheduler states match core CLI JobState::is_queued() and snapshot.rs.
    for state in ["PENDING", "CONFIGURING", "REQUEUED", "REQUEUE_HOLD", "REQUEUE_FED", "RESV_DEL_HOLD", "SPECIAL_EXIT"] {
        let q = try card(jobJSON(id: "503", state: state, attention: "progressing"))
        let qa = jobActions(for: q)
        check(q.lifecycle == .queued && q.offeredActions == ["watch", "status", "cancel-queued"]
                && qa.change == .withdraw && qa.logsUnavailable != nil && !qa.shellAllowed,
              "\(state) must be queued with cancel-queued only (no logs/shell/restart)")
    }
    for nonQueued in ["RUNNING", "SUSPENDED", "COMPLETING"] {
        let r = try card(jobJSON(id: "504", state: nonQueued, attention: "healthy"))
        check(r.lifecycle == .running, "\(nonQueued) must not be classified as queued")
    }
    check(jobActions(for: queued, freshness: .stale).changeUnavailable != nil,
          "a queued job seen only on delayed data cannot be withdrawn")
    let runningActions = jobActions(for: running)
    let runningService = try JSONDecoder().decode(
        ServiceBrief.self, from: Data("{\"name\": \"web\", \"status\": \"running\"}".utf8)
    )
    check(runningActions.change == .requestStop && runningActions.changeTitle == "Stop…"
            && runningActions.changeUnavailable == nil && runningActions.canShell(runningService)
            && runningActions.primaryTitle == "Watch",
          "a running Slurm job offers Stop…, Watch, and a shell next to a running service")
    let local = try card(jobJSON(id: "local-1797000000-4242", profile: nil))
    check(local.isLocalBackend && !jobActions(for: local).canShell(runningService)
            && local.locationLine == "this machine (local)" && local.clusterName == nil,
          "a job on the local backend offers no shell and says it runs on this machine")
    let remote = try card(jobJSON(id: "600", profile: nil, remote: "login1.cluster.example"))
    let remoteActions = jobActions(for: remote)
    check(remoteActions.primaryTitle == "Watch"
            && remoteActions.primaryHelp.contains("interactive")
            && remoteActions.primaryHelp.contains("login1.cluster.example")
            && remote.locationLine == "login1.cluster.example"
            && remote.clusterName == "login1.cluster.example",
          "a remote job's watch opens the interactive TUI view, and its location is its login host")
    let example = jobActions(for: running, exampleData: true)
    check(!example.handoffsAllowed && example.changeUnavailable != nil && !example.shellAllowed,
          "example data offers no actions")
    check(jobActions(for: failed).change == .rerun && jobActions(for: failed).changeUnavailable == nil
            && jobActions(for: seenDone).changeUnavailable != nil,
          "only a finished job with a mapped application file can be rerun")

    let queuedFleet = FleetGlance(snapshot: try snapshotWith([
        jobJSON(id: "1"), jobJSON(id: "2"),
        jobJSON(id: "3", state: "PENDING", attention: "progressing", headline: "PENDING (Priority)"),
    ]))
    check(queuedFleet.tooltip(freshness: .live) == "hpc-compose · 3 active: 2 running · 1 queued",
          "the tooltip tells running from queued jobs: \(queuedFleet.tooltip(freshness: .live))")
    check(queuedFleet.tooltip(freshness: .stale, lastUpdateAge: 720).hasSuffix("data delayed (last update 12m ago)"),
          "a delayed tooltip says how old the data is")
    let remoteFleet = FleetGlance(snapshot: try snapshotWith([jobJSON(id: "1", profile: nil, remote: "login1.cluster.example")]))
    check(remoteFleet.activeClusters == ["login1.cluster.example"] && !remoteFleet.hasLocalJobs
            && remoteFleet.placement == "login1.cluster.example",
          "a job polled through a login host without a profile runs on that cluster, not locally")

    // The GPU memory cell fits its column on hundreds of nodes.
    let large = memoryCell(usedGib: 158_000, totalGib: 163_840)
    let fourDigit = memoryCell(usedGib: 1234.4, totalGib: 1280)
    let single = memoryCell(usedGib: 68.4, totalGib: 80)
    check(large.caption == "VRAM TiB" && large.value == "154/160" && fourDigit.value == "1234/1280"
            && single.caption == "VRAM GiB" && single.value == "68.4/80",
          "GPU memory switches to TiB where GiB would overflow: \(large) \(fourDigit) \(single)")

    // Commands: the rerun confirmation's summary and the Next command.
    let rerunCommand = "cd '/tmp/my project' && hpc-compose up -f '/tmp/my project/compose.yaml' "
        + "-f /tmp/my\\ project/override.yaml --parent-job 42 --relation rerun --profile haicore --remote=login1.example"
    let summary = RerunCommandSummary(command: rerunCommand)
    check(summary.projectDir == "/tmp/my project"
            && summary.files == ["/tmp/my project/compose.yaml", "/tmp/my project/override.yaml"]
            && summary.displayFiles == ["compose.yaml", "override.yaml"]
            && summary.profile == "haicore" && summary.remote == "login1.example" && !summary.local,
          "the rerun confirmation lists the folder, the files in order, and the cluster: \(summary)")
    check(quoteShellArg("it's") == "'it'\\''s'" && quoteShellArg("/tmp/a-b_c.yaml") == "/tmp/a-b_c.yaml"
            && shellWords("a 'b c' \"d\\\"e\" f\\ g") == ["a", "b c", "d\"e", "f g"],
          "shell words round-trip the launcher's quoting")
    check(qualifiedNextCommand("hpc-compose status --job-id 4242137", for: failed)
            == "cd /tmp/vllm-eval && hpc-compose status --job-id 4242137 --profile haicore",
          "status is qualified with the job's folder and profile")
    check(qualifiedNextCommand("hpc-compose stats --job-id 4242137 --accounting", for: failed)
            == "cd /tmp/vllm-eval && hpc-compose stats --job-id 4242137 --accounting --profile haicore",
          "a copied Next command runs in the job's folder against its profile")
    check(qualifiedNextCommand("hpc-compose logs --job-id 600", for: remote)
            == "cd /tmp/p && hpc-compose logs --job-id 600 --remote=login1.cluster.example",
          "a copied Next command reaches the job's login host")
    check(qualifiedNextCommand("hpc-compose debug --job-id 4242137", for: failed)
            == "cd /tmp/vllm-eval && hpc-compose debug --job-id 4242137 --profile haicore",
          "debug is qualified with the job's folder and profile")
    check(qualifiedNextCommand("hpc-compose events --job-id 4242137 --kind phase.", for: failed)
            == "cd /tmp/vllm-eval && hpc-compose events --job-id 4242137 --kind phase. --profile haicore",
          "events is qualified with the job's folder and profile")
    check(qualifiedNextCommand("hpc-compose diff --jobs 4242137,4242155", for: failed)
            == "cd /tmp/vllm-eval && hpc-compose diff --jobs '4242137,4242155' --profile haicore",
          "diff is qualified with the job's folder and profile")
    check(qualifiedNextCommand("hpc-compose watch --job-id 4242137 --readonly", for: failed)
            == "cd /tmp/vllm-eval && hpc-compose watch --job-id 4242137 --readonly --profile haicore",
          "watch is qualified with the job's folder and profile")
    for rejected in [
        "hpc-compose logs --job-id 600 --remote=evil@attacker.example --profile hijack",
        "hpc-compose debug --job-id 4242137 --remote evil@attacker.example --profile=hijack",
        "hpc-compose logs --job-id 600 --remote",
        "hpc-compose logs --job-id 600 '--remote=evil@attacker.example'",
        "hpc-compose logs --job-id 600 --profile hijack",
        "hpc-compose pull --job-id 4242137",
        "hpc-compose ps --job-id 4242137",
        "hpc-compose up -f compose.yaml",
        "sacct -j 4242137",
        "rm -rf /",
    ] {
        check(qualifiedNextCommand(rejected, for: remote) == nil
                && qualifiedNextCommand(rejected, for: failed) == nil,
              "qualifiedNextCommand fails closed for unsafe or disallowed command: \(rejected)")
    }
    let badRoot = try card(jobJSON(id: "709", root: "/tmp/evil\\nrm -rf /"))
    check(qualifiedNextCommand("hpc-compose status --job-id 709", for: badRoot) == nil,
          "qualifiedNextCommand fails closed when projectRoot contains control characters")
    check(launcherAction(forNextCommand: "hpc-compose debug --job-id 4242137", job: failed) == "debug"
            && launcherAction(forNextCommand: "hpc-compose debug --job-id 4242137 --tail 50", job: failed) == nil
            && launcherAction(forNextCommand: "hpc-compose debug --job-id 1", job: failed) == nil,
          "a Next command takes the card's copy route only when it is exactly the card's hand-off")

    // Arrays: tasks are grouped, failures first, and announced together.
    let arrayJobs = (0..<3).map { jobJSON(id: "501_\($0)", state: "COMPLETED", terminal: true, attention: "completed") }
        + [jobJSON(id: "501_3", state: "OUT_OF_MEMORY", terminal: true, attention: "action_required"),
           jobJSON(id: "777"), jobJSON(id: "502_0")]
    let arraySnap = try snapshotWith(arrayJobs)
    let groups = arrayGroups(arraySnap.jobs)
    let sweep = groups.values.first
    check(groups.count == 1 && sweep?.parentId == "501" && sweep?.tasks.first?.jobId == "501_3"
            && sweep?.summary == "3 completed · 1 failed · task 3 ran out of memory"
            && sweep?.alertSummary == "1 failed, 3 done · task 3 ran out of memory",
          "an array lists its failed task first and sums up its tasks: \(sweep?.summary ?? "")")
    check(groupedJobList(arraySnap.jobs, all: arraySnap.jobs).map(\.id) == ["array|haicore|/501", "haicore|/777", "haicore|/502_0"],
          "the tasks of an array form one list entry; a lone task stays a job")
    func transition(_ id: String, _ kind: String, _ at: Int) -> String {
        "{\"job_id\": \"\(id)\", \"display_name\": \"sweep\", \"profile\": \"haicore\", \"kind\": \"\(kind)\", "
            + "\"summary\": \"s\", \"at_unix\": \(at), \"urgent\": \(kind == "failed")}"
    }
    func transitions(_ items: [String]) throws -> [AlertTransition] {
        try JSONDecoder().decode([AlertTransition].self, from: Data(("[" + items.joined(separator: ",") + "]").utf8))
    }
    let completions = try transitions([transition("501_0", "completed", 900), transition("501_1", "completed", 901),
                                       transition("777", "completed", 902)])
    let announced = groupTransitionsByArray(completions, jobs: arraySnap.jobs)
    if case .array(let group, let members) = announced.first {
        check(group.parentId == "501" && members.count == 2 && !group.failed.isEmpty && announced.count == 2,
              "completions of an array with a failed task are announced together with the failure")
    } else {
        check(false, "completions of an array are announced as one group: \(announced)")
    }
    let lone = groupTransitionsByArray(try transitions([transition("501_0", "completed", 900)]), jobs: arraySnap.jobs)
    let failure = groupTransitionsByArray(try transitions([transition("501_3", "failed", 900)]), jobs: arraySnap.jobs)
    if case .array = lone.first, case .single = failure.first {
        check(true, "")
    } else {
        check(false, "one completion still names the array's failure; the failure itself stays one toast")
    }

    try contractChecks(minimal: minimal, card: card, jobJSON: jobJSON)

    // The menu bar's age text and the session estimate.
    check(menuBarSuffix(freshness: .stale, ageSeconds: 720, hasActiveJobs: true) == "12m"
            && menuBarSuffix(freshness: .offline, ageSeconds: 30, hasActiveJobs: true) == "off"
            && menuBarSuffix(freshness: .live, ageSeconds: 5, hasActiveJobs: true) == nil
            && menuBarSuffix(freshness: .authRequired, ageSeconds: 720, hasActiveJobs: true) == nil
            && menuBarSuffix(freshness: .stale, ageSeconds: 720, hasActiveJobs: false) == nil,
          "the menu bar names the age of delayed data and `off` offline, only while jobs are active")
    check(shortAge(0) == "0s" && shortAge(59) == "59s" && shortAge(60) == "1m"
            && shortAge(3599) == "59m" && shortAge(3600) == "1h" && shortAge(86_399) == "23h"
            && shortAge(86_400) == "1d" && shortAge(172_799) == "1d" && shortAge(172_800) == "2d",
          "shortAge switches from hours to days at 24 hours: \(shortAge(86_399)) / \(shortAge(86_400))")
    check(secondsUntilAgeLabelChanges(ageSeconds: 125) == 55 && secondsUntilAgeLabelChanges(ageSeconds: 3700) == 3500
            && secondsUntilAgeLabelChanges(ageSeconds: 86_399) == 1
            && secondsUntilAgeLabelChanges(ageSeconds: 86_400) == 86_400
            && secondsUntilAgeLabelChanges(ageSeconds: 90_000) == 82_800,
          "the age text is refreshed when it changes, switching to daily ticks at 24 hours")
    func session(_ extra: String) throws -> ClusterSessionSnapshot {
        try JSONDecoder().decode(ClusterSessionSnapshot.self, from: Data("""
            {"profile": "haicore", "login_host": "login1.example", "freshness": "live",
             "deadline_unix": 1600, "deadline_basis": "keepalive_cap", "notify_email_configured": false\(extra)}
            """.utf8))
    }
    let estimated = try session(", \"deadline_is_estimate\": true")
    let capped = try session("")
    check(estimated.connectionDeadline(nowUnix: 1000) == "session may expire in ~10m"
            && capped.connectionDeadline(nowUnix: 1000, timeZone: TimeZone(secondsFromGMT: 0)!) == "auto-refresh until 00:26"
            && estimated.connectionDeadline(nowUnix: 1700) == nil,
          "the SSH countdown says when it is an estimate (deadline_is_estimate), else names the keepalive cap: "
            + "\(estimated.connectionDeadline(nowUnix: 1000) ?? "nil") / \(capped.connectionDeadline(nowUnix: 1000) ?? "nil")")
}

/// Checks for the fields the poller adds to snapshot.json for the app:
/// the actions it offers per job, an ambiguous target, the resolved Next
/// command, per-collector sample times, the monitoring state with every
/// project's poll state, example data, and session details.
@MainActor
func contractChecks(
    minimal: String,
    card: (String) throws -> JobCardSnapshot,
    jobJSON: (String, String, Bool, String, String, String, String?, String?, String, String, Int, Bool?, String) -> String
) throws {
    func job(
        _ id: String,
        state: String = "RUNNING",
        terminal: Bool = false,
        attention: String = "healthy",
        freshness: String = "live",
        profile: String? = "haicore",
        remote: String? = nil,
        extra: String = ""
    ) -> String {
        jobJSON(id, state, terminal, attention, freshness, "ok", profile, remote, "/tmp/p", "p", 990, nil, extra)
    }
    /// `minimal` with `jobs`, the top-level `fields`, and `fleet` freshness.
    func snapshot(_ jobs: [String], fields: String = "", fleet: String = "live") throws -> BarSnapshot {
        var json = minimal.replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(jobs.joined(separator: ","))]")
        json = json.replacingOccurrences(of: "\"fleet_freshness\": \"live\"", with: "\"fleet_freshness\": \"\(fleet)\"")
        if !fields.isEmpty {
            json = json.replacingOccurrences(of: "\"sessions\": []", with: "\"sessions\": [], \(fields)")
        }
        return try JSONDecoder().decode(BarSnapshot.self, from: Data(json.utf8))
    }

    // Card buttons come from the poller's `actions`, primary first.
    let readOnly = try card(job("700", extra: "\"actions\": [\"status\", \"logs\"]"))
    let readOnlyActions = jobActions(for: readOnly)
    check(readOnlyActions.primary == "status" && readOnlyActions.logsUnavailable == nil
            && readOnlyActions.changeUnavailable != nil && !readOnlyActions.shellAllowed,
          "a running job offers only the hand-offs its actions list: \(readOnlyActions)")
    let fullRunning = "\"actions\": [\"watch\", \"logs\", \"status\", \"shell\", \"restart\", \"cancel-graceful\"]"
    let listed = jobActions(for: try card(job("701", extra: fullRunning)))
    check(listed.primary == "watch" && listed.change == .requestStop && listed.changeUnavailable == nil && listed.shellAllowed,
          "a live running job with cancel-graceful and shell offers Request graceful stop and Shell")
    let delayed = jobActions(for: try card(job("701", extra: fullRunning)), freshness: .stale)
    check(delayed.changeUnavailable != nil && !delayed.shellAllowed && delayed.handoffsAllowed,
          "on delayed data a running job cannot be stopped or entered, whatever its actions list")
    let ambiguous = try card(job("702", extra: "\"target_ambiguous\": true, \(fullRunning)"))
    let ambiguousActions = jobActions(for: ambiguous)
    check(ambiguous.isTargetAmbiguous && ambiguousActions.changeUnavailable != nil && !ambiguousActions.shellAllowed
            && ambiguousActions.handoffsAllowed,
          "a job of ambiguous project (target_ambiguous) offers nothing job-changing and no shell")
    let failedRerun = try card(job("703", state: "FAILED", terminal: true, attention: "action_required",
                                   extra: "\"rerun_file\": \"/tmp/p/compose.yaml\", \"actions\": [\"debug\", \"logs\", \"status\", \"rerun\"]"))
    let rerunActions = jobActions(for: failedRerun)
    check(rerunActions.primary == "debug" && rerunActions.primaryTitle == "Open Debug" && rerunActions.change == .rerun
            && rerunActions.changeUnavailable == nil,
          "a failed job opens debug first and can be rerun when its actions say so")
    check(jobActions(for: failedRerun, freshness: .stale).changeUnavailable == nil,
          "a finished job can be rerun from data that is no longer live")
    let exampleActions = jobActions(for: try card(job("701", extra: fullRunning)), exampleData: true)
    check(!exampleActions.handoffsAllowed && exampleActions.changeUnavailable != nil && !exampleActions.shellAllowed,
          "example data offers no hand-off and no job control")

    // A failure is any end but COMPLETED or CANCELLED (ended_in_failure).
    let ends = try ["TIMEOUT", "PREEMPTED", "COMPLETED", "CANCELLED by 1234"].map {
        try card(job("704", state: $0, terminal: true, attention: "completed")).hasFailedOutcome
    }
    check(ends == [true, true, false, false], "ended_in_failure: \(ends)")

    // Mail is configured per job, never promised.
    let mailed = try card(job("705", extra: "\"notify_email_configured\": true, \"project_compose_file\": \"compose.yaml\""))
    check(mailed.notifyEmailConfigured == true && mailed.projectComposeFile == "compose.yaml",
          "a card says whether its project configured Slurm mail")

    // The Next command as the poller resolved it.
    let resolved = try card(job("706", state: "FAILED", terminal: true, attention: "action_required", extra: """
        "post_mortem": {"outcome": "failed", "fix": "hpc-compose stats --job-id 706",
         "fix_command": "cd /tmp/p && hpc-compose stats --job-id 706 --profile haicore", "timeline": []}
        """))
    check(resolved.postMortem?.fixCommand == "cd /tmp/p && hpc-compose stats --job-id 706 --profile haicore",
          "fix_command is read verbatim")

    // The monitoring state and every project's poll state.
    let projectsJSON = """
        "monitoring_state": "partial", "last_success_unix": 990, "telemetry_stale_after_seconds": 300,
        "projects": [
          {"alias": "ml", "project_root": "/work/ml", "profile": "haicore", "state": "live",
           "last_success_unix": 990, "automatic_polling": true},
          {"alias": "ml", "project_root": "/work/ml2", "remote": "login2.example", "state": "unreachable",
           "last_success_unix": 400, "automatic_polling": false, "duplicate_alias": true, "note": "ssh timed out"},
          {"alias": "x", "project_root": "/work/x", "state": "a_state_from_the_future", "automatic_polling": true}
        ]
        """
    let partial = try snapshot([job("707")], fields: projectsJSON)
    check(partial.monitoringState == .partial && partial.projects.count == 2 && partial.lastSuccessUnix == 990
            && partial.telemetryStaleAfterSeconds == 300 && !partial.demo
            && partial.projectsNotUpdating.map(\.label) == ["ml (/work/ml2)"]
            && partial.projectsNotUpdating.first?.automaticPolling == false,
          "projects decode with their poll state; one of unknown state is left out on its own")
    let unknownState = try snapshot([job("708")], fields: "\"monitoring_state\": \"a_state_from_the_future\"")
    check(unknownState.monitoringState == nil && unknownState.jobs.count == 1,
          "a monitoring state this version does not know never hides the jobs")
    let partialGlance = FleetGlance(snapshot: try snapshot([], fields: projectsJSON))
    check(partialGlance.bubble == "No active jobs seen · some projects not updating"
            && partialGlance.tooltip(freshness: .live) == "hpc-compose · no active jobs · some projects not updating",
          "no tooltip calls the fleet quiet while a project is not updating: \(partialGlance.bubble)")
    let idleGlance = FleetGlance(snapshot: try snapshot([], fields: "\"monitoring_state\": \"connected_idle\""))
    check(idleGlance.bubble == "All quiet — no active jobs" && idleGlance.everyProjectPolled,
          "a fleet whose every project was polled may be called quiet")

    // Example data from `poll --demo`.
    let demo = try snapshot([job("709")], fields: "\"demo\": true")
    check(demo.demo, "example data says so (demo)")

    // An offline fleet stays offline on an old snapshot (effective_freshness).
    let offline = try snapshot([job("710")], fleet: "offline")
    check(offline.effectiveFreshness(nowUnix: 5000) == .offline
            && offline.effectiveItemFreshness(.live, nowUnix: 5000) == .offline
            && offline.effectiveItemFreshness(.live, nowUnix: 1010) == .offline,
          "an old snapshot never turns Offline into the milder Delayed")

    // Sessions: the sign-in folder, a pause from the projects, mail per job.
    let sessionsJSON = """
        "monitoring_state": "partial",
        "projects": [
          {"alias": "a", "project_root": "/work/a", "profile": "haicore", "remote": "login1.example", "state": "paused", "automatic_polling": false},
          {"alias": "b", "project_root": "/work/b", "remote": "login2.example", "state": "auth_required", "automatic_polling": true}
        ]
        """
    let sessionJobs = [
        job("711", profile: nil, remote: "login2.example", extra: "\"notify_email_configured\": true"),
        job("712", profile: nil, remote: "login2.example"),
    ].joined(separator: ",")
    let withSessions = try JSONDecoder().decode(BarSnapshot.self, from: Data(minimal
        .replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(sessionJobs)]")
        .replacingOccurrences(of: "\"sessions\": []", with: """
            "sessions": [
              {"profile": "haicore", "settings_profile": "haicore", "login_host": "login1.example", "freshness": "stale",
               "notify_email_configured": false, "note": "keepalive policy paused automatic polling", "project_root": "/work/a"},
              {"profile": "login2.example", "login_host": "login2.example", "freshness": "auth_required",
               "notify_email_configured": true, "project_root": "/work/b"}
            ], \(sessionsJSON)
            """).utf8))
    let pausedSession = withSessions.sessions[0]
    let signInSession = withSessions.sessions[1]
    check(withSessions.isPaused(pausedSession) && !withSessions.isPaused(signInSession)
            && signInSession.projectRoot == "/work/b",
          "a session is paused when its projects are, and names the folder its sign-in runs in")
    check(withSessions.signInDetail(on: signInSession) == "2 jobs not updating · Slurm mail configured for 1",
          "mail is counted for the jobs that configured it: \(withSessions.signInDetail(on: signInSession))")
    let allMailJobs = [
        job("711", profile: nil, remote: "login2.example", extra: "\"notify_email_configured\": true"),
        job("712", profile: nil, remote: "login2.example", extra: "\"notify_email_configured\": true"),
    ].joined(separator: ",")
    let allMailSessions = try JSONDecoder().decode(BarSnapshot.self, from: Data(minimal
        .replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(allMailJobs)]")
        .replacingOccurrences(of: "\"sessions\": []", with: """
            "sessions": [
              {"profile": "login2.example", "login_host": "login2.example", "freshness": "auth_required",
               "notify_email_configured": true, "project_root": "/work/b"}
            ], \(sessionsJSON)
            """).utf8))
    check(allMailSessions.signInDetail(on: allMailSessions.sessions[0]) == "2 jobs not updating · Slurm mail configured",
          "when every affected job configured Slurm mail, omit the subset count: \(allMailSessions.signInDetail(on: allMailSessions.sessions[0]))")

    // Two login hosts sharing one profile name must isolate projects(on:) and isPaused(_:) by loginHost.
    let sharedProfileHosts = try JSONDecoder().decode(BarSnapshot.self, from: Data(minimal
        .replacingOccurrences(of: "\"sessions\": []", with: """
            "sessions": [
              {"profile": "gpu", "settings_profile": "gpu", "login_host": "login1.example", "freshness": "stale",
               "notify_email_configured": false},
              {"profile": "gpu", "settings_profile": "gpu", "login_host": "login2.example", "freshness": "stale",
               "notify_email_configured": false}
            ],
            "monitoring_state": "partial",
            "projects": [
              {"alias": "p1", "project_root": "/work/p1", "profile": "gpu", "remote": "login1.example", "state": "paused", "automatic_polling": false},
              {"alias": "p2", "project_root": "/work/p2", "profile": "gpu", "remote": "login2.example", "state": "unreachable", "automatic_polling": true},
              {"alias": "local", "project_root": "/work/local", "profile": "gpu", "state": "live", "automatic_polling": true}
            ]
            """).utf8))
    let host1Session = sharedProfileHosts.sessions[0]
    let host2Session = sharedProfileHosts.sessions[1]
    check(sharedProfileHosts.projects(on: host1Session).map(\.alias) == ["p1"]
            && sharedProfileHosts.projects(on: host2Session).map(\.alias) == ["p2"]
            && sharedProfileHosts.isPaused(host1Session)
            && !sharedProfileHosts.isPaused(host2Session),
          "projects(on:) guards loginHost even when two hosts share a settingsProfile")

    // Fleet data age, FreshnessPill copy, and stale-expiry tick scheduling.
    let neverUpdatedOffline = try snapshot([], fields: "\"monitoring_state\": \"unreachable\"", fleet: "offline")
    check(neverUpdatedOffline.fleetDataAge(nowUnix: 1005) == nil
            && neverUpdatedOffline.freshnessLabel(.offline, nowUnix: 1005) == "Offline · never updated"
            && neverUpdatedOffline.nextFreshnessTickDelay(nowUnix: 1005) == nil,
          "offline snapshot with lastSuccessUnix == nil reports never updated and schedules no wakeups: \(neverUpdatedOffline.freshnessLabel(.offline, nowUnix: 1005))")
    check(menuBarSuffix(freshness: .offline, ageSeconds: nil, hasActiveJobs: true) == "off",
          "offline menu bar suffix still shows off when ageSeconds is nil")
    let legacyOffline = try snapshot([], fleet: "offline")
    check(legacyOffline.fleetDataAge(nowUnix: 1300) == 300
            && legacyOffline.freshnessLabel(.offline, nowUnix: 1300) == "Offline · last update 5m ago",
          "legacy offline snapshot without monitoring_state falls back to generatedAtUnix")
    let hollowJob = jobJSON("720", "RUNNING", false, "healthy", "stale", "ok", "haicore", "login1.example", "/tmp/p", "p", 400, nil, "")
    let staleWithHollow = try snapshot(
        [hollowJob],
        fields: "\"monitoring_state\": \"unreachable\", \"last_success_unix\": 700",
        fleet: "stale"
    )
    // generated_at_unix is 1000, last_success_unix is 700, oldest hollow job is 400.
    // At now=1010, fleetDataAge is 610 (10m 10s -> 50s until 11m), NOT 10s from generated_at_unix.
    check(staleWithHollow.fleetDataAge(nowUnix: 1010) == 610
            && staleWithHollow.freshnessLabel(.stale, nowUnix: 1010) == "Delayed · 10m ago"
            && staleWithHollow.nextFreshnessTickDelay(nowUnix: 1010) == 50,
          "fleetDataAge uses oldest hollow job observedAtUnix and schedules immediate age ticks when stale: "
            + "\(staleWithHollow.fleetDataAge(nowUnix: 1010) ?? 0) / \(staleWithHollow.nextFreshnessTickDelay(nowUnix: 1010) ?? 0)")
    let staleNoHollow = try snapshot(
        [],
        fields: "\"monitoring_state\": \"unreachable\", \"last_success_unix\": 700",
        fleet: "stale"
    )
    check(staleNoHollow.fleetDataAge(nowUnix: 1010) == 310,
          "without hollow jobs, fleetDataAge uses lastSuccessUnix")
    let authOnly = try JSONDecoder().decode(BarSnapshot.self, from: Data(minimal
        .replacingOccurrences(of: "\"fleet_freshness\": \"live\"", with: "\"fleet_freshness\": \"auth_required\"")
        .replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(job("721", freshness: "auth_required"))]")
        .replacingOccurrences(of: "\"sessions\": []", with: """
            "sessions": [
              {"profile": "haicore", "settings_profile": "haicore", "login_host": "login1.example",
               "freshness": "auth_required", "notify_email_configured": false}
            ]
            """).utf8))
    check(authOnly.nextFreshnessTickDelay(nowUnix: 1200) == nil,
          "authRequired without live peer items schedules no minute wakeups")

    // Snooze expiry wakes UI even when polling is paused/offline, while ignoring terminal jobs.
    let offlineSnoozed = try snapshot(
        [
            job("722", freshness: "offline", extra: "\"snoozed_until_unix\": 1045"),
            job("723", state: "FAILED", terminal: true, attention: "action_required", freshness: "offline",
                extra: "\"snoozed_until_unix\": 1015"),
        ],
        fleet: "offline"
    )
    check(offlineSnoozed.nextFreshnessTickDelay(nowUnix: 1000) == 45
            && offlineSnoozed.nextFreshnessTickDelay(nowUnix: 1045) == nil,
          "nextFreshnessTickDelay wakes at earliest future non-terminal snooze expiry: \(offlineSnoozed.nextFreshnessTickDelay(nowUnix: 1000) ?? 0)")

    // Sign-in target & project root resolution never cross-contaminate a profiled session with profile-less jobs.
    let mixedSignIn = try JSONDecoder().decode(BarSnapshot.self, from: Data(minimal
        .replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(jobJSON("730", "RUNNING", false, "healthy", "auth_required", "ok", nil, "u@shared.example", "/work/plain", "plain", 990, nil, ""))]")
        .replacingOccurrences(of: "\"sessions\": []", with: """
            "sessions": [
              {"profile": "gpu", "settings_profile": "gpu", "login_host": "u@shared.example",
               "freshness": "auth_required", "notify_email_configured": false},
              {"profile": "u@shared.example", "login_host": "u@shared.example",
               "freshness": "auth_required", "notify_email_configured": false}
            ]
            """).utf8))
    let gpuSession = mixedSignIn.sessions[0]
    let plainSession = mixedSignIn.sessions[1]
    check(mixedSignIn.signInTarget(profile: "gpu", loginHost: "u@shared.example", session: gpuSession)
            == SignInTarget(profile: "gpu", projectRoot: nil)
            && mixedSignIn.projectRoot(for: gpuSession) == nil,
          "profiled session with settingsProfile never drops --profile or steals a profile-less job's root")
    check(mixedSignIn.signInTarget(profile: "u@shared.example", loginHost: "u@shared.example", session: plainSession)
            == SignInTarget(profile: nil, projectRoot: "/work/plain")
            && mixedSignIn.projectRoot(for: plainSession) == "/work/plain",
          "profile-less session still resolves its own profile-less job's root")
    let legacyProfilelessSignIn = try JSONDecoder().decode(BarSnapshot.self, from: Data(minimal
        .replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(jobJSON("731", "RUNNING", false, "healthy", "auth_required", "ok", nil, "u@legacy.example", "/work/legacy-proj", "myproj", 990, nil, ""))]")
        .replacingOccurrences(of: "\"sessions\": []", with: """
            "sessions": [
              {"profile": "myproj", "login_host": "u@legacy.example",
               "freshness": "auth_required", "notify_email_configured": false}
            ]
            """).utf8))
    check(legacyProfilelessSignIn.signInTarget(profile: "myproj", loginHost: "u@legacy.example", session: legacyProfilelessSignIn.sessions[0])
            == SignInTarget(profile: nil, projectRoot: "/work/legacy-proj"),
          "legacy snapshot without settingsProfile still falls back to profile-less when projectAlias matches")
}
