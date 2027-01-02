import Foundation
import HpcComposeBarCore

/// Regression checks for native banner alert extraction, `FleetGlance`,
/// card layout/walltime pressure, telemetry insights, CPU-only fallbacks,
/// sign-in session prioritization, and service dependency ordering.
@MainActor
func runBannerAndTelemetryChecks(minimal: String, snap: BarSnapshot, old: BarSnapshot) throws {
    let failed = snap.jobs[0]
    let running = snap.jobs[1]
    let degraded = snap.jobs[2]
    let transition = snap.transitions[1]
    let signIn = snap.sessionTransitions[0]
    let liveFailure = try JSONDecoder().decode(JobCardSnapshot.self, from: Data(liveFailureJob.utf8))

    // Native banners. The fixture has no `banner_alerts`, like a snapshot
    // written by an hpc-compose-bar that does not record the alerts its
    // ledger released: banners then come from the transitions.
    check(snap.bannerAlerts == nil && old.bannerAlerts == nil, "a snapshot without banner_alerts decodes it as nil")
    let fromTransitions = snap.bannersToPost(announced: [], acknowledged: [])
    check(fromTransitions.map(\.id) == [transition.id, signIn.id],
          "without released alerts, each transition that wants a banner gets one: \(fromTransitions.map(\.id))")
    check(
        fromTransitions[0].title == transition.title && fromTransitions[0].body == transition.body
            && fromTransitions[0].cardKey == failed.id && fromTransitions[0].thread == failed.id
            && fromTransitions[0].sound,
        "a job transition's banner opens its card and sounds when urgent"
    )
    check(
        fromTransitions[1].title == signIn.title && fromTransitions[1].body == signIn.body
            && fromTransitions[1].cardKey.isEmpty
            && fromTransitions[1].thread == "session|haicore|login2.haicore.example" && !fromTransitions[1].sound,
        "a sign-in transition's banner opens only the popover and is silent"
    )
    check(snap.bannersToPost(announced: [transition.id], acknowledged: []).map(\.id) == [signIn.id],
          "an announced transition posts no second banner")
    check(snap.bannersToPost(announced: [], acknowledged: [signIn.id]).map(\.id) == [transition.id],
          "a transition whose toast was acknowledged posts no banner")

    let alertKey = "3f9a1c0e7b2d4a6f8c1e0b0"
    let releasedAlerts = """
    [
      {"id": "\(alertKey)7", "kind": "job.preempted", "title": "triton-resnet50-2node preempted",
       "body": "a kind added by a newer hpc-compose-bar · job 4242140", "urgent": false,
       "job_card_key": "haicore|/4242140", "released_at_unix": 998},
      {"id": "\(alertKey)6", "kind": "session.reconnected", "title": "haicore: signed in",
       "body": "updates resumed · login2.haicore.example", "urgent": false,
       "session_key": "haicore|login2.haicore.example", "released_at_unix": 997},
      {"id": "\(alertKey)5", "kind": "job.ready", "title": "llama3-70b-finetune-2n ready",
       "body": "all 3 services ready · job 4242155", "urgent": false,
       "job_card_key": "haicore|/4242155", "released_at_unix": 996},
      {"id": 4, "kind": "job.failed", "title": "an id of another type and no body"},
      "not an alert",
      {"id": "\(alertKey)3", "kind": "job.recovered", "title": "llama3-70b-finetune-2n recovered",
       "body": "back to normal · all 3 services healthy · job 4242155", "urgent": false,
       "job_card_key": "haicore|/4242155", "released_at_unix": 995},
      {"id": "\(alertKey)2", "kind": "session.sign_in_required", "title": "haicore: sign-in needed",
       "body": "1 job not updating · Slurm mail still active · login2.haicore.example (+1 more)",
       "urgent": false, "session_key": "haicore|login2.haicore.example", "released_at_unix": 994,
       "added_by_a_newer_version": {"sound": "chime"}},
      {"id": "\(alertKey)1", "kind": "job.failed", "title": "vllm-qwen25-72b-tp4 failed",
       "body": "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01 · job 4242137", "urgent": true,
       "job_card_key": "haicore|/4242137", "released_at_unix": 993,
       "failed_sinks": ["ntfy", "shell_hook"]}
    ]
    """
    func withBannerAlerts(_ value: String) throws -> BarSnapshot {
        let json = fixture.replacingOccurrences(
            of: "\"transitions\": [",
            with: "\"banner_alerts\": \(value), \"added_by_a_newer_version\": true, \"transitions\": ["
        )
        check(json != fixture, "the fixture gained banner_alerts")
        return try JSONDecoder().decode(BarSnapshot.self, from: Data(json.utf8))
    }
    let released = try withBannerAlerts(releasedAlerts)
    let alerts = released.bannerAlerts ?? []
    check(
        released.bannerAlerts != nil && alerts.map(\.kind) == [
            "job.preempted", "session.reconnected", "job.ready", "job.recovered",
            "session.sign_in_required", "job.failed",
        ],
        "elements that fail to decode are skipped on their own; unknown kinds and fields decode: \(alerts.map(\.kind))"
    )
    check(released.jobs == snap.jobs && released.transitions == snap.transitions
        && released.sessionTransitions == snap.sessionTransitions,
        "released alerts never hide jobs or transitions")
    check(
        alerts[5].id == "\(alertKey)1" && alerts[5].jobCardKey == failed.id && alerts[5].sessionKey == nil
            && alerts[5].urgent && alerts[5].releasedAtUnix == 993
            && alerts[5].failedSinks == ["ntfy", "shell_hook"]
            && alerts[4].failedSinks.isEmpty,
        "a job alert names its card and decodes failed_sinks (defaulting to empty when omitted)"
    )
    check(alerts[4].sessionKey == snap.sessions[1].id && alerts[4].jobCardKey == nil && !alerts[4].urgent,
          "a sign-in alert names its session row")
    check(alerts.filter { !$0.wantsBanner }.map(\.kind) == ["session.reconnected", "job.ready"],
          "only job.ready and session.reconnected never get a banner")

    let fromAlerts = released.bannersToPost(announced: [], acknowledged: [])
    check(
        fromAlerts.map(\.id) == ["\(alertKey)1", "\(alertKey)2", "\(alertKey)3", "\(alertKey)7"],
        "released alerts post banners oldest first, without the two kinds that never get one: \(fromAlerts.map(\.id))"
    )
    check(
        fromAlerts[0].title == "vllm-qwen25-72b-tp4 failed"
            && fromAlerts[0].body == "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01 · job 4242137"
            && fromAlerts[0].cardKey == failed.id && fromAlerts[0].thread == failed.id && fromAlerts[0].sound,
        "an urgent job alert's banner carries the released text, opens its card, and sounds"
    )
    check(
        fromAlerts[1].title == "haicore: sign-in needed"
            && fromAlerts[1].body == "1 job not updating · Slurm mail still active · login2.haicore.example (+1 more)"
            && fromAlerts[1].cardKey.isEmpty && fromAlerts[1].thread == "session|haicore|login2.haicore.example"
            && !fromAlerts[1].sound,
        "a sign-in alert's banner opens only the popover and is silent"
    )
    check(
        fromAlerts[2].title == "llama3-70b-finetune-2n recovered" && fromAlerts[2].cardKey == running.id
            && !fromAlerts[2].sound,
        "a recovery the ledger released gets a silent banner that opens its card"
    )
    check(fromAlerts[3].cardKey == degraded.id && !fromAlerts[3].sound,
          "an alert of a kind added by a newer hpc-compose-bar still gets its banner")
    check(
        released.bannersToPost(announced: ["\(alertKey)1", "\(alertKey)3"], acknowledged: []).map(\.id)
            == ["\(alertKey)2", "\(alertKey)7"],
        "an alert already announced posts no second banner"
    )
    check(
        released.bannersToPost(announced: fromAlerts.map(\.id), acknowledged: []).isEmpty,
        "once every released alert is announced, nothing is posted"
    )
    check(
        released.bannersToPost(announced: [transition.id, signIn.id], acknowledged: [transition.id, signIn.id])
            == fromAlerts,
        "with released alerts listed, the transitions decide nothing"
    )
    check(
        released.bannersToPost(announced: [], acknowledged: [], nowUnix: 1050, maxAgeSeconds: 900).count == 4,
        "recent released alerts pass the startup maxAgeSeconds guard"
    )
    check(
        released.bannersToPost(announced: [], acknowledged: [], nowUnix: 5000, maxAgeSeconds: 900).isEmpty,
        "stale cached snapshots older than maxAgeSeconds replay no banners on launch"
    )

    let heldBack = try withBannerAlerts("[]")
    check(heldBack.bannerAlerts == [] && heldBack.transitions.contains { $0.wantsBanner },
          "an empty banner_alerts decodes as an empty list, not as nil")
    check(heldBack.bannersToPost(announced: [], acknowledged: []).isEmpty,
          "an empty list of released alerts posts no banner")
    let twice = try withBannerAlerts(
        "[" + [0, 1].map { _ in
            """
            {"id": "\(alertKey)1", "kind": "job.failed", "title": "t", "body": "b", "urgent": true,
             "job_card_key": "haicore|/4242137", "released_at_unix": 993}
            """
        }.joined(separator: ",") + "]"
    )
    check(twice.bannerAlerts?.count == 2 && twice.bannersToPost(announced: [], acknowledged: []).count == 1,
          "an alert listed twice posts one banner")
    for unreadable in ["\"none\"", "{\"alerts\": []}", "null", "7"] {
        let other = try withBannerAlerts(unreadable)
        check(
            other.bannerAlerts == [] && other.jobs.count == 3
                && other.bannersToPost(announced: [], acknowledged: []).isEmpty,
            "banner_alerts of another shape (\(unreadable)) posts no banner and hides nothing"
        )
    }

    check(snap.sessions.count == 2, "two sessions decode")
    check(snap.sessions.map(\.id) == ["haicore|login1.haicore.example", "haicore|login2.haicore.example"],
          "sessions of one profile on different login hosts have distinct ids: \(snap.sessions.map(\.id))")

    let glance = FleetGlance(snapshot: snap)
    check(
        glance.tooltip(freshness: .live)
            == "hpc-compose · 2 running (1 degraded) · 92% GPU · 1.14 kW from 1 of 2 jobs · 1 alert",
        "tooltip aggregates fully observed jobs only and says how many it covers: \(glance.tooltip(freshness: .live))"
    )
    check(glance.bubble == "2 active on haicore · 92% GPU · 1.14 kW", "pet tooltip: \(glance.bubble)")
    check(FleetGlance(snapshot: old).tooltip(freshness: .stale) == "hpc-compose · no active jobs · data delayed",
          "idle tooltip mentions freshness")

    func fleet(_ jobs: [(pct: Int, gpus: String?)]) throws -> FleetGlance {
        let cards = jobs.enumerated().map { index, job in
            """
            {"job_id": "\(index)", "display_name": "job-\(index)", "project_alias": "p", "project_root": "/tmp/p",
             "scheduler_state": "RUNNING", "terminal": false, "attention": "healthy", "freshness": "live",
             "headline": "ok", "observed_nodes": 1, "expected_nodes": 1, "supports_allocation_conclusions": true,
             "telemetry": {"gpu_util_pct": \(job.pct)\(job.gpus.map { ", \"gpu_count\": \($0)" } ?? "")}}
            """
        }
        let json = minimal.replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(cards.joined(separator: ","))]")
        return FleetGlance(snapshot: try JSONDecoder().decode(BarSnapshot.self, from: Data(json.utf8)))
    }
    let weighted = try fleet([(90, "8"), (10, "1")])
    check(weighted.activeJobs == 2 && weighted.tooltip(freshness: .live).contains(" · 81% GPU"),
          "eight GPUs at 90 % and one at 10 % read 81 %: \(weighted.tooltip(freshness: .live))")
    check(abs((weighted.gpuUtilPct ?? 0) - 730.0 / 9) < 1e-9, "fleet GPU % is the mean over GPUs")
    let unweighted = try fleet([(90, nil), (10, nil)])
    check(unweighted.gpuUtilPct == 50, "without GPU counts the fleet GPU % stays the mean over jobs")
    check(try fleet([(90, "8"), (10, nil)]).gpuUtilPct == weighted.gpuUtilPct,
          "a job without a GPU count weighs as one GPU")
    check(try fleet([(90, "0"), (10, "\"many\"")]).gpuUtilPct == 50,
          "a GPU count of 0 or of another type weighs as one GPU")

    let onHaicore = "\"profile\": \"haicore\", \"scheduler_state\": \"RUNNING\""
    func placed(_ profiles: [String?]) throws -> FleetGlance {
        var json = fixture
        for profile in profiles {
            guard let range = json.range(of: onHaicore) else { break }
            let placement = profile.map { "\"profile\": \"\($0)\", " } ?? ""
            json.replaceSubrange(range, with: "\(placement)\"scheduler_state\":  \"RUNNING\"")
        }
        return FleetGlance(snapshot: try JSONDecoder().decode(BarSnapshot.self, from: Data(json.utf8)))
    }
    check(glance.placement == "haicore" && glance.activeClusters == ["haicore"] && !glance.hasLocalJobs,
          "a single cluster is named: \(glance.placement)")
    let twoClusters = try placed(["haicore", "horeka"])
    check(twoClusters.placement == "2 clusters", "cluster wording: \(twoClusters.placement)")
    check(twoClusters.bubble == "2 active on 2 clusters · 92% GPU · 1.14 kW",
          "pet tooltip counts clusters: \(twoClusters.bubble)")
    let clusterAndLocal = try placed(["haicore", nil])
    check(clusterAndLocal.placement == "1 cluster + local" && clusterAndLocal.activeClusters == ["haicore"],
          "local is not a cluster: \(clusterAndLocal.placement)")
    let localOnly = try placed([nil, nil])
    check(localOnly.placement == "local only" && localOnly.activeClusters.isEmpty && localOnly.hasLocalJobs,
          "local-only wording: \(localOnly.placement)")
    check(localOnly.bubble == "2 active, local only · 92% GPU · 1.14 kW",
          "pet tooltip for local jobs: \(localOnly.bubble)")
    let space = "\u{00A0}"
    check(
        breakingBetweenClauses(twoClusters.bubble)
            == "2\(space)active\(space)on\(space)2\(space)clusters\(space)· 92%\(space)GPU\(space)· "
            + "1.14\(space)kW",
        "a wrapped bubble breaks after a separator, never before it or inside a reading"
    )
    check(breakingBetweenClauses("a b · c d e f", longestKeptClause: 3) == "a\(space)b\(space)· c d e f",
          "a clause too long for one line stays breakable")
    check(formatPower(watts: 12_340) == "12.3 kW" && formatPower(watts: 123_400) == "123 kW",
          "power keeps three significant digits: \(formatPower(watts: 12_340))")

    // Card layout & walltime pressure.
    check(failed.usesFailureLayout && failed.liveActionLine == nil, "a finished failure uses the failure layout")
    check(failed.rerunFile == "/tmp/vllm-eval/train.yaml" && running.rerunFile == nil,
          "only the selected application carries a rerun file")
    check(!liveFailure.usesFailureLayout, "a running job that needs action is not laid out as a failure")
    check(liveFailure.liveActionLine == liveFailure.failureHeadline,
          "a running job's alert line names its first failing service: \(liveFailure.liveActionLine ?? "nil")")
    let walltimeJSON = """
    {"job_id": "80", "display_name": "embed", "project_alias": "embed", "project_root": "/tmp/embed",
     "scheduler_state": "RUNNING", "terminal": false, "attention": "action_required", "freshness": "live",
     "headline": "walltime 93% elapsed (17m remaining)", "reasons": ["walltime 93% elapsed (17m remaining)"],
     "reason_kinds": ["walltime_imminent"], "wall_elapsed_seconds": 13380, "wall_limit_seconds": 14400,
     "observed_nodes": 1, "expected_nodes": 1, "supports_allocation_conclusions": true}
    """
    let walltime = try JSONDecoder().decode(JobCardSnapshot.self, from: Data(walltimeJSON.utf8))
    check(!walltime.usesFailureLayout && walltime.liveActionLine == "walltime 93% elapsed (17m remaining)",
          "without a failed service the alert line is the headline: \(walltime.liveActionLine ?? "nil")")
    check(walltime.walltimePressure == .critical && running.walltimePressure == .normal
        && failed.walltimePressure == nil, "walltime pressure follows the used fraction")
    check(WalltimePressure(fraction: 0.75) == .warning && WalltimePressure(fraction: 0.749) == .normal
        && WalltimePressure(fraction: 0.9) == .critical, "walltime thresholds are 75% and 90%")
    check(!running.usesFailureLayout && running.liveActionLine == nil && degraded.liveActionLine == nil,
          "healthy and degraded jobs carry no alert line")
    check(degraded.degradedDetail == "1/2 nodes reporting: node-02 silent · walltime: 5m left",
          "degraded detail lists up to two further reasons: \(degraded.degradedDetail)")
    let repeated = fixture.replacingOccurrences(
        of: "\"reasons\": [\"1/2 nodes reporting: node-02 silent\", \"walltime: 5m left\"],",
        with: "\"reasons\": [\"1 of 2 nodes reporting telemetry\", \"walltime: 5m left\", \"third\", \"fourth\"],"
    ).replacingOccurrences(
        of: "\"telemetry\": {\"gpu_util_pct\": 64, \"power_w\": 432},",
        with: "\"telemetry\": {\"gpu_util_pct\": 64, \"power_w\": 432, \"telemetry_uptime_pct\": 84},"
    )
    let repeatedJob = try JSONDecoder().decode(BarSnapshot.self, from: Data(repeated.utf8)).jobs[2]
    check(repeatedJob.degradedDetail == "walltime: 5m left · third · telemetry uptime 84%",
          "degraded detail never repeats the headline: \(repeatedJob.degradedDetail)")
    let subHundredUptime = try JSONDecoder().decode(
        BarSnapshot.self,
        from: Data(repeated.replacingOccurrences(
            of: "\"telemetry_uptime_pct\": 84",
            with: "\"telemetry_uptime_pct\": 99.6"
        ).utf8)
    ).jobs[2]
    check(subHundredUptime.degradedDetail == "walltime: 5m left · third · telemetry uptime 99%",
          "99.6% uptime floors to 99% rather than rounding to 100%: \(subHundredUptime.degradedDetail)")
    check(running.reportsGpuTelemetry && degraded.reportsGpuTelemetry && !walltime.reportsGpuTelemetry,
          "a job without any GPU reading is drawn as CPU-only")

    // Insights, per-service GPU shares, and the history time scale.
    let insightful = try JSONDecoder().decode(JobCardSnapshot.self, from: Data(insightJob.utf8))
    let observedTelemetry = insightful.telemetry
    check(observedTelemetry?.gpuCount == 4 && observedTelemetry?.historyIntervalSeconds == 5
        && observedTelemetry?.historyEndUnix == 995 && observedTelemetry?.patternWindowSeconds == 900,
        "GPU count, history spacing and end, and the findings window decode")
    check(observedTelemetry?.cpuUtilHistory == [40, nil, 52], "the CPU history keeps nil gaps")
    let findings = observedTelemetry?.patternFindings ?? []
    check(findings.map(\.id) == ["gpu_imbalance", "from_newer", "periodic_dips", "telemetry_gaps"],
          "a finding without an id is skipped while the others decode: \(findings.map(\.id))")
    check(findings[1].severity == "notice" && findings[1].level == .info,
          "a severity this version does not know is kept and drawn like info")
    check(findings[1].shortSummary.isEmpty && findings[1].summary.isEmpty && findings[1].headline == findings[1].title,
          "a finding's missing texts decode as empty")
    check(insightful.insights.map(\.id) == ["telemetry_gaps", "periodic_dips", "gpu_imbalance", "from_newer"],
          "insights are drawn critical, warn, info, then in snapshot order: \(insightful.insights.map(\.id))")
    check(insightful.insights[0].headline == "Telemetry gaps" && insightful.insights[1].headline == "dips to 45% about every 1m",
          "the insight row shows the short summary, else the title")
    check(insightful.insights[2].heading == "Uneven GPU utilization", "the drawer entry is headed by the title")
    check(insightful.insightWindow == "last 15 min", "insight window: \(insightful.insightWindow ?? "nil")")
    check(insightful.insightWindowShort == "15 min", "short insight window: \(insightful.insightWindowShort ?? "nil")")
    check(insightful.insightsHeading(live: true) == "INSIGHTS · LAST 15 MIN",
          "live insights heading keeps LAST: \(insightful.insightsHeading(live: true))")
    let utc = TimeZone(secondsFromGMT: 0)!
    check(insightful.insightsHeading(live: false, timeZone: utc) == "INSIGHTS · 15 MIN · AS OF 00:16",
          "stale insights heading omits LAST and adds AS OF HH:MM: \(insightful.insightsHeading(live: false, timeZone: utc))")
    let noHistoryEnd = try JSONDecoder().decode(
        JobCardSnapshot.self,
        from: Data(insightJob.replacingOccurrences(of: "\"history_end_unix\": 995,", with: "").utf8)
    )
    check(noHistoryEnd.insightsHeading(live: false, fallbackTimestampUnix: 50_520, timeZone: TimeZone(secondsFromGMT: 3600)!)
        == "INSIGHTS · 15 MIN · AS OF 15:02",
        "stale insights heading falls back to snapshot timestamp when history_end_unix/observed_at_unix absent")
    check(insightful.insightAccessibilityValue == "Telemetry is missing for 1m 53s of the last 15m, and 3 more",
          "assistive technology reads the first summary in full: \(insightful.insightAccessibilityValue ?? "nil")")
    func withFindings(_ findings: String) throws -> JobCardSnapshot {
        try JSONDecoder().decode(JobCardSnapshot.self, from: Data(insightJob.replacingOccurrences(
            of: "\"pattern_findings\": [", with: "\"pattern_findings\": [\(findings)], \"replaced\": ["
        ).utf8))
    }
    let singleFinding = try withFindings(
        "{\"id\": \"only\", \"severity\": \"critical\", \"title\": \"Only\", \"short_summary\": \"short\", "
            + "\"summary\": \"The whole sentence.\"}"
    )
    check(singleFinding.insights.count == 1 && singleFinding.insightAccessibilityValue == "The whole sentence.",
          "a single finding is read without a count: \(singleFinding.insightAccessibilityValue ?? "nil")")
    let titleOnly = try withFindings("{\"id\": \"only\", \"severity\": \"info\", \"title\": \"Only a title\"}")
    check(titleOnly.insightAccessibilityValue == "Only a title", "a finding without a summary is read by its headline")
    let insightFleet = FleetGlance(snapshot: try JSONDecoder().decode(
        BarSnapshot.self,
        from: Data(minimal.replacingOccurrences(of: "\"jobs\": []", with: "\"jobs\": [\(insightJob)]").utf8)
    ))
    check(insightFleet.activeJobs == 1 && insightFleet.alerts == 0 && insightFleet.degradedJobs == 0,
          "a critical finding is no alert: the fleet glance counts none")
    check(insightful.sparklineSlots == 180, "5 s slots: \(insightful.sparklineSlots ?? 0) make 15 minutes")
    check(!insightful.showsCpuTelemetry && insightful.utilizationHistory == [88, 45, nil, 93],
          "a GPU job's sparkline is fed from the GPU history")

    let shares = insightful.serviceRows
    check(shares[0].gpuUtilPct == 98 && shares[0].gpuCount == 2 && shares[1].gpuUtilPct == 86.4,
          "per-service GPU shares decode")
    check(shares[0].gpuCountLabel == "2 GPUs" && shares[1].gpuCountLabel == "1 GPU" && shares[2].gpuCountLabel == nil,
          "GPU count wording")
    check(shares[0].gpuShareHelp == "GPU utilization attributed to this service · 2 GPUs"
        && shares[2].gpuShareHelp == "GPU utilization attributed to this service",
        "GPU meter tooltip: \(shares[0].gpuShareHelp)")
    check(shares[2].waitingOn == ["trainer-head", "trainer-worker"] && shares[2].isWaitingOnDependencies,
          "unmet dependencies decode")
    check(shares[2].waitingLabel == "waiting for trainer-head" && shares[2].waitingMoreLabel == "+1"
        && shares[2].waitingHelp == "waiting for trainer-head, trainer-worker",
        "waiting wording: \(shares[2].waitingLabel ?? "nil") \(shares[2].waitingMoreLabel ?? "nil")")
    check(!shares[1].isWaitingOnDependencies && shares[1].waitingLabel == nil && shares[1].waitingMoreLabel == nil,
          "a running service is never drawn as waiting")
    check(shares[0].waitingOn.isEmpty && shares[0].waitingLabel == nil, "no unmet dependencies, no waiting text")
    let singleWait = try JSONDecoder().decode(
        ServiceBrief.self,
        from: Data("{\"name\": \"api\", \"status\": \"starting\", \"waiting_on\": [\"redis-cache\"]}".utf8)
    )
    check(singleWait.waitingLabel == "waiting for redis-cache" && singleWait.waitingMoreLabel == nil,
          "a single unmet dependency carries no count")

    let finished = try JSONDecoder().decode(
        JobCardSnapshot.self,
        from: Data(insightJob.replacingOccurrences(of: "\"terminal\": false", with: "\"terminal\": true").utf8)
    )
    check(finished.terminal && finished.telemetry?.patternFindings.count == 4 && finished.insights.isEmpty
        && finished.insightAccessibilityValue == nil, "a finished job shows no insights")

    let before = running.telemetry
    check(before?.gpuCount == nil && before?.historyIntervalSeconds == nil && before?.historyEndUnix == nil
        && before?.cpuUtilHistory.isEmpty == true && before?.patternFindings.isEmpty == true
        && before?.patternWindowSeconds == nil, "telemetry of an older hpc-compose decodes with the defaults")
    check(running.insights.isEmpty && running.insightWindow == nil && running.insightAccessibilityValue == nil
        && running.sparklineSlots == nil, "no findings and no slot spacing: no insight row, no time scale")
    check(running.serviceRows.allSatisfy { $0.gpuUtilPct == nil && $0.gpuCount == nil && $0.waitingOn.isEmpty },
          "services of an older hpc-compose decode with the defaults")
    check(running.utilizationHistory == [88, 90, nil, 93] && failed.utilizationHistory.isEmpty,
          "the sparkline history is unchanged without the newer fields")

    let mistyped = insightJob
        .replacingOccurrences(of: "\"gpu_count\": 4", with: "\"gpu_count\": \"four\"")
        .replacingOccurrences(of: "\"history_interval_seconds\": 5", with: "\"history_interval_seconds\": -5")
        .replacingOccurrences(of: "\"history_end_unix\": 995", with: "\"history_end_unix\": 9.5")
        .replacingOccurrences(of: "\"cpu_util_history\": [40, null, 52]", with: "\"cpu_util_history\": \"busy\"")
        .replacingOccurrences(of: "\"pattern_window_seconds\": 900", with: "\"pattern_window_seconds\": 0")
        .replacingOccurrences(of: "\"pattern_findings\": [", with: "\"pattern_findings\": {\"all\": [")
        .replacingOccurrences(of: "of the last 15m.\"}\n    ],", with: "of the last 15m.\"}\n    ]},")
        .replacingOccurrences(of: "\"gpu_util_pct\": 98, \"gpu_count\": 2", with: "\"gpu_util_pct\": \"high\", \"gpu_count\": 0")
        .replacingOccurrences(of: "\"gpu_util_pct\": 86.4, \"gpu_count\": 1", with: "\"gpu_util_pct\": 250, \"gpu_count\": -1")
        .replacingOccurrences(of: "\"waiting_on\": [\"trainer-head\", \"trainer-worker\"]", with: "\"waiting_on\": \"trainer-head\"")
    let tolerated = try JSONDecoder().decode(JobCardSnapshot.self, from: Data(mistyped.utf8))
    let odd = tolerated.telemetry
    check(odd?.gpuUtilPct == 92 && odd?.gpuCount == nil && odd?.historyIntervalSeconds == nil
        && odd?.historyEndUnix == nil && odd?.cpuUtilHistory.isEmpty == true
        && odd?.patternFindings.isEmpty == true && odd?.patternWindowSeconds == nil,
        "values of another type or out of range decode as absent and never hide the job")
    check(tolerated.serviceRows.count == 3 && tolerated.serviceRows[0].gpuUtilPct == nil
        && tolerated.serviceRows[0].gpuCount == nil && tolerated.serviceRows[1].gpuUtilPct == 100
        && tolerated.serviceRows[1].gpuCount == nil && tolerated.serviceRows[2].waitingOn.isEmpty,
        "service values of another type decode as absent; a share above 100 % is capped")
    check(tolerated.insights.isEmpty && tolerated.sparklineSlots == nil && tolerated.insightWindow == nil,
          "nothing is drawn from values this version cannot read")

    // A CPU-only job draws its CPU history in the sparkline slot.
    func cpuOnly(_ telemetry: String) throws -> JobCardSnapshot {
        try JSONDecoder().decode(
            JobCardSnapshot.self,
            from: Data(walltimeJSON.replacingOccurrences(
                of: "\"observed_nodes\": 1,", with: "\"telemetry\": \(telemetry), \"observed_nodes\": 1,"
            ).utf8)
        )
    }
    let aligner = try cpuOnly("{\"cpu_util_pct\": 87, \"cpu_util_history\": [80, null, 85], \"history_interval_seconds\": 10}")
    check(aligner.showsCpuTelemetry && !aligner.reportsGpuTelemetry && aligner.utilizationHistory == [80, nil, 85],
          "a CPU-only job's sparkline is fed from the CPU history")
    check(aligner.sparklineSlots == 90, "10 s CPU slots: \(aligner.sparklineSlots ?? 0) make 15 minutes")
    let alignerBefore = try cpuOnly("{\"cpu_util_pct\": 87}")
    check(alignerBefore.showsCpuTelemetry && alignerBefore.utilizationHistory.isEmpty && alignerBefore.sparklineSlots == nil,
          "without a CPU history a CPU-only job draws no sparkline")
    check(!walltime.showsCpuTelemetry && walltime.utilizationHistory.isEmpty, "no telemetry, no CPU reading")
    let gpuWithCpuHistory = try cpuOnly("{\"gpu_util_pct\": 70, \"gpu_util_history\": [70], \"cpu_util_history\": [20]}")
    check(!gpuWithCpuHistory.showsCpuTelemetry && gpuWithCpuHistory.utilizationHistory == [70],
          "a GPU job never draws its CPU history")

    // The sparkline spans the same 15 minutes on every card.
    check(utilizationHistorySlots == 30, "history slots match GPU_UTIL_HISTORY_MAX")
    check(alignedToHistorySlots([1, nil, 3], slots: 5) == [nil, nil, 1, nil, 3], "a short history is right-aligned")
    check(alignedToHistorySlots([1, 2, 3, 4], slots: 3) == [2, 3, 4], "a long history keeps its newest samples")
    check(alignedToHistorySlots([]).count == 30 && alignedToHistorySlots(Array(repeating: 7, count: 40)).count == 30,
          "every sparkline has the same number of slots")
    check(formatInsightWindow(900) == "15 min" && formatInsightWindow(180) == "3 min", "insight window in minutes")
    check(formatInsightWindow(20) == "1 min" && formatInsightWindow(89) == "1 min" && formatInsightWindow(90) == "2 min",
          "insight window rounds to whole minutes, never to zero: \(formatInsightWindow(89))")
    check(formatInsightWindow(3570) == "1h" && formatInsightWindow(3600) == "1h"
        && formatInsightWindow(3660) == "1h 01m" && formatInsightWindow(5400) == "1h 30m"
        && formatInsightWindow(7200) == "2h",
        "insight window drops zero minutes on whole hours: \(formatInsightWindow(3600)) / \(formatInsightWindow(5400))")
    check(formatInsightWindow(UInt64.max).hasSuffix("h"), "an absurd insight window does not overflow")

    // A job that is not observed live says when it was last seen.
    check(formatObservedAtTime(990, timeZone: TimeZone(secondsFromGMT: 0)!) == "00:16",
          "observed-at wall clock: \(formatObservedAtTime(990, timeZone: TimeZone(secondsFromGMT: 0)!))")
    check(formatObservedAt(990, timeZone: TimeZone(secondsFromGMT: 0)!) == "as of 00:16",
          "observed-at caption: \(formatObservedAt(990, timeZone: TimeZone(secondsFromGMT: 0)!))")
    check(formatObservedAt(50_520, timeZone: TimeZone(secondsFromGMT: 3600)!) == "as of 15:02",
          "observed-at caption uses the given time zone and a 24-hour clock")

    // Sign-in state: the header summary and the banner of each cluster (using time-aware methods).
    check(snap.signInSummary(nowUnix: 1010) == "Sign-in needed · 1 of 2 clusters live",
          "sign-in summary: \(snap.signInSummary(nowUnix: 1010))")
    let idleClusterOffline = try JSONDecoder().decode(
        BarSnapshot.self,
        from: Data(fixture.replacingOccurrences(of: "\"freshness\": \"auth_required\"", with: "\"freshness\": \"offline\"").utf8)
    )
    check(!snap.everySessionLive(nowUnix: 1010)
        && !idleClusterOffline.everySessionLive(nowUnix: 1010)
        && old.everySessionLive(nowUnix: 1010),
        "the header shows the live dot only while every cluster session is live")
    check(idleClusterOffline.effectiveFreshness(nowUnix: 1010) == .live
        && idleClusterOffline.liveSessionSummary(nowUnix: 1010) == "1 of 2 clusters live",
        "a cluster without running jobs can be offline while the fleet counts as live")
    let needsSignIn = snap.sessions[1]
    check(needsSignIn.signInTitle == "haicore · sign-in needed", "banner title: \(needsSignIn.signInTitle)")
    check(needsSignIn.signInDetail(affectedJobs: 2) == "2 jobs not updating · Slurm mail configured"
        && needsSignIn.signInDetail(affectedJobs: 1) == "1 job not updating · Slurm mail configured",
        "account detail counts the stuck jobs and states that Slurm mail is configured")
    check(snap.sessions[0].signInDetail(affectedJobs: 2) == "2 jobs not updating",
          "Slurm mail is only named when configured")
    check(needsSignIn.signInDetail(affectedJobs: 0) == "no running jobs affected", "banner detail without jobs")
    let polledThroughLogin2 = fixture.replacingOccurrences(
        of: "\"project_root\": \"/tmp/finetune\",",
        with: "\"project_root\": \"/tmp/finetune\", \"remote\": \"login2.haicore.example\","
    )
    let remoteSnap = try JSONDecoder().decode(BarSnapshot.self, from: Data(polledThroughLogin2.utf8))
    check(remoteSnap.activeJobs(on: remoteSnap.sessions[1]) == 1 && remoteSnap.activeJobs(on: remoteSnap.sessions[0]) == 0,
          "running jobs are counted per profile and login host")
    let remoteOnlySessionJSON = minimal
        .replacingOccurrences(
            of: "\"jobs\": []",
            with: """
            "jobs": [
              {"job_id": "99", "display_name": "train", "project_alias": "myproj",
               "project_root": "/tmp/myproj", "remote": "user@login.cluster.example",
               "scheduler_state": "RUNNING", "terminal": false, "attention": "healthy",
               "freshness": "auth_required", "headline": "ok",
               "observed_nodes": 1, "expected_nodes": 1, "supports_allocation_conclusions": true}
            ]
            """
        )
        .replacingOccurrences(
            of: "\"sessions\": []",
            with: """
            "sessions": [
              {"profile": "user@login.cluster.example", "login_host": "user@login.cluster.example",
               "freshness": "auth_required", "notify_email_configured": false}
            ]
            """
        )
    let remoteOnlySnap = try JSONDecoder().decode(BarSnapshot.self, from: Data(remoteOnlySessionJSON.utf8))
    check(remoteOnlySnap.sessions[0].effectiveSettingsProfile == nil
        && remoteOnlySnap.activeJobs(on: remoteOnlySnap.sessions[0]) == 1,
        "profile-less remote session omits --profile and still counts its active jobs")

    let fourSessionsJSON = minimal.replacingOccurrences(
        of: "\"sessions\": []",
        with: """
        "sessions": [
          {"profile": "live-a", "login_host": "a.example", "freshness": "live", "notify_email_configured": false},
          {"profile": "stale-b", "login_host": "b.example", "freshness": "stale", "notify_email_configured": false},
          {"profile": "live-c", "login_host": "c.example", "freshness": "live", "notify_email_configured": false},
          {"profile": "auth-d", "login_host": "d.example", "freshness": "auth_required", "notify_email_configured": true}
        ]
        """
    )
    let fourSessions = try JSONDecoder().decode(BarSnapshot.self, from: Data(fourSessionsJSON.utf8))
    check(
        fourSessions.prioritizedSessions(nowUnix: 1010).map(\.profile) == ["auth-d", "stale-b", "live-a", "live-c"],
        "4th auth_required session sorts first, then stale/offline, then live stably: \(fourSessions.prioritizedSessions(nowUnix: 1010).map(\.profile))"
    )
    let multiAuthJSON = fourSessionsJSON.replacingOccurrences(
        of: "\"fleet_freshness\": \"live\"",
        with: "\"fleet_freshness\": \"auth_required\""
    )
    let multiAuth = try JSONDecoder().decode(BarSnapshot.self, from: Data(multiAuthJSON.utf8))
    check(multiAuth.effectiveItemFreshness(.live, nowUnix: 1010) == .live
        && multiAuth.effectiveItemFreshness(.live, nowUnix: 1200) == .stale,
        "fresh partial-auth snapshot keeps live clusters live while dead poller flips them stale")
    check(multiAuth.freshnessLabel(.authRequired, nowUnix: 1010) == "Sign-in needed · 2 of 4 clusters live"
        && multiAuth.freshnessLabel(.authRequired, nowUnix: 1200) == "Sign-in needed · 0 of 4 clusters live",
        "header sign-in summary stays aligned with effectiveItemFreshness when poller stalls: \(multiAuth.freshnessLabel(.authRequired, nowUnix: 1200))")

    // Service tree: dependencies first, deepest dependency as parent.
    let chain = serviceDependencyOrder(failed.serviceRows)
    check(chain.map(\.service.name) == ["redis-cache", "vllm-server", "lm-eval-client"], "chain order")
    check(chain.map(\.depth) == [0, 1, 2], "chain depths")
    check(chain[1].dependenciesSettled && !chain[2].dependenciesSettled, "edge settledness follows dependencies")
    func service(_ name: String, _ deps: [String]) throws -> ServiceBrief {
        let json = "{\"name\": \"\(name)\", \"status\": \"running\", \"depends_on\": \(deps)}"
        return try JSONDecoder().decode(ServiceBrief.self, from: Data(json.utf8))
    }
    let fanOut = serviceDependencyOrder([
        try service("a", []), try service("b", ["a"]), try service("c", ["a"]), try service("d", ["b", "c"]),
        try service("x", ["y"]), try service("y", ["x"]),
    ])
    check(Array(fanOut.map(\.service.name).prefix(4)) == ["a", "b", "d", "c"], "tree order: \(fanOut.map(\.service.name))")
    check(Array(fanOut.map(\.depth).prefix(4)) == [0, 1, 2, 1], "tree depths: \(fanOut.map(\.depth))")
    check(Set(fanOut.dropFirst(4).map(\.service.name)) == ["x", "y"] && fanOut.count == 6,
          "services in a dependency cycle appear exactly once")
    let waitingWorker = try JSONDecoder().decode(
        ServiceBrief.self,
        from: Data("{\"name\": \"worker\", \"status\": \"pending\", \"depends_on\": [\"head\"], \"waiting_on\": [\"head\"]}".utf8)
    )
    let waitingTree = serviceDependencyOrder([try service("head", []), waitingWorker])
    check(waitingTree.map(\.service.name) == ["head", "worker"] && !waitingTree[1].dependenciesSettled,
          "a dependency the service still waits on is not settled, even while it runs")
    let unknownExit = try JSONDecoder().decode(
        ServiceBrief.self, from: Data("{\"name\": \"prep\", \"status\": \"exited\"}".utf8)
    )
    check(unknownExit.exitedWithUnknownCode && !unknownExit.isSettled,
          "an exit without a recorded code is neither a success nor settled")
}
