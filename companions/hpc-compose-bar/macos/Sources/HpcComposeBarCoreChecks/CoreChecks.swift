import Foundation
import HpcComposeBarCore

/// Snapshot shaped like `hpc-compose-bar poll --demo`: a failed job with a
/// post-mortem (collateral row first), a running job with a telemetry gap,
/// a degraded job with silent nodes, two sessions of one profile on different
/// login hosts, job transitions (failed, recovered, and a kind from a newer
/// version), and session transitions (a sign-in and a kind from a newer
/// version).
let fixture = """
{
  "schema_version": 1,
  "generated_at_unix": 1000,
  "poll_interval_seconds": 30,
  "worst_attention": "action_required",
  "fleet_freshness": "live",
  "counts": {"action_required": 1, "degraded": 1, "progressing": 0, "healthy": 1,
             "completed_unseen": 0, "auth_required_clusters": 1},
  "jobs": [
    {
      "job_id": "4242137", "display_name": "vllm-qwen25-72b-tp4", "project_alias": "vllm-eval",
      "project_root": "/tmp/vllm-eval", "profile": "haicore", "scheduler_state": "OUT_OF_MEMORY",
      "rerun_file": "/tmp/vllm-eval/train.yaml",
      "terminal": true, "attention": "action_required", "freshness": "live",
      "headline": "vllm-server failed · exit 137 (SIGKILL) on node-01",
      "reasons": ["vllm-server exit 137 on node-01"], "reason_kinds": ["service_failed"],
      "observed_at_unix": 990,
      "observed_nodes": 2, "expected_nodes": 2, "supports_allocation_conclusions": true,
      "post_mortem": {
        "outcome": "OUT_OF_MEMORY · exit 137 (SIGKILL) · sacct", "exit_code": 137,
        "likely_cause": "MaxRSS 498/500 GiB", "fix": "hpc-compose stats --job-id 4242137 --accounting",
        "timeline": [
          {"seq": 18, "ts_unix": 925, "service": "lm-eval-client", "exit_code": 143,
           "stop_reason": "cleanup", "node": "node-02", "collateral": true},
          {"seq": 17, "ts_unix": 924, "service": "vllm-server", "exit_code": 137,
           "node": "node-01", "collateral": false}
        ]
      },
      "services": [
        {"name": "redis-cache", "status": "ready", "ready": true, "readiness_label": "tcp:6379", "node": "node-01"},
        {"name": "vllm-server", "status": "failed", "readiness_label": "http:8000", "node": "node-01",
         "depends_on": ["redis-cache"], "exit_code": 137},
        {"name": "lm-eval-client", "status": "stopped", "node": "node-02", "depends_on": ["vllm-server"],
         "exit_code": 143, "completes_job": true}
      ]
    },
    {
      "job_id": "4242155", "display_name": "llama3-70b-finetune-2n", "project_alias": "finetune",
      "project_root": "/tmp/finetune", "profile": "haicore", "scheduler_state": "RUNNING",
      "terminal": false, "attention": "healthy", "freshness": "live", "headline": "all 3 services healthy",
      "active_phase": "train", "wall_elapsed_seconds": 5520, "wall_limit_seconds": 14400, "gpu_util_pct": 92,
      "observed_nodes": 2, "expected_nodes": 2, "supports_allocation_conclusions": true,
      "telemetry": {"gpu_util_pct": 92, "vram_used_gib": 68.4, "vram_total_gib": 80, "power_w": 1140,
                    "power_limit_w": 1400, "cpu_util_pct": 48, "gpu_util_history": [88, 90, null, 93],
                    "telemetry_uptime_pct": 100},
      "services": [
        {"name": "weight-stage", "status": "exited", "ready": true, "node": "node-01", "exit_code": 0},
        {"name": "trainer-head", "status": "ready", "ready": true, "readiness_label": "tcp:29500",
         "node": "node-01", "depends_on": ["weight-stage"], "completes_job": true},
        {"name": "trainer-worker", "status": "running", "ready": true, "node": "node-02",
         "depends_on": ["trainer-head"], "restarts": 2}
      ]
    },
    {
      "job_id": "4242140", "display_name": "triton-resnet50-2node", "project_alias": "triton-bench",
      "project_root": "/tmp/triton", "profile": "haicore", "scheduler_state": "RUNNING",
      "terminal": false, "attention": "degraded", "freshness": "live",
      "headline": "1 of 2 nodes reporting telemetry",
      "reasons": ["1/2 nodes reporting: node-02 silent", "walltime: 5m left"],
      "reason_kinds": ["", "walltime_low"],
      "observed_nodes": 1, "expected_nodes": 2, "supports_allocation_conclusions": false,
      "telemetry": {"gpu_util_pct": 64, "power_w": 432},
      "services": [
        {"name": "bench-driver", "status": "starting", "readiness_label": "sleep:5s", "node": "node-02"}
      ]
    }
  ],
  "sessions": [
    {"profile": "haicore", "login_host": "login1.haicore.example", "freshness": "live",
     "deadline_unix": 1600, "deadline_basis": "while_jobs_active", "notify_email_configured": false},
    {"profile": "haicore", "login_host": "login2.haicore.example", "freshness": "auth_required",
     "notify_email_configured": true, "note": "Not signed in: no SSH session is open (nothing was sent)"}
  ],
  "transitions": [
    {"job_id": "4242140", "display_name": "triton-resnet50-2node", "profile": "haicore", "kind": "exploded",
     "summary": "a kind added by a newer hpc-compose-bar", "at_unix": 960, "urgent": false},
    {"job_id": "4242155", "display_name": "llama3-70b-finetune-2n", "profile": "haicore", "kind": "recovered",
     "summary": "back to normal · all 3 services healthy", "at_unix": 950, "urgent": false},
    {"job_id": "4242137", "display_name": "vllm-qwen25-72b-tp4", "profile": "haicore", "kind": "failed",
     "summary": "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01", "at_unix": 940, "urgent": true}
  ],
  "session_transitions": [
    {"profile": "haicore", "login_host": "login1.haicore.example", "kind": "rotated",
     "summary": "a kind added by a newer hpc-compose-bar", "at_unix": 980, "affected_jobs": 0},
    {"profile": "haicore", "login_host": "login2.haicore.example", "kind": "sign_in_required",
     "summary": "sign-in needed · 1 job not updating · Slurm mail still active", "at_unix": 970,
     "affected_jobs": 1}
  ]
}
"""

/// A running job whose service crashed: hpc-compose emits no `failure` brief
/// for it, so the post-mortem is built from `attention.first_failure`.
let liveFailureJob = """
{
  "job_id": "79", "display_name": "server", "project_alias": "serve", "project_root": "/tmp/serve",
  "scheduler_state": "RUNNING", "terminal": false, "attention": "action_required", "freshness": "live",
  "headline": "server failed", "observed_nodes": 1, "expected_nodes": 1,
  "supports_allocation_conclusions": true,
  "post_mortem": {
    "outcome": "service failed · job still running", "exit_code": 137,
    "timeline": [{"seq": 0, "ts_unix": 1800, "service": "server", "exit_code": 137, "node": "gpu-n007",
                  "collateral": false}]
  }
}
"""

/// A running job as a newer `hpc-compose` reports it: a GPU count, the spacing
/// and end of the history slots, a CPU history, pattern findings in snapshot
/// order (one of a severity this version does not know, one without an id),
/// their window, per-service GPU shares, and a service waiting on two
/// dependencies.
let insightJob = """
{
  "job_id": "4242155", "display_name": "llama3-70b-finetune-2n", "project_alias": "finetune",
  "project_root": "/tmp/finetune", "profile": "haicore", "scheduler_state": "RUNNING",
  "terminal": false, "attention": "healthy", "freshness": "live", "headline": "all 3 services healthy",
  "observed_nodes": 2, "expected_nodes": 2, "supports_allocation_conclusions": true,
  "telemetry": {
    "gpu_util_pct": 92, "cpu_util_pct": 48, "gpu_util_history": [88, 45, null, 93],
    "gpu_count": 4, "history_interval_seconds": 5, "history_end_unix": 995,
    "cpu_util_history": [40, null, 52],
    "pattern_findings": [
      {"id": "gpu_imbalance", "severity": "info", "title": "Uneven GPU utilization",
       "short_summary": "node-02 GPU 2 runs 30 pp below median", "summary": "One GPU lags the others."},
      {"id": "from_newer", "severity": "notice", "title": "A kind from a newer hpc-compose"},
      {"severity": "warn", "title": "a finding without an id"},
      {"id": "periodic_dips", "severity": "warn", "title": "Periodic GPU utilization dips",
       "short_summary": "dips to 45% about every 1m",
       "summary": "GPU utilization swings between 45% and 95% about every 60s."},
      {"id": "telemetry_gaps", "severity": "critical", "title": "Telemetry gaps", "short_summary": "",
       "summary": "Telemetry is missing for 1m 53s of the last 15m."}
    ],
    "pattern_window_seconds": 900
  },
  "services": [
    {"name": "trainer-head", "status": "ready", "ready": true, "node": "node-01",
     "gpu_util_pct": 98, "gpu_count": 2},
    {"name": "trainer-worker", "status": "running", "ready": true, "node": "node-02",
     "depends_on": ["trainer-head"], "gpu_util_pct": 86.4, "gpu_count": 1, "waiting_on": ["trainer-head"]},
    {"name": "eval-client", "status": "pending", "depends_on": ["trainer-head", "trainer-worker"],
     "waiting_on": ["trainer-head", "trainer-worker"]}
  ]
}
"""

@MainActor
func check(
    _ cond: Bool,
    _ msg: @autoclosure () -> String,
    file: StaticString = #filePath,
    line: UInt = #line
) {
    guard !cond else { return }
    let text = msg()
    if let onFailure = CoreCheckSuite.onFailure {
        onFailure(text, file, line)
    } else {
        fputs("FAIL: \(text)\n", stderr)
        exit(1)
    }
}

/// Shared regression check suite executed by both `HpcComposeBarTests`
/// (reporting every assertion via `XCTest`) and `hpc-compose-bar-selftest`.
public enum CoreCheckSuite {
    /// Custom failure handler installed by `XCTest` suites. When `nil`,
    /// failures print to stderr and exit with status 1 (CLI selftest mode).
    @MainActor
    public static var onFailure: ((String, StaticString, UInt) -> Void)?

    /// Verifies a CLI-produced local-job snapshot JSON fixture on disk,
    /// including Rust-computed presentation fields and local `watch_paths`.
    @MainActor
    public static func verifySnapshotFixture(atPath path: String) throws {
        let data = try Data(contentsOf: URL(fileURLWithPath: path))
        let snapshot = try JSONDecoder().decode(BarSnapshot.self, from: data)
        if snapshot.demo {
            check(!snapshot.jobs.isEmpty, "demo snapshot lists example jobs")
            check(snapshot.petState == .alert, "demo snapshot serializes pet_state=alert")
            check(
                snapshot.jobs[0].clusterLabel == "haicore on haicore.example",
                "demo snapshot serializes cluster_label"
            )
            check(
                snapshot.jobs[0].failureHeadline == "Out of memory: vllm-server was killed on node-01 (exit 137)",
                "demo snapshot serializes failure_headline: \(snapshot.jobs[0].failureHeadline)"
            )
            check(
                snapshot.jobs[0].postMortem?.nextCommand?.contains("hpc-compose stats") == true,
                "demo snapshot serializes validated post_mortem.next_command"
            )
            check(
                snapshot.sessions.first(where: { $0.freshness == .authRequired })?.signInDetail
                    == "2 jobs not updating · Slurm mail configured",
                "demo snapshot serializes session sign_in_detail"
            )
            return
        }
        check(snapshot.jobs.count == 1, "one local job in the CLI fixture")
        let job = snapshot.jobs[0]
        check(job.id == "|/local-1730000000-26501" && job.terminal, "local job identity and completion")
        check(job.rerunFile?.hasSuffix("/train.yaml") == true, "tracked rerun file")
        check(job.clusterLabel == "local", "local job serializes cluster_label=local")
        check(snapshot.petState == .celebrating, "completed unseen local job serializes pet_state=celebrating")
        let watchPaths = snapshot.projects.first?.watchPaths ?? []
        check(
            watchPaths.count == 2
                && watchPaths[0].hasSuffix("/.hpc-compose")
                && watchPaths[1].hasSuffix("/.hpc-compose/jobs"),
            "local project serializes resolved watch_paths from context --format json: \(watchPaths)"
        )
    }

    /// Verifies every Swift enum in `Models.swift` matches the checked-in
    /// `schema/bar-snapshot.schema.json` `$defs` enum lists 1:1.
    @MainActor
    public static func verifySnapshotSchema(atPath path: String) throws {
        let data = try Data(contentsOf: URL(fileURLWithPath: path))
        let root = try JSONSerialization.jsonObject(with: data) as? [String: Any]
        guard let defs = root?["$defs"] as? [String: Any] else {
            check(false, "bar-snapshot.schema.json missing $defs object")
            return
        }
        let enumChecks: [(String, [String])] = [
            ("VisualAttention", VisualAttention.allCases.map(\.rawValue)),
            ("Freshness", Freshness.allCases.map(\.rawValue)),
            ("PetState", PetState.allCases.map(\.rawValue)),
            ("TransitionKind", TransitionKind.allCases.map(\.rawValue)),
            ("SessionTransitionKind", SessionTransitionKind.allCases.map(\.rawValue)),
            ("MonitoringState", MonitoringState.allCases.map(\.rawValue)),
            ("ProjectPollState", ProjectPollState.allCases.map(\.rawValue)),
        ]
        for (name, swiftValues) in enumChecks {
            let defObj = defs[name] as? [String: Any]
            let schemaValues = defObj?["enum"] as? [String] ?? []
            check(
                swiftValues == schemaValues,
                "Swift \(name) cases \(swiftValues) != bar-snapshot.schema.json $defs.\(name) \(schemaValues)"
            )
        }
    }

    /// Verifies a CLI-produced `hpc-compose-bar config --json` file decodes cleanly.
    @MainActor
    public static func verifyEffectiveConfigJSON(atPath path: String) throws {
        let text = try String(contentsOfFile: path, encoding: .utf8)
        let config = try EffectiveConfig.decodeJSON(text)
        check(config.schemaVersion == 1, "config --json schema_version == 1")
        check(!(config.hpcComposeBin ?? "").isEmpty, "config --json includes hpc_compose_bin")
        check((config.pollIntervalSeconds ?? 0) > 0, "config --json includes poll_interval_seconds")
    }

    /// Runs the view-model logic and `schema/design-tokens.json` parity checks.
    @MainActor
    public static func runViewModelAndTokenChecks(designTokensPath: String?) throws {
        try viewModelAndTokenChecks(designTokensPath: designTokensPath)
    }

    /// Runs formatting, snapshot decoding, icon pixel rendering, pet state,
    /// and presentation checks, returning the number of rendered base icons.
    @MainActor
    @discardableResult
    public static func runCoreAndPresentationChecks() throws -> Int {
        runFormattingChecks()
        let (minimal, snap, old) = try runBaseSnapshotChecks()
        try runBannerAndTelemetryChecks(minimal: minimal, snap: snap, old: old)
        try presentationChecks(minimal: minimal, failed: snap.jobs[0], running: snap.jobs[1], sessions: snap.sessions)
        return try runIconAndPetChecks()
    }
}

@MainActor
private func runFormattingChecks() {
    let ell = middleEllipsis("llama-eval-long-experiment-seed-42", maxChars: 18)
    check(ell.contains("…") && ell.hasSuffix("seed-42"), "middleEllipsis preserves tail: \(ell)")
    check(middleEllipsis("4242137", maxChars: 18) == "4242137", "short job ID untouched")
    check(formatSessionCountdown(remainingSeconds: 8040) == "2h 14m", "countdown hours/mins")
    check(formatSessionCountdown(remainingSeconds: 102) == "1:42", "countdown mm:ss under 2m")
    check(formatExitStatus(137) == "exit 137 (SIGKILL)", "exit 137 decodes SIGKILL")
    check(formatExitStatus(143) == "exit 143 (SIGTERM)", "exit 143 decodes SIGTERM")
    check(formatExitStatus(1) == "exit 1", "plain exit codes stay plain")
    check(exitCodeWithSignal(137) == "137 (SIGKILL)" && exitCodeWithSignal(1) == "1", "exit code with signal")
    check(formatDuration(0) == "0s", "duration zero")
    check(formatDuration(45) == "45s", "duration seconds")
    check(formatDuration(60) == "1m", "duration exact minute: \(formatDuration(60))")
    check(formatDuration(365) == "6m 05s", "duration pads minor seconds: \(formatDuration(365))")
    check(formatDuration(372) == "6m 12s", "duration minutes: \(formatDuration(372))")
    check(formatDuration(5520) == "1h 32m", "duration hours: \(formatDuration(5520))")
    check(formatDuration(14400) == "4h", "duration drops zero minutes on whole hours: \(formatDuration(14400))")
    check(formatDuration(86400) == "1d", "duration exact day: \(formatDuration(86400))")
    check(formatDuration(183_600) == "2d 03h", "duration days/hours: \(formatDuration(183_600))")
    check(formatDuration(172_859) == "2d", "duration drops minutes from one day on: \(formatDuration(172_859))")
    check(formatTelemetryUptimePct(100.0) == "100%", "100% uptime stays 100%")
    check(formatTelemetryUptimePct(99.6) == "99%" && formatTelemetryUptimePct(99.9) == "99%",
          "sub-100% uptime floors instead of rounding to 100%: \(formatTelemetryUptimePct(99.6))")
    check(formatTelemetryUptimePct(84.0) == "84%" && formatTelemetryUptimePct(-5.0) == "0%", "uptime bounds")
    check(formatPower(watts: 1140) == "1.14 kW", "power in kW: \(formatPower(watts: 1140))")
    check(formatPower(watts: 432) == "432 W", "power in W")
    check(formatGiB(used: 68.4, total: 80) == "68.4/80 GiB", "VRAM: \(formatGiB(used: 68.4, total: 80))")
    check(formatGiB(used: 9.6, total: nil) == "9.6 GiB", "VRAM without total")
    check(formatGiBValue(used: 623.4375, total: 640) == "623.4/640", "VRAM cell: \(formatGiBValue(used: 623.4375, total: 640))")
    check(formatGiBValue(used: 19.2, total: 159.3) == "19.2/159.3", "VRAM cell, uneven total")
    check(formatGiBValue(used: 1234.4, total: 1280) == "1234/1280", "VRAM cell, four-digit total")
    check(formatGiBValue(used: 9.6, total: nil) == "9.6", "VRAM cell without total")
}

@MainActor
private func runBaseSnapshotChecks() throws -> (minimal: String, snap: BarSnapshot, old: BarSnapshot) {
    // Older snapshots without the additive fields still decode.
    let minimal = """
    {"schema_version": 1, "generated_at_unix": 1000, "poll_interval_seconds": 30,
     "worst_attention": "degraded", "fleet_freshness": "live",
     "counts": {"action_required": 0, "degraded": 1, "progressing": 0, "healthy": 0,
                "completed_unseen": 0, "auth_required_clusters": 0},
     "jobs": [], "sessions": []}
    """
    let old = try JSONDecoder().decode(BarSnapshot.self, from: Data(minimal.utf8))
    check(old.transitions.isEmpty, "missing transitions decode as empty")
    check(old.sessionTransitions.isEmpty, "missing session transitions decode as empty")
    check(old.nextDeferredReleaseUnix == nil, "missing next_deferred_release_unix decodes as nil")
    check(old.coalescedWakeEvents == 0, "missing coalesced_wake_events decodes as 0")
    check(old.snoozedUntilUnix == nil, "missing snoozed_until_unix decodes as nil")
    let withWakeAndSnooze = try JSONDecoder().decode(
        BarSnapshot.self,
        from: Data(minimal.replacingOccurrences(
            of: "\"sessions\": []",
            with: "\"sessions\": [], \"coalesced_wake_events\": 3, \"snoozed_until_unix\": 1900"
        ).utf8)
    )
    check(withWakeAndSnooze.coalescedWakeEvents == 3 && withWakeAndSnooze.snoozedUntilUnix == 1900,
          "BarSnapshot decodes coalesced_wake_events and snoozed_until_unix")
    let mistypedWakeAndSnooze = try JSONDecoder().decode(
        BarSnapshot.self,
        from: Data(minimal.replacingOccurrences(
            of: "\"sessions\": []",
            with: "\"sessions\": [], \"coalesced_wake_events\": \"bad\", \"snoozed_until_unix\": \"bad\""
        ).utf8)
    )
    check(mistypedWakeAndSnooze.coalescedWakeEvents == 0 && mistypedWakeAndSnooze.snoozedUntilUnix == nil,
          "mistyped coalesced_wake_events and snoozed_until_unix decode leniently")
    check(old.effectiveFreshness(nowUnix: 1020) == .live, "fresh snapshot stays live")
    check(old.effectiveFreshness(nowUnix: 1120) == .stale, "old snapshot clamps stale")
    check(old.effectiveFreshness(nowUnix: 1120, pollIntervalOverride: 120) == .live
        && old.effectiveFreshness(nowUnix: 1240, pollIntervalOverride: 120) == .live
        && old.effectiveFreshness(nowUnix: 1241, pollIntervalOverride: 120) == .stale,
        "Low Power Mode pollIntervalOverride widens freshness window without flapping")
    check(old.staleDeadlineUnix(pollIntervalOverride: 120) == 1241, "stale deadline uses override")
    check(old.effectiveItemFreshness(.live, nowUnix: 1020) == .live
        && old.effectiveItemFreshness(.live, nowUnix: 1120) == .stale
        && old.effectiveItemFreshness(.authRequired, nowUnix: 1120) == .authRequired,
        "dead poller propagates staleness onto live cards without erasing auth_required")

    // Saturating arithmetic: extreme poll intervals or timestamps never trap.
    let hugeIntervalJSON = minimal.replacingOccurrences(
        of: "\"poll_interval_seconds\": 30",
        with: "\"poll_interval_seconds\": \(UInt64.max)"
    )
    let hugeInterval = try JSONDecoder().decode(BarSnapshot.self, from: Data(hugeIntervalJSON.utf8))
    check(hugeInterval.effectiveFreshness(nowUnix: 2000) == .live
        && hugeInterval.staleDeadlineUnix() == UInt64.max,
        "saturating freshness handles UInt64.max poll_interval_seconds without trapping")
    let hugeTimestampJSON = minimal.replacingOccurrences(
        of: "\"generated_at_unix\": 1000",
        with: "\"generated_at_unix\": \(UInt64.max)"
    )
    let hugeTimestamp = try JSONDecoder().decode(BarSnapshot.self, from: Data(hugeTimestampJSON.utf8))
    check(hugeTimestamp.effectiveFreshness(nowUnix: 2000) == .live
        && hugeTimestamp.staleDeadlineUnix() == UInt64.max,
        "saturating freshness handles UInt64.max generated_at_unix without trapping")

    // next_deferred_release_unix decodes when present and tolerates wrong types leniently.
    let deferredJSON = minimal.replacingOccurrences(
        of: "\"jobs\": []",
        with: "\"next_deferred_release_unix\": 2500, \"jobs\": []"
    )
    let deferredSnap = try JSONDecoder().decode(BarSnapshot.self, from: Data(deferredJSON.utf8))
    check(deferredSnap.nextDeferredReleaseUnix == 2500, "next_deferred_release_unix decodes")
    let badDeferredJSON = minimal.replacingOccurrences(
        of: "\"jobs\": []",
        with: "\"next_deferred_release_unix\": \"soon\", \"jobs\": []"
    )
    let badDeferred = try JSONDecoder().decode(BarSnapshot.self, from: Data(badDeferredJSON.utf8))
    check(badDeferred.nextDeferredReleaseUnix == nil, "mistyped next_deferred_release_unix decodes as nil")

    // Telemetry, services, and transitions.
    let snap = try JSONDecoder().decode(BarSnapshot.self, from: Data(fixture.utf8))
    check(snap.jobs.count == 3, "three jobs decode")
    let failed = snap.jobs[0]
    let running = snap.jobs[1]
    let degraded = snap.jobs[2]
    check(failed.id == "haicore|/4242137", "card key joins profile and job: \(failed.id)")
    check(
        failed.failureHeadline == "Out of memory: vllm-server was killed on node-01 (exit 137)",
        "plain failure headline skips collateral rows: \(failed.failureHeadline)"
    )
    check(failed.reasonKind == "service_failed", "rule comes from reason_kinds")
    check(failed.reasons == ["vllm-server exit 137 on node-01"], "reasons are plain summaries")
    check(degraded.reasonKind == "walltime_low", "rule is the first non-empty reason kind")
    check(running.reasonKind == nil && running.reasonKinds == nil, "no reasons, no rule")
    let prefixOnly = fixture.replacingOccurrences(
        of: "\"reasons\": [\"vllm-server exit 137 on node-01\"], \"reason_kinds\": [\"service_failed\"],",
        with: "\"reasons\": [\"service_failed: vllm-server exit 137 on node-01\"],"
    )
    let unprefixed = try JSONDecoder().decode(BarSnapshot.self, from: Data(prefixOnly.utf8))
    check(prefixOnly != fixture && unprefixed.jobs[0].reasonKind == nil,
          "a `kind: summary` prefix in the summary is never read as the rule")
    check(failed.observedAtUnix == 990 && running.observedAtUnix == nil, "observed_at_unix decodes")
    let liveFailure = try JSONDecoder().decode(JobCardSnapshot.self, from: Data(liveFailureJob.utf8))
    check(
        liveFailure.failureHeadline == "server was killed on gpu-n007 (exit 137) · job still running",
        "a running job's failure names the service, not RUNNING: \(liveFailure.failureHeadline)"
    )
    let liveNoNode = try JSONDecoder().decode(
        JobCardSnapshot.self,
        from: Data(liveFailureJob.replacingOccurrences(of: ", \"node\": \"gpu-n007\"", with: "").utf8)
    )
    check(liveNoNode.failureHeadline == "server was killed (exit 137) · job still running",
          "live failure headline without a node: \(liveNoNode.failureHeadline)")
    check(failed.postMortem?.eventChain.isEmpty == true, "missing event_chain decodes as empty")
    let withChain = fixture.replacingOccurrences(
        of: "\"likely_cause\": \"MaxRSS 498/500 GiB\",",
        with: "\"likely_cause\": \"MaxRSS 498/500 GiB\", \"event_chain\": "
            + "[\"+0s phase_started load_weights\", \"+371s service_exited vllm-server exit=137 on node-01\"],"
    )
    let chained = try JSONDecoder().decode(BarSnapshot.self, from: Data(withChain.utf8))
    check(withChain != fixture && chained.jobs[0].postMortem?.eventChain.count == 2, "event_chain decodes verbatim")
    check(failed.telemetry == nil && running.telemetry != nil, "telemetry is optional")
    let history = running.telemetry?.gpuUtilHistory ?? []
    check(history.count == 4 && history[2] == nil && history[3] == 93, "history keeps nil gaps: \(history)")
    check(degraded.telemetry?.gpuUtilHistory.isEmpty == true, "missing history decodes as empty")
    let redis = failed.serviceRows[0]
    check(redis.restarts == 0 && redis.dependsOn.isEmpty && !redis.completesJob, "service defaults")
    check(redis.readinessDisplay == ":6379", "port probes show the port: \(redis.readinessDisplay ?? "nil")")
    check(degraded.serviceRows[0].readinessDisplay == "sleep:5s", "non-port probes stay verbatim")
    check(running.serviceRows[2].restarts == 2 && running.serviceRows[1].completesJob, "service counters decode")
    check(running.serviceRows.allSatisfy(\.isSettled), "ready, running, and exit-0 services are settled")
    check(!degraded.serviceRows[0].isSettled && !failed.serviceRows[1].isSettled, "starting/failed are not settled")
    check(!degraded.isFullyObserved && running.isFullyObserved, "node coverage")

    check(
        snap.transitions.map(\.kind) == [.recovered, .failed],
        "an unknown transition kind is skipped while the others decode: \(snap.transitions.map(\.kind))"
    )
    let transition = snap.transitions[1]
    check(transition.kind == .failed && transition.urgent, "transition kind and urgency")
    check(transition.id == "haicore||4242137|failed|940", "transition key: \(transition.id)")
    check(transition.cardKey == failed.id, "transition points at its card")
    check(transition.title == "vllm-qwen25-72b-tp4 failed", "banner title matches the Rust ledger wording")
    check(
        transition.body == "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01 · job 4242137",
        "banner body is the summary and the job: \(transition.body)"
    )
    check(transition.wantsBanner, "failures post banners")
    let recovered = snap.transitions[0]
    check(recovered.label == "recovered" && recovered.title == "llama3-70b-finetune-2n recovered",
          "recovery wording matches the Rust ledger: \(recovered.title)")
    check(recovered.cardKey == running.id && !recovered.urgent, "recovery points at its card, never urgent")
    check(!recovered.wantsBanner,
          "without released alerts in the snapshot a recovery shows only inside the popover")
    func degradedBody(_ summary: String) throws -> String {
        let json = """
        {"job_id": "4242140", "display_name": "triton-resnet50-2node", "profile": "haicore",
         "kind": "degraded", "summary": "\(summary)", "at_unix": 960, "urgent": false}
        """
        return try JSONDecoder().decode(AlertTransition.self, from: Data(json.utf8)).body
    }
    check(try degradedBody("degraded") == "job 4242140", "a summary that is only the label leaves the job")
    check(try degradedBody("degraded · walltime: 5m left") == "walltime: 5m left · job 4242140",
          "the repeated label is left out of a job alert's body")
    check(try degradedBody("degraded telemetry on node-02") == "degraded telemetry on node-02 · job 4242140",
          "a clause that merely starts with the label stays")
    check(try degradedBody("DEGRADED · exit 1") == "DEGRADED · exit 1 · job 4242140",
          "a clause that spells the label differently stays")
    let unknownKind = fixture.replacingOccurrences(of: "\"kind\": \"failed\"", with: "\"kind\": \"exploded\"")
    let tolerant = try JSONDecoder().decode(BarSnapshot.self, from: Data(unknownKind.utf8))
    check(
        unknownKind != fixture && tolerant.transitions.map(\.kind) == [.recovered] && tolerant.jobs.count == 3,
        "unknown transition kinds never hide jobs or the other transitions"
    )
    let notAnArray = fixture.replacingOccurrences(of: "\"transitions\": [", with: "\"transitions\": {\"x\": [")
        .replacingOccurrences(of: "\"urgent\": true}\n  ],", with: "\"urgent\": true}\n  ]},")
    let malformed = try JSONDecoder().decode(BarSnapshot.self, from: Data(notAnArray.utf8))
    check(notAnArray != fixture && malformed.transitions.isEmpty && malformed.jobs.count == 3,
          "a malformed transitions field decodes as empty")

    check(snap.sessionTransitions.count == 1, "an unknown session transition kind is skipped")
    let signIn = snap.sessionTransitions[0]
    check(signIn.kind == .signInRequired && signIn.affectedJobs == 1, "session transition kind and job count")
    check(signIn.id == "session|haicore|login2.haicore.example|sign_in_required|970",
          "session transition key: \(signIn.id)")
    check(signIn.sessionKey == snap.sessions[1].id, "session transition points at its session row")
    check(signIn.title == "haicore: sign-in needed", "sign-in title matches the Rust ledger: \(signIn.title)")
    check(
        signIn.body == "1 job not updating · Slurm mail still active · login2.haicore.example",
        "sign-in body names the login host and does not repeat the title: \(signIn.body)"
    )
    check(signIn.detail == "1 job not updating · Slurm mail still active",
          "the toast line under the title does not repeat it: \(signIn.detail)")
    check(signIn.wantsBanner, "a needed sign-in posts a banner")
    let reconnectJSON = """
    {"profile": "haicore", "login_host": "login2.haicore.example", "kind": "reconnected",
     "summary": "signed in · updates resumed", "at_unix": 1030, "affected_jobs": 1}
    """
    let reconnect = try JSONDecoder().decode(SessionTransition.self, from: Data(reconnectJSON.utf8))
    check(reconnect.title == "haicore: signed in" && !reconnect.wantsBanner,
          "a reconnect shows only inside the popover")
    check(reconnect.detail == "updates resumed", "reconnect toast line: \(reconnect.detail)")
    check(reconnect.body == "updates resumed · login2.haicore.example",
          "reconnect body does not repeat the title: \(reconnect.body)")
    check(reconnect.id != signIn.id, "each session change has its own key")

    // Card and session keys matching Rust snapshot.rs.
    check(liveFailure.id == "|/79" && liveFailure.clusterLabel == "local" && liveFailure.remote == nil,
          "a job without a profile or remote is keyed under local: \(liveFailure.id)")
    let remoteClusterA = try JSONDecoder().decode(
        JobCardSnapshot.self,
        from: Data(liveFailureJob.replacingOccurrences(
            of: "\"job_id\": \"79\"",
            with: "\"job_id\": \"79\", \"remote\": \"cluster-a.example\""
        ).utf8)
    )
    let remoteClusterB = try JSONDecoder().decode(
        JobCardSnapshot.self,
        from: Data(liveFailureJob.replacingOccurrences(
            of: "\"job_id\": \"79\"",
            with: "\"job_id\": \"79\", \"remote\": \"cluster-b.example\""
        ).utf8)
    )
    check(remoteClusterA.id == "|cluster-a.example/79" && remoteClusterB.id == "|cluster-b.example/79"
        && remoteClusterA.id != remoteClusterB.id
        && remoteClusterA.remote == "cluster-a.example" && remoteClusterA.clusterLabel == "cluster-a.example",
        "profile-less remote jobs are cluster-qualified by remote host: \(remoteClusterA.id) vs \(remoteClusterB.id)")
    let profileAndRemote = try JSONDecoder().decode(
        JobCardSnapshot.self,
        from: Data(liveFailureJob.replacingOccurrences(
            of: "\"job_id\": \"79\"",
            with: "\"job_id\": \"79\", \"profile\": \"haicore\", \"remote\": \"login2.haicore.example\""
        ).utf8)
    )
    check(profileAndRemote.id == "haicore|login2.haicore.example/79"
        && profileAndRemote.clusterLabel == "haicore on login2.haicore.example"
        && profileAndRemote.remote == "login2.haicore.example",
        "profile and remote both identify the card: \(profileAndRemote.id)")
    let profileAndUserRemote = try JSONDecoder().decode(
        JobCardSnapshot.self,
        from: Data(liveFailureJob.replacingOccurrences(
            of: "\"job_id\": \"79\"",
            with: "\"job_id\": \"79\", \"profile\": \"haicore\", \"remote\": \"researcher@login2.haicore.example\""
        ).utf8)
    )
    check(profileAndUserRemote.clusterLabel == "haicore on login2.haicore.example",
          "clusterLabel strips user@ and formats profile on host: \(profileAndUserRemote.clusterLabel)")
    let userRemoteOnly = try JSONDecoder().decode(
        JobCardSnapshot.self,
        from: Data(liveFailureJob.replacingOccurrences(
            of: "\"job_id\": \"79\"",
            with: "\"job_id\": \"79\", \"remote\": \"researcher@cluster-a.example\", "
                + "\"submitted_at_unix\": 1700000100, \"finished_at_unix\": 1700000900"
        ).utf8)
    )
    check(userRemoteOnly.clusterLabel == "cluster-a.example",
          "remote-only clusterLabel strips user@: \(userRemoteOnly.clusterLabel)")
    check(userRemoteOnly.submittedAtUnix == 1_700_000_100 && userRemoteOnly.finishedAtUnix == 1_700_000_900
        && liveFailure.submittedAtUnix == nil && liveFailure.finishedAtUnix == nil,
        "JobCardSnapshot decodes submitted_at_unix and finished_at_unix when present and nil when omitted")
    let arrayTask = try JSONDecoder().decode(
        JobCardSnapshot.self,
        from: Data(liveFailureJob.replacingOccurrences(
            of: "\"job_id\": \"79\"",
            with: "\"job_id\": \"4242137_3\", \"profile\": \"haicore\""
        ).utf8)
    )
    check(arrayTask.id == "haicore|/4242137_3", "an array task has its own card key: \(arrayTask.id)")
    check(failed.id == "haicore|/4242137" && snap.sessions[1].id == "haicore|login2.haicore.example",
          "card and session keys match the Rust poller")

    return (minimal, snap, old)
}
