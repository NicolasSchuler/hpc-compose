import AppKit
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

/// Rasterizes one icon at `scale` into premultiplied RGBA with y pointing down.
func rasterize(scale: Int, _ draw: (CGContext) -> Void) -> [UInt8] {
    let side = 18 * scale
    var pixels = [UInt8](repeating: 0, count: side * side * 4)
    pixels.withUnsafeMutableBytes { raw in
        guard let ctx = CGContext(
            data: raw.baseAddress,
            width: side,
            height: side,
            bitsPerComponent: 8,
            bytesPerRow: side * 4,
            space: CGColorSpaceCreateDeviceRGB(),
            bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
        ) else { return }
        ctx.translateBy(x: 0, y: CGFloat(side))
        ctx.scaleBy(x: CGFloat(scale), y: -CGFloat(scale))
        draw(ctx)
    }
    return pixels
}

/// Alpha of the pixel containing point `(x, y)` (in points).
func alpha(_ pixels: [UInt8], scale: Int, _ x: Double, _ y: Double) -> UInt8 {
    let side = 18 * scale
    return pixels[(Int(y * Double(scale)) * side + Int(x * Double(scale))) * 4 + 3]
}

func icon(
    _ attention: VisualAttention,
    _ freshness: Freshness,
    pet: Bool = false,
    pose: PetPose = .rest,
    blink: PetBlinkFrame? = nil,
    scale: Int = 2
) -> [UInt8] {
    rasterize(scale: scale) { ctx in
        MenuBarIconRenderer.draw(in: ctx, attention: attention, freshness: freshness, pet: pet, blink: blink, pose: pose)
    }
}

/// `--icon-sheet OUT.png [--icon-scale N] [--appearance dark]`: every chip and
/// pet state plus all poses, for side-by-side review with `hpc-compose-bar
/// icon` SVGs. Rows are the chip in each freshness (live, stale, offline,
/// sign-in), Batch likewise, then the poses and one blink from working to
/// healthy. `scale` is pixels per point (4 unless given; 1 and 2 are what a
/// menu bar shows), and `dark` draws white ink on a dark bar instead of black
/// on white.
public func writeIconSheet(to url: URL, scale: Int, dark: Bool) throws {
    let attentions: [VisualAttention] = [.none, .healthy, .progressing, .degraded, .actionRequired, .completed]
    var rows: [[(CGContext) -> Void]] = []
    for pet in [false, true] {
        for freshness in Freshness.allCases {
            rows.append(attentions.map { attention in
                { ctx in MenuBarIconRenderer.draw(in: ctx, attention: attention, freshness: freshness, pet: pet) }
            })
        }
    }
    for attention in [VisualAttention.healthy, .actionRequired] {
        rows.append(PetPose.allCases.map { pose in
            { ctx in MenuBarIconRenderer.draw(in: ctx, attention: attention, freshness: .live, pet: true, pose: pose) }
        })
    }
    let blink: [(VisualAttention, PetBlinkFrame?)] = [
        (.progressing, nil), (.progressing, .squashOld), (.healthy, .closedNew),
        (.healthy, .squashNew), (.healthy, nil),
    ]
    rows.append(blink.map { attention, frame in
        { ctx in MenuBarIconRenderer.draw(in: ctx, attention: attention, freshness: .live, pet: true, blink: frame) }
    })
    let margin = 2 * scale
    let cell = 18 * scale + 2 * margin
    let cols = rows.map(\.count).max() ?? 7
    let width = cell * cols
    let height = cell * rows.count
    guard let ctx = CGContext(
        data: nil,
        width: width,
        height: height,
        bitsPerComponent: 8,
        bytesPerRow: 0,
        space: CGColorSpaceCreateDeviceRGB(),
        bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
    ) else { throw CocoaError(.fileWriteUnknown) }
    ctx.setFillColor(CGColor(gray: dark ? 0.12 : 1, alpha: 1))
    ctx.fill(CGRect(x: 0, y: 0, width: width, height: height))
    ctx.translateBy(x: 0, y: CGFloat(height))
    ctx.scaleBy(x: 1, y: -1)
    for (r, row) in rows.enumerated() {
        for (c, draw) in row.enumerated() {
            ctx.saveGState()
            ctx.translateBy(x: CGFloat(c * cell + margin), y: CGFloat(r * cell + margin))
            ctx.scaleBy(x: CGFloat(scale), y: CGFloat(scale))
            // Template images take the bar's ink: recolour what was drawn.
            ctx.beginTransparencyLayer(auxiliaryInfo: nil)
            draw(ctx)
            if dark {
                ctx.setBlendMode(.sourceIn)
                ctx.setFillColor(CGColor(gray: 1, alpha: 1))
                ctx.fill(CGRect(x: 0, y: 0, width: 18, height: 18))
            }
            ctx.endTransparencyLayer()
            ctx.restoreGState()
        }
    }
    guard let image = ctx.makeImage(),
          let png = NSBitmapImageRep(cgImage: image).representation(using: .png, properties: [:])
    else { throw CocoaError(.fileWriteUnknown) }
    try png.write(to: url)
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
        // String helpers.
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
        // The card cell names the unit in its caption; the value stays within nine characters.
        check(formatGiBValue(used: 623.4375, total: 640) == "623.4/640", "VRAM cell: \(formatGiBValue(used: 623.4375, total: 640))")
        check(formatGiBValue(used: 19.2, total: 159.3) == "19.2/159.3", "VRAM cell, uneven total")
        check(formatGiBValue(used: 1234.4, total: 1280) == "1234/1280", "VRAM cell, four-digit total")
        check(formatGiBValue(used: 9.6, total: nil) == "9.6", "VRAM cell without total")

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
        // The body leaves out a leading clause of the summary that is exactly
        // the label the title ends in, as the Rust ledger event does
        // (`alert_body_leaves_out_a_leading_clause_that_only_repeats_the_label_of_the_title`
        // in `notify.rs` pins the same strings).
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

        // Card and session keys, as `job_card_key` and `session_key` in
        // `snapshot.rs` write them into released alerts
        // (`job_card_and_session_keys_are_the_ones_the_macos_app_computes`
        // pins the same keys there).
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

        // A snapshot that lists released alerts (newest first): an alert of a
        // kind this version does not know, the two kinds that never get a
        // banner, two elements that fail to decode, a recovery, a coalesced
        // sign-in alert with a field this version does not know, and an
        // urgent failure.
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
        /// The fixture with `banner_alerts` set to `value`, and a top-level
        /// field this version does not know.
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

        // An empty list posts nothing although the transitions would want
        // banners: the ledger held their alerts back (quiet hours, the flap
        // guard, the array rate limit).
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
        // A field this version cannot read never falls back to the
        // transitions, and never hides the jobs.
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
        check(
            glance.bubble == "2 active on haicore · 92% GPU · 1.14 kW",
            "pet tooltip: \(glance.bubble)"
        )
        check(FleetGlance(snapshot: old).tooltip(freshness: .stale) == "hpc-compose · no active jobs · data delayed",
              "idle tooltip mentions freshness")

        // The fleet GPU percentage is the mean over GPUs, not over jobs; a
        // job without a GPU count weighs as one GPU.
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

        // Where the active jobs run: clusters are counted without the local
        // machine (a job without a profile).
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

        // Card layout: only a finished failure collapses to the failure
        // layout; a running job that needs action keeps its live rows and
        // gains one alert line.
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

        // Insights, per-service GPU shares, and the history time scale: the
        // fields a newer hpc-compose adds decode, and their absence (an older
        // hpc-compose) or a value of another type leaves the defaults.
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

        // Sign-in state: the header summary and the banner of each cluster.
        check(snap.signInSummary == "Sign-in needed · 1 of 2 clusters live", "sign-in summary: \(snap.signInSummary)")
        let idleClusterOffline = try JSONDecoder().decode(
            BarSnapshot.self,
            from: Data(fixture.replacingOccurrences(of: "\"freshness\": \"auth_required\"", with: "\"freshness\": \"offline\"").utf8)
        )
        check(!snap.everySessionLive && !idleClusterOffline.everySessionLive && old.everySessionLive,
              "the header shows the live dot only while every cluster session is live")
        check(idleClusterOffline.effectiveFreshness(nowUnix: 1010) == .live
            && idleClusterOffline.liveSessionSummary == "1 of 2 clusters live",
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

        // 4th+ auth_required cluster sorts ahead of live and stale/offline sessions stably.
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
        // Fresh multi-cluster snapshot with fleet_freshness auth_required keeps live items live until poller goes stale.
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

        try presentationChecks(minimal: minimal, failed: failed, running: running, sessions: snap.sessions)

        // Icons: 48 base template icons plus every pet pose.
        var rendered = 0
        for attention in VisualAttention.allCases {
            for freshness in Freshness.allCases {
                for pet in [false, true] {
                    let image = MenuBarIconRenderer.render(attention: attention, freshness: freshness, pet: pet, blink: pet ? .squashOld : nil)
                    check(image.isTemplate && image.size == NSSize(width: 18, height: 18), "template 18x18")
                    check(image.accessibilityDescription?.contains("hpc-compose") == true, "accessibility description")
                    rendered += 1
                }
                for pose in PetPose.allCases {
                    let image = MenuBarIconRenderer.render(attention: attention, freshness: freshness, pet: true, pose: pose)
                    check(image.isTemplate && image.accessibilityDescription?.contains(pose.rawValue) == true, "pose \(pose)")
                }
            }
        }
        check(rendered == 48, "48 base icons, got \(rendered)")

        let opaque: UInt8 = 230
        let clear: UInt8 = 25
        let live = icon(.healthy, .live, scale: 1)
        check(alpha(live, scale: 1, 5.5, 0.5) > opaque, "live chip has pins")
        check(alpha(live, scale: 1, 12.5, 6.5) > opaque, "live chip has the tall waveform bar")
        check(alpha(live, scale: 1, 1.5, 8.5) > opaque, "chip frame sits on whole pixels")
        let stale = icon(.none, .stale, scale: 1)
        check(alpha(stale, scale: 1, 5.5, 0.5) < clear, "stale chip is unplugged (no pins)")
        check(alpha(stale, scale: 1, 3.5, 5.5) > opaque && alpha(stale, scale: 1, 4.5, 6.5) < clear,
              "a delayed chip shows hollow squares instead of bars")
        check(alpha(icon(.healthy, .stale, scale: 1), scale: 1, 13.5, 7.5) > opaque,
              "the badge leaves all three hollow squares intact")
        check(alpha(icon(.none, .offline, scale: 1), scale: 1, 3.5, 5.5) < clear, "an offline chip is empty")
        let auth = icon(.none, .authRequired)
        check(alpha(auth, scale: 2, 11.25, 4.25) > opaque && alpha(auth, scale: 2, 11, 6) < clear, "key bow ring")
        // The key occupies x < 14pt, y < 9pt; the badge's cleared ring passes
        // it without erasing any of its solid pixels.
        let authWithBadge = icon(.healthy, .authRequired)
        var erasedKeyPixels = 0
        for row in 0..<18 {
            for column in 0..<28 {
                let at = (row * 36 + column) * 4 + 3
                if auth[at] > opaque && authWithBadge[at] < 128 { erasedKeyPixels += 1 }
            }
        }
        check(erasedKeyPixels == 0, "the badge leaves the sign-in key whole (\(erasedKeyPixels) pixels erased)")
        check(alpha(auth, scale: 2, 5, 6) > opaque, "key shaft")

        // Badge: a 9pt disc around (13.5, 13.5). Sample points (in points):
        // its centre, the middle of each half, the ring at its left and
        // right edge, the gap above the centre, and the 1pt ring knocked out
        // of the chip frame around it.
        let centre = (13.25, 13.25)
        let leftHalf = (11.25, 13.25)
        let rightHalf = (15.25, 13.25)
        let leftEdge = (9.75, 13.25)
        let rightEdge = (17.25, 13.25)
        func ink(_ attention: VisualAttention, _ freshness: Freshness, at point: (Double, Double)) -> Bool? {
            let value = alpha(icon(attention, freshness), scale: 2, point.0, point.1)
            return value > opaque ? true : (value < clear ? false : nil)
        }
        for point in [centre, leftHalf, rightHalf, leftEdge, rightEdge] {
            check(ink(.healthy, .live, at: point) == true, "live healthy badge is a full 9pt disc at \(point)")
        }
        check(ink(.progressing, .live, at: leftHalf) == true && ink(.progressing, .live, at: leftEdge) == true,
              "progressing badge: left half is solid")
        check(ink(.progressing, .live, at: rightHalf) == false && ink(.progressing, .live, at: rightEdge) == true,
              "progressing badge: right half is an open ring")
        for freshness in [Freshness.stale, .offline, .authRequired] {
            check(ink(.healthy, freshness, at: centre) == false && ink(.healthy, freshness, at: rightHalf) == false,
                  "last-known healthy badge is an empty ring (\(freshness))")
            check(ink(.progressing, freshness, at: centre) == true && ink(.progressing, freshness, at: rightHalf) == false
                && ink(.progressing, freshness, at: leftHalf) == false,
                "last-known progressing badge is a ring with a centre dot (\(freshness))")
            for attention in [VisualAttention.healthy, .progressing, .completed, .actionRequired] {
                check(ink(attention, freshness, at: leftEdge) == true && ink(attention, freshness, at: rightEdge) == true,
                      "last-known \(attention) badge is outlined by a ring (\(freshness))")
            }
            check(ink(.actionRequired, freshness, at: centre) == true
                && ink(.actionRequired, freshness, at: (12.25, 12.25)) == true
                && ink(.actionRequired, freshness, at: (14.75, 12.25)) == true
                && ink(.actionRequired, freshness, at: (13.25, 11.25)) == false
                && ink(.actionRequired, freshness, at: (11.25, 13.25)) == false,
                "last-known failure badge is a cross in a ring (\(freshness))")
            check(ink(.degraded, freshness, at: (13.25, 14.25)) == false && ink(.degraded, freshness, at: (13.25, 16.25)) == true,
                  "last-known degraded badge is a triangle outline (\(freshness))")
        }
        // At 1x scale, the three outlined hollow badges (ring, triangle, ring with a cross) are cleanly distinguishable.
        let staleHealthy1x = icon(.healthy, .stale, scale: 1)
        let staleDegraded1x = icon(.degraded, .stale, scale: 1)
        let staleAction1x = icon(.actionRequired, .stale, scale: 1)
        check(staleHealthy1x != staleDegraded1x && staleDegraded1x != staleAction1x && staleHealthy1x != staleAction1x,
              "1x hollow badges for healthy, degraded, and action_required differ")
        check(alpha(staleAction1x, scale: 1, 13.5, 13.5) > opaque
            && alpha(staleHealthy1x, scale: 1, 13.5, 13.5) < clear,
            "1x last-known action_required badge keeps the cross in its ring")
        check(ink(.degraded, .live, at: (13.25, 14.25)) == true, "live degraded badge is a solid triangle")
        check(ink(.actionRequired, .live, at: centre) == true && ink(.actionRequired, .live, at: rightEdge) == false,
              "live failure badge is a bare cross")
        check(ink(.completed, .live, at: (12.75, 15.25)) == true && ink(.completed, .live, at: rightEdge) == false,
              "live completed badge is a bare check mark")
        check(ink(.healthy, .live, at: (8.75, 15.25)) == false, "badge knocks a 1pt ring out of the chip frame")
        check(ink(.none, .live, at: (8.75, 15.25)) == true, "frame is intact without a badge")
        check(ink(.none, .offline, at: (8.25, 8.75)) == true && ink(.none, .stale, at: (8.25, 8.75)) == false,
              "an offline chip is struck through, a delayed one is not")
        check(ink(.actionRequired, .offline, at: (8.25, 8.75)) == true, "the slash stays clear of the badge")

        // Keep attention and freshness legible at both scales, even on hover.
        let states = VisualAttention.allCases.flatMap { attention in
            Freshness.allCases.map { (attention: attention, freshness: $0) }
        }
        for scale in [1, 2] {
            for (pet, pose) in [(false, PetPose.rest), (true, .rest), (true, .hoverPerk)] {
                var seen = Set<[UInt8]>()
                for state in states {
                    let pixels = icon(state.attention, state.freshness, pet: pet, pose: pose, scale: scale)
                    check(seen.insert(pixels).inserted, "duplicate \(pet ? "Batch" : "chip") \(state) \(pose) at \(scale)x")
                }
            }
        }

        let perk = icon(.healthy, .live, pet: true, pose: .hoverPerk)
        check(alpha(perk, scale: 2, 6.25, 7.25) > opaque, "hover perk eyes carry a sparkle")
        check(alpha(perk, scale: 2, 4.25, 8.25) < clear, "hover perk eyes are cut out")
        check(alpha(icon(.healthy, .live, pet: true), scale: 2, 6.25, 7.25) < clear, "resting eyes have no sparkle")
        check(alpha(icon(.none, .live, pet: true, pose: .sleepingZ), scale: 2, 9, 0.75) > opaque, "sleeping pet floats a z")
        check(alpha(icon(.none, .live, pet: true), scale: 2, 9, 0.75) < clear, "resting pet has no z")
        for state in states {
            let face = icon(state.attention, state.freshness, pet: true)
            // The lower right corner says the state on the face as on the
            // chip: a badge, or a ticket, key, or slash in its place.
            if state.attention != .none, state.freshness == .live || state.freshness == .stale {
                let bare = icon(.none, state.freshness, pet: true)
                let differs = [1, 2].allSatisfy { scale in
                    let badge = icon(state.attention, state.freshness, pet: true, scale: scale)
                    let plain = icon(.none, state.freshness, pet: true, scale: scale)
                    let corner = [(13.5, 12.5), (15.5, 12.5), (14.5, 14.5), (12.5, 15.5), (16.5, 15.5), (14.5, 17.5)]
                    return corner.contains { abs(Int(alpha(badge, scale: scale, $0.0, $0.1)) - Int(alpha(plain, scale: scale, $0.0, $0.1))) > 120 }
                }
                check(differs && face != bare, "Batch wears a legible status badge: \(state)")
            }
            check(alpha(face, scale: 2, 0, 0) < clear, "transparent corner: \(state)")
        }
        let failedHop = icon(.actionRequired, .live, pet: true, pose: .celebrateHop)
        check(alpha(failedHop, scale: 2, 14.25, 14.25) > opaque && alpha(failedHop, scale: 2, 14.25, 12.25) < clear,
              "a tap keeps the failure badge: it cannot create a success ticket")
        let closed = icon(.healthy, .live, pet: true, blink: .closedNew)
        for frame in [PetBlinkFrame.squashOld, .squashNew] {
            let squint = icon(.healthy, .live, pet: true, blink: frame)
            check(squint != closed && squint != icon(.healthy, .live, pet: true), "distinct partial blink")
        }
        let poses = PetPose.allCases.map { icon(.healthy, .live, pet: true, pose: $0) }
        for i in poses.indices {
            for j in poses.indices where j > i {
                check(poses[i] != poses[j], "poses \(PetPose.allCases[i]) and \(PetPose.allCases[j]) differ")
            }
        }
        check(PetPose.allCases.count == 13, "expected 13 expressive pet poses")
        check(alpha(icon(.progressing, .live, pet: true, pose: .loadingA), scale: 2, 9.0, 1.5) > opaque,
              "loading pose carries overhead barbell")
        check(alpha(icon(.healthy, .live, pet: true, pose: .sprintingA), scale: 2, 1.25, 3.0) > opaque,
              "sprinting pose carries speed ticks")
        check(alpha(icon(.degraded, .live, pet: true, pose: .sweating), scale: 2, 16.0, 2.5) > opaque,
              "sweating pose carries brow droplet")
        check(alpha(icon(.degraded, .live, pet: true, pose: .dozing), scale: 2, 15.0, 0.75) > opaque,
              "dozing pose carries side z")

        // Verify all 8 reactive PetState derivations and strict priority order match snapshot.rs.
        let petNow: UInt64 = 1_765_100_000
        func petSnap(worst: String, jobsJSON: String) throws -> BarSnapshot {
            let json = """
            {"schema_version":1,"generated_at_unix":\(petNow),"poll_interval_seconds":30,"worst_attention":"\(worst)","fleet_freshness":"live","counts":{"action_required":0,"degraded":0,"progressing":0,"healthy":0,"completed_unseen":0,"auth_required_clusters":0},"sessions":[],"jobs":[\(jobsJSON)],"transitions":[]}
            """
            return try JSONDecoder().decode(BarSnapshot.self, from: Data(json.utf8))
        }
        func jobJSON(_ id: String, state: String = "RUNNING", terminal: Bool = false, attention: String = "healthy", extra: String = "") -> String {
            let tail = extra.isEmpty ? "" : ",\(extra)"
            return """
            {"job_id":"\(id)","display_name":"job-\(id)","project_alias":"p","project_root":"/work/p","scheduler_state":"\(state)","terminal":\(terminal),"attention":"\(attention)","freshness":"live","headline":"ok","observed_at_unix":\(petNow),"observed_nodes":1,"expected_nodes":1,"supports_allocation_conclusions":true\(tail)}
            """
        }
        check(derivePetState(snapshot: try petSnap(worst: "none", jobsJSON: ""), nowUnix: petNow) == .sleeping, "idle -> sleeping")
        let doneJob = jobJSON("100", state: "COMPLETED", terminal: true, attention: "completed")
        check(derivePetState(snapshot: try petSnap(worst: "completed", jobsJSON: doneJob), nowUnix: petNow) == .celebrating, "completed -> celebrating")
        let workingJob = jobJSON("101", extra: "\"gpu_util_pct\":45.0")
        check(derivePetState(snapshot: try petSnap(worst: "healthy", jobsJSON: workingJob), nowUnix: petNow) == .working, "moderate GPU -> working")
        let sprintJob = jobJSON("102", extra: "\"telemetry\":{\"gpu_util_pct\":92.0,\"gpu_sampled_at_unix\":\(petNow)}")
        check(derivePetState(snapshot: try petSnap(worst: "healthy", jobsJSON: "\(workingJob),\(sprintJob)"), nowUnix: petNow) == .sprinting, "high GPU -> sprinting")
        let loadingJob = jobJSON("103", attention: "progressing", extra: "\"active_phase\":\"model_load\"")
        check(derivePetState(snapshot: try petSnap(worst: "progressing", jobsJSON: "\(sprintJob),\(loadingJob)"), nowUnix: petNow) == .loading, "loading beats sprinting")
        let sweatingJob = jobJSON("104", extra: "\"telemetry\":{\"gpu_util_pct\":88.0,\"power_w\":650.0,\"power_limit_w\":700.0,\"gpu_sampled_at_unix\":\(petNow)}")
        check(derivePetState(snapshot: try petSnap(worst: "healthy", jobsJSON: "\(loadingJob),\(sweatingJob)"), nowUnix: petNow) == .sweating, "sweating beats loading")
        let dozingJob = jobJSON("105", attention: "degraded", extra: "\"reason_kinds\":[\"undeclared_idle\"]")
        check(derivePetState(snapshot: try petSnap(worst: "degraded", jobsJSON: "\(sweatingJob),\(dozingJob)"), nowUnix: petNow) == .dozing, "dozing beats sweating")
        let alertCovJob = jobJSON("106", extra: "\"telemetry\":{\"telemetry_uptime_pct\":32.0}")
        check(derivePetState(snapshot: try petSnap(worst: "degraded", jobsJSON: "\(dozingJob),\(alertCovJob)"), nowUnix: petNow) == .alert, "alert coverage beats dozing")

        // Good news is what changed since the last poll, never a first look.
        let waitingJob = jobJSON("107", extra: "\"services\":[{\"name\":\"api\",\"status\":\"starting\",\"ready\":false}]")
        let readyJob = jobJSON("107", extra: "\"services\":[{\"name\":\"api\",\"status\":\"ready\",\"ready\":true}]")
        let waiting = try petSnap(worst: "progressing", jobsJSON: waitingJob)
        let ready = try petSnap(worst: "healthy", jobsJSON: readyJob)
        check(GoodNews(from: waiting, to: ready).readyServices == ["\(ready.jobs[0].id)|api"], "a service that became ready is news")
        check(GoodNews(from: nil, to: ready).readyServices.isEmpty && GoodNews(from: ready, to: ready).readyServices.isEmpty, "ready before the last poll is no news")
        let wasRunning = try petSnap(worst: "healthy", jobsJSON: jobJSON("100"))
        check(GoodNews(from: wasRunning, to: try petSnap(worst: "completed", jobsJSON: doneJob)).jobCompleted, "a completed job is news")
        let stillFailing = try petSnap(worst: "action_required", jobsJSON: "\(doneJob),\(jobJSON("108", state: "FAILED", terminal: true, attention: "action_required"))")
        check(!GoodNews(from: wasRunning, to: stillFailing).jobCompleted, "no celebration while a job needs action")
        let failedNow = try petSnap(worst: "completed", jobsJSON: jobJSON("100", state: "CANCELLED", terminal: true, attention: "none"))
        check(!GoodNews(from: wasRunning, to: failedNow).jobCompleted, "a cancelled job is not celebrated")

        return rendered
    }
}
