# ICPE 2027 & Post-v0.4.0 Consolidated Ideas, Architecture & Evaluation Log

> **Living Session Document** — Tracks all brainstormed capabilities, architectural improvements, UX flows, and ICPE 2027 manuscript/evaluation refinements across our multi-model audit and brainstorming passes.
> **Last updated:** 2026-12-09 (Iteration 5 — linked deep UI architecture, visual design system, `watch` TUI redesign & offline HTML report blueprint)
> **Related plans:** [icpe2027-consolidated-assessment.md](icpe2027-consolidated-assessment.md) · [ui-architecture-and-design-spec.md](ui-architecture-and-design-spec.md) · [icpe2027-artifact-plan.md](icpe2027-artifact-plan.md) · [2026-07-feature-brainstorm.md](2026-07-feature-brainstorm.md) · [roadmap.md](../src/roadmap.md)

---

## 0. Strategic North Star, Core Tension & Repo Ground-Truth Corrections

- **Target venue:** ICPE 2027 Artifact Evaluation Track — Standalone Tool Artifact (4 pages + 1 page references, ACM `sigconf`, due **Feb 4, 2027**; single-anonymous; targeting ACM *Available* + *Functional* + *Reusable* + optional SPEC RG Fast-Track).
- **The Bar We Must Clear:**
  - The manuscript and artifact must **not** read like *"boring CLI wrappers or YAML-to-`sbatch` templating."*
  - The empirical evaluation must **genuinely assess capabilities uniquely enabled by `hpc-compose`** — things hand-written scripts silently get wrong or cannot sustain — rather than timings someone could easily measure manually.
  - **Core architectural invariant:** `hpc-compose` stays a **single static, zero-daemon, deterministic, zero-HTTP-client, offline-verifiable Rust binary**. All ambient UIs (`hpc-compose-bar`), notification bridges, and adaptive LLM/MCP monitors are strictly external consumers of its versioned contracts.

### Key Codebase Ground-Truth Corrections Caught During Cross-Audit

- **`logs --lines` (default 100)** — `--tail` does not exist; service logs carry no per-line timestamps (`docs/src/runtime-observability.md`), while `PYTHONUNBUFFERED=1` is already a launch default (`src/launch_environment.rs:42, 72`).
- **`jobs export --verify <DIR>` rejects all export flags** (`src/commands/runtime/lifecycle.rs:527-540`) — verification is a separate step (note `jobs export --remote` already runs local verification after fetching, `src/commands/runtime/remote.rs:1175`).
- **`cancel --graceful` vs `down --graceful`:** `down --graceful` exports artifacts and *deletes* tracked metadata, logs, and the runtime root (preventing later `diff`/`jobs export`); the safe rescue verb that preserves evidence is **`cancel --graceful`**.
- **Watchdog is read-side only** (`src/job/watchdog.rs:178`, defaults: 600s grace + 1800s window; `action: cancel` rejected by validation) — watchdog alerts do not emit from the supervisor, so observer-derived alerts need their own dedup key distinct from `events.jsonl` `seq`.
- **`BatchMode=yes` alone is NOT safe on 2FA clusters:** A key-only login attempt still hits `sshd` as a rejected auth (`scripts/devcluster_otp_e2e.sh:164-169`) and counts toward `fail2ban`/PAM lockouts. Background pollers MUST check the local ControlMaster socket first (`ssh -O check`, **0 packets**) and fail closed ("mux-or-nothing") if absent.
- **`examples/eval-harness.yaml` currently omits `x-slurm.metrics` and `x-slurm.watchdog`** — any flagship paper listing/campaign spec should add both explicitly.
- **Naming discipline:** `"phase"` is already used for hook stage (`HPC_COMPOSE_HOOK_PHASE`) and coarse timings (`derive_phase_timings`, `src/job/telemetry_summary.rs:334`), and `ReadinessSpec` lives in `src/spec/healthcheck.rs` while `MetricsConfig`/`WatchdogConfig`/`NotifyConfig` live in `src/spec/observability.rs`. Name the `state.json` job lifecycle field `lifecycle` (not `job_phase`) to avoid collisions.
- **No global project registry:** Settings walk up from CWD (`src/context.rs`), so an ambient bar needs its own tracked project list (or an additive `~/.config/hpc-compose/projects.toml`).
- **Two `wait_for_log` implementations exist:** Bash `grep -E -q` re-reading the whole log (`src/render/readiness.rs:57`) vs Rust byte-offset `regex` (`src/readiness_util.rs:221`, used by `doctor`).
- **45 JSON output schemas** (`schema/outputs/`) cover CLI `--format json` outputs only (on-disk runtime files, `logs`, and `watch` do not have published schemas today).
- **Sampler spawn cost & timing (`src/render/metrics.rs:279, 505, 1014, 1050, 1111`):** Each tick spawns 2–3 `nvidia-smi` processes per node plus `squeue --steps` and `sstat --allsteps` (and 2 `srun` steps per tick on multi-node jobs) using sleep-then-sample with whole-second timestamps (`effective_period = interval + tick_cost`). A persistent manual `nvidia-smi --loop` is therefore cheaper per sample on the fault-free path.
- **Unobserved post-teardown tail & single-attempt summaries:** `stop_metrics_sampler` runs at `src/render/supervisor.rs:240` *before* `collect_artifacts` (`:269`) and `stage_out_paths` (`:272`); `src/job/telemetry_summary.rs` summarizes only the latest attempt after a requeue (`latest_or_attempt_child_bounded` in `src/job/record.rs`).
- **Offline attribution boundary:** `jobs export` excludes `gpu_processes.jsonl` by design (`src/job/bundle.rs:1053-1059`), so cgroup per-service GPU attribution cannot be verified offline from a redacted bundle.
- **HAICORE `normal` partition limits (`docs/src/haicore-guide.md:54, 227-228`):** Legacy `normal` is **single-node** (up to 4 full GPUs, 72h, 3 concurrent jobs, 5,000 GPU-h/user/year; multi-node requires `advanced` privilege). Real multi-node GPU sweeps cannot assume `normal`.
- **Analytic simulated-GPU constants (`dev-cluster/simgpu/nvidia-smi:83`):** Reports exact **`250.00 W` claimed** / **`25.00 W` idle**, enabling exact known-answer analytic fault-honesty tests live on any reviewer's laptop.

---

## 1. Workstream A — State Machine Hardening & Formal Lifecycle Contract

*Code-verified across `src/render/{supervisor,readiness,runtime_env,metrics}.rs`, `src/job/{scheduler,status,runtime_state,telemetry,watchdog,verify,bundle}.rs`, `src/runtime_control.rs`, `src/watch_ui.rs`, `src/term.rs`, and `src/commands/runtime/`.*

### A.1 P0 — Verified Correctness Bugs to Fix Before Freezing `v0.4.0`

1. **Leaf-service readiness never executes (`src/render/readiness.rs:202-231`):** `wait_until_<svc>_ready` is only invoked by downstream `depends_on: condition: service_healthy`; standalone/leaf services with `readiness:` stay `"starting"` forever and never record `ready_at` (also blocks `on: healthy` phase triggers!).
2. **`PsServiceRow.healthy` wiped after exit & in `--archive-root` (`src/job/status.rs:220-238`):** Gating `healthy` on `launcher_pid` forces `None` once a service exits or during offline replay, making `readiness_cell` show `"unchecked"` and breaking terminal `smoke_test` readiness checks (`src/commands/runtime/smoke_test.rs:48`).
3. **Dead Slurm services reported as `"running"`/`"ready"` after `SIGKILL`/`TIMEOUT`/`OOM` (`src/job/scheduler.rs:375-384`):** `active_launcher_pid` is checked before `scheduler.terminal`, also causing spurious `scheduler-vs-runtime` errors in `src/job/verify.rs:153-164`.
4. **Stringly typed status drift in UIs:** `src/term.rs:576-578` colors clean `"exited"` services red (`danger`) while matching never-emitted `"completed"`; `src/watch_ui.rs:5071-5103` omits `"stopped"` and falls through to `"STATE"`.
5. **Non-monotonic terminal state in `cleanup()` (`src/render/supervisor.rs:244-281`):** `state.json` is written as `"COMPLETED"` *before* `collect_artifacts` and `stage_out_paths`, then mutated sideways to `"FAILED"` if stage-out fails — causing polling/alert clients to fire and retract completion banners.
6. **Truncated warnings, unconfirmed `r` restart & dropped hints in `watch` (`src/watch_ui.rs:2811-2824, 3822-3858, 3963-3974, 5325`):** `watch` places warnings last in `header_gauge_row` where `truncate_cell` slices them off silently above a contradictory `"✓ all N services healthy"` banner; `r` restarts immediately with zero confirmation; ignores already-summed `fleet.power_draw_w`; omits `-f` overlays & `--profile` from copied hints; and runs no terminal `summary: true` hold-frame snapshot. *(Note: literal `1` at `watch_ui.rs:1429` is harmless today because `effective_collector_coverage` at `telemetry.rs:401` takes `max`, though passing `expected_nodes_for_record` cleans up the trap.)*
7. **Additional P0 hardening:**
   - Use PID-unique temp files (`$STATE_FILE.tmp.${BASHPID:-$$}`, `$RESUME_META_FILE.tmp.${BASHPID:-$$}`), atomic symlink swaps (`ln -s` + `mv -Tf`), clear stale `control/stop.request` on attempt bootstrap, unify watchdog `started_at` between `status` and `stats`, serialize `SERVICE_FAILURE_RESTART_COUNT` separately from manual restarts, add `host` (`HostFacts`) & `evidence` sections to `JobMatrixReport` (`src/job/diff.rs`), and return malformed-JSONL skipped counts from `read_jsonl` (`telemetry_summary.rs:206-219`). *(Full Rust/`JsonSchema` enum promotion & replacing 7 ad-hoc `Value` readers sit in P1–P2.)*

### A.2 P1 — Extensible Event-Sourced & Ambient-Ready Primitives (Additive under `OUTPUT_SCHEMA_VERSION = 1`)

- **Orthogonal Two-Axis Contract (Never Mixed):**
  - **Attention (from job facts):** `completed | healthy | progressing | degraded | action_required` — each reason carries typed `kind`, `evidence`, `actionable_until_unix` (so overnight crashes wait for morning digest while live GPU burns interrupt immediately), and a suggested next command tagged with its `agent-command-policy.json` tier.
  - **Freshness (from observer transport):** `live | stale | auth_required | offline` + `state_age_s`, `scheduler_age_s`, `observed_at_unix`, `cursor { attempt, seq }`. **Invariant:** A freshness problem *never* raises attention to red and *never* hides a known failure; terminal states never go stale.
- **`state.json` metadata & explicit `lifecycle`:** Add `state_schema_version: 1`, monotonic `revision`, `updated_at_unix`, `job_started_at`, `job_finished_at`, `last_started_at`, `backoff_until_unix`, and `lifecycle` (`bootstrapping | setup | stage_in | running | draining | tearing_down | collecting_artifacts | staging_out | terminal`), writing terminal `job_status` **once** after artifacts/stage-out finish.
- **Append-only `events.jsonl` + `[Proposed] hpc-compose events --since <seq>` (replacing dead `service-exits/*.jsonl`):**
  - Single writer (`SUPERVISOR_PID` only; never concurrent with `SAMPLER_PID`).
  - Records every state edge (`job.started`, `job.signal_received`, `job.signal_forwarded`, `job.complete_on_triggered`, `job.requeued`, `service.started/ready/backoff/restarted/exited`, `phase.entered/exited/overrun`, `job.finished`) with monotonic `seq`, `ts_unix`, `attempt`, and **`log_offset`** (the service log's byte size at event time — giving every consumer a free time-to-log index without timestamping log lines!).
  - Exported & scrubbed in `jobs export` (`events_sha256` in `bundle-receipt.json` + `SHA256SUMS`).
- **Mux-or-Nothing SSH/OTP Guard & `remote login|status|logout` `[Proposed]`:**
  - Local `ssh -O check` before every background poll (**0 network packets** on lapsed sessions) + failing fallback guard (e.g., `BatchMode=yes` + `ConnectTimeout=5` + mux-only `ProxyCommand` when riding an existing master) so expired sessions **never** send rejected auths to `sshd` or trigger `fail2ban`.
  - Add additive `reason_kind` (`auth_required | network | timeout | protocol_error`) alongside existing `RemoteProfileJobsEntry.status` (preserving `"ok" | "unreachable" | "version_skew"` compatibility) and split `SchedulerStatus.attribution` vs. `probe_warning`.

### A.3 P2–P3 — Fleet Efficiency, PTY Watch & External Annotation Wall

- **Eliminate double-SSH & O(N) polling:** Cache `(remote_bin_path, version)` per `(host, mux_socket_inode)` (fixing `probe_remote_binary` running before every RPC at `src/commands/runtime/remote.rs:926`), and add batched `[Proposed] jobs list --with-status --all-profiles --format json` reusing `probe_scheduler_status_many` (`O(clusters)` instead of `O(jobs)`).
- **Unlock PTY-backed `watch --remote --watch-mode tui`** reusing `build_interactive_ssh_args` (`src/commands/runtime/remote.rs:1909-1916`), preserve `-f` overlays & `--profile` in follow-up hints (`remote_followup_hints`, `watch_ui.rs:5325`), add `[Proposed] debug --archive-root` + crash telemetry tail + deduplicated RPCs, unify chronological `first_failure`, and add `--timeout` to `cancel`/`down --graceful`.
- **Non-authoritative `<job_root>/annotations.jsonl` sidecar:** Excluded from `jobs export` by default; stores human snooze/ack/notes and AI triage hypotheses without mutating deterministic runtime facts or verification digests.

---

## 2. Workstream B — User-Defined Semantic Phases in YAML (`x-slurm.phases`)

*Principle: A phase is a declared, labeled time interval. Runtime records boundaries; every downstream view (`stats --by-phase`, `diff --jobs --by-phase`, `watchdog`, `hpc-compose-bar`, AI monitor) is a deterministic read-side join. Phases never alter single-allocation execution.*

### B.1 Phased Implementation Path (Smallest Slices First)

1. **Slice 1 (Zero Runtime Change — Immediate ICPE Payoff):** `[Proposed] stats --by-phase` over **canonical built-in lifecycle intervals** (`queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail`) derived directly from existing `derive_phase_timings` (`src/job/telemetry_summary.rs:334`), `host.json`, and `state.json` (`PsServiceRow.ready_at` already exists at `scheduler.rs:86`!). Gives Figure 2 an immediate per-phase GPU-s & GPU-Wh breakdown without touching the runtime supervisor.
2. **Slice 2 (Service + Marker Triggers — Zero Log Scanner):** Top-level `x-slurm.phases` supporting `type: service` and `type: marker`, plus `expect_idle`, `expect_seconds`, `warn_after_seconds`, `repeat`, `expect_count`.
3. **Slice 3 (Log Triggers):** Incremental byte-offset scanner + `\r`→`\n` normalization + common POSIX ERE / Rust `regex` subset validation + `[Proposed] doctor phases --log-file <prev.log>`.
4. **Slice 4 (Concurrent Tracks):** Named secondary `track:` overlays (e.g., `track: io` for `checkpoint_flush` overlapping `epoch`).

### B.2 Idiomatic, Additive YAML Schema (`src/spec/observability.rs` + `SlurmConfig.phases`)

```yaml
x-slurm:
  phases:                                                       # [Proposed] ordered list; absent by default
    - name: model_load
      enter: { type: service, service: vllm, on: started }      # started | healthy | exited
      exit:  { type: service, service: vllm, on: healthy }
      expect_seconds: 120                                       # advisory ETA & baseline anomaly cue
      warn_after_seconds: 600                                   # emits phase.overrun once; never cancels!
      expect_idle: [gpu]                                        # declared idle: STILL measured, suppresses warning only

    - name: warmup
      enter: { type: log, service: client, pattern: "^warmup: start" }
      warn_after_seconds: 180

    - name: eval
      enter: { type: marker }                                   # app appends {"phase":"eval","event":"enter"} to $HPC_COMPOSE_JOB_DIR/phases/<svc>.jsonl
      # or enter: { type: log, service: client, pattern: "^Running .* tasks" }
      min_seconds: 10                                           # catches silent 0-sample crash-success
      expect_seconds: 1800
      warn_after_seconds: 2400
      watchdog:
        gpu: { window_seconds: 300, compute_below_pct: 10 }     # optional tighter window clipped to phase.entered_at

    # Repeating / concurrent training track example:
    # - name: epoch
    #   enter: { type: log, service: trainer, pattern: "^epoch [0-9]+ start" }
    #   repeat: true
    #   expect_count: 10
    # - name: checkpoint_flush
    #   track: io                                               # overlays main track without closing `epoch` or double-counting totals
    #   repeat: true
    #   enter: { type: log, service: trainer, pattern: "^step [0-9]+: checkpointing" }
    #   exit:  { type: log, service: trainer, pattern: "^step [0-9]+: checkpointed" }
    #   warn_after_seconds: 300
    #   expect_idle: [gpu]
```

### B.3 Critical Engineering Invariants & Edge Cases Solved

- **Naming & semantics:** Use `warn_after_seconds` (not `timeout_seconds`, which enforces hard kills in `ReadinessSpec`), and `expect_idle: [gpu|cpu]` so idle GPU-seconds are **always still measured and reported separately as `declared idle` vs `undeclared idle`** (epistemic honesty — never hiding waste!).
- **Exact boundary-clipped energy & idle conservation (`src/job/telemetry_summary.rs`):** Intersect consecutive covered physical-GPU pairs `[t0, t1]` with phase `[a, b]`, interpolate endpoint power `p(lo), p(hi)`, use left-sample-hold for idle seconds, subtract `CollectorCoverage` outages, and report any partial-coverage delta vs run summary as an explicit residual. Phases shorter than the 5s sampler interval report **`null` energy** (or explicit boundary uncertainty `power_at_boundary × detection_interval`), never fabricated precision. Disjoint `"main"`-track phases + `(unattributed)` sum **exactly** to the run total.
- **Byte-offset incremental log scanner + `\r` normalization + early disarm:** Logs write on batch node 0 (`src/render/service.rs:674-676`, same kernel page cache as supervisor). Check `stat -c %s`, `tail -c +$((offset+1))` up to last `\n`, normalize `\r`→`\n` (so `tqdm`/`lm-eval` progress bars don't hide matches), scan only eligible patterns, and disarm permanently once one-shot triggers latch. Validate patterns against the **POSIX ERE ∩ Rust `regex` common subset** (reject `\d`, `\b`, lazy quantifiers, backreferences) so `doctor phases --log-file` and in-job `grep -E` agree 100%.
- **Boundary honesty & clock skew:** Log triggers record both `ts_unix` (detected) and `not_before_unix` (prior poll); marker timestamps supplied by apps are accepted only within the detection interval. Warn in `lint` for non-Python runtimes that may block-buffer stdout.
- **Watchdog window clipping (`src/job/watchdog.rs`):** Clip `recent_window_samples` to `ts >= phase.entered_at` on phase transitions so idle load samples don't bleed into `eval` and trigger false alarms; apply `expect_idle` as a union across active tracks.
- **Zero-leak redaction in `jobs export` (`src/job/bundle.rs`):** Events record only phase names, counts, offsets, and timestamps — **never raw matched log text**. Exclude raw `phases/<svc>.jsonl` marker files by default like `control/`.

---

## 3. Workstream C — Ambient Visibility (`hpc-compose-bar`), 2FA/OTP UX & Policy-Safe Notification Hooks

### C.1 Policy-Safe Notification Transports (Zero Hole-Punching, Zero Login Daemons)

| Transport | Runs On | Needs Egress From | Works w/ Laptop Closed? | Status & Rule |
| :--- | :--- | :--- | :---: | :--- |
| **Laptop Pull-to-Push Relay (`hpc-compose-bar` / `events --since`)** | User's laptop | Laptop only | No (catches up on wake) | `[Proposed]` **Primary default:** native OS alerts + laptop webhooks (`ntfy` `X-Tag`, Gotify, Slack, shell hook). Tokens/URLs never touch cluster FS. Payloads contain **no log lines or paths** by default. |
| **Slurm Mail (`x-slurm.notify.email`)** | Slurm controller | Site mail relay | **Yes** | **Exists** — overnight dead-man's switch (`fail`, `end`, `time_limit_90`). Enhancement: user-local `default_notify_email` in `settings.toml` + `lint` hint when `time >= 4h` omits email. |
| **Terminal-Native Ambient (OSC-9/OSC-777 + `tmux`/`waybar`/SwiftBar script)** | Local / SSH TTY | None | N/A | `[Proposed]` Fastest first prototype ("first bar as a SwiftBar/Waybar/tmux plugin over `jobs list --with-status`"). |
| **Opt-In Login-Node Cron One-Shot Relay** | Login node (short-lived) | Login node (if site permits) | **Yes** | `[Proposed]` Strictly user-installed opt-in where site AUP allows; never installed as a daemon by `hpc-compose`. |
| **Compute-Node Webhooks / NAT Hole-Punching** | Compute node | Compute internet | — | **Explicitly rejected** *(Note: audit & clean up the `curl` webhook example in `docs/src/spec-reference.md` which implicitly assumes compute-node egress).* |

### C.2 Differentiating Capabilities for `hpc-compose-bar`

1. **Session Ledger ("Check Locally, Never Knock") + Keepalive Honesty:** Shows each cluster's mux status, idle-expiry countdown, explicit per-cluster keepalive policy (`off | while_jobs_active | cap_hours`, since polling <10m silently extends `ControlPersist=10m`!), and — when lapsed — states **which alerts still reach you** (*"still reaching you: Slurm mail end, fail, time_limit_90"*) alongside `[Renew in terminal]`.
2. **Actionability-Window Attention Triage:** Ranks jobs across clusters by `AttentionSummary` + `actionable_until_unix` — a 3 AM finished failure waits for the morning digest, whereas an idle GPU allocation or a low-runway walltime without checkpoint signal interrupts *now*.
3. **Walltime Runway, Repeating-Phase Overrun Projection & Preemption Rescue Audit:** Projects completion time from repeating `epoch` phases hours before `time_limit_90`; verifies whether `x-slurm.signal` + `requeue` + `resume` are configured; audits the full rescue chain (`signal.received` → `signal.forwarded` → `checkpoint_flush` → `requeued` → attempt N+1 `is_resume: true`), alerting immediately on any broken link.
4. **Phase-Aligned "Baseline Shadow":** Pin a baseline job per spec and display live per-phase deltas (`model_load 212s, 2.3× baseline`) as soon as each phase closes — **refusing** misleading comparisons if `host_facts` (GPU model) or `diff --against-spec` drifted.
5. **Live Burn Gauge with Honest Partial-Coverage Handling:** Displays Wh burned, undeclared idle share (`"1 GPU idle for 41 min"`), and observed %; hatches uncovered intervals and **hides** allocation-wide idle claims whenever coverage is partial (`docs/src/runbook.md:184`).
6. **One-Click Deterministic "3 AM Post-Mortem Card" (Zero LLM Required):** Shows chronological `first_failure`, phase at death, node, scheduler vs app cause (`diagnose_run`), collateral teardown exits greyed out by `seq`, final-60s RSS/VRAM/GPU sparkline `[Proposed]`, `status --verify` verdict, and copy-only/confirmed rerun (`up --remote --parent-job <id> --relation rerun`).
7. **Zero-SSH Local Spec-Drift Badge, Queue-to-Ready + `reach` Tunnel Manager & Contract-Driven Optional Pet:** Local drift check against cached `config_snapshot_yaml`; ready chime with 1-click `reach --remote --open`; opt-in pet skin mapped 1-to-1 to the deterministic state machine (off by default, animates once per transition).

---

## 4. Workstream D — Adaptive AI Monitor & MCP Layer (Future Work / Opt-In Companion)

### D.1 Hard Safety & Anti-Hallucination Architecture

- **The Enforcement Wall ("The Model May Explain a Run, Never Produce a Number"):**
  - Enforced in deterministic renderer code outside the LLM: every numeric value in structured AI output must be a **JSON-pointer reference** to a tool result (`call_id` + pointer), and a post-check **rejects bare digits in prose that no reference produced**. Ratios/deltas come strictly from `diff` or deterministic tools.
  - **Four Distinct Provenance Classes:** `measured` (sampler/Slurm) · `declared` (YAML spec) · `app_reported` (deterministic log extractor) · `inferred` (model prose with `evidence_refs`, zero bare numbers). Nulls under degraded coverage always propagate as `"not observed"`.
  - **Zero Alarm & Mutation Rights:** The adaptive layer **cannot** change Tier 0 icons, fire notifications, or invoke mutating tools (`hpc-compose-mcp` compiles strictly from `authorization_tier == "automatic-read-only"` in `docs/src/agent-command-policy.json`, stripping `--show-values`/`--show-script`). Prompt injection inside container stdout has **zero actuator surface** and cannot forge numbers.
- **Bounded Tool Budget & Per-Dive Caps (`hpc-compose-mcp`):**
  - 8 tight tools: `fleet` (cap 50 jobs), `status` (1 job), `stats` (1 job), `compare` (cap 4 jobs), `drift` (1 job), `events` (cap 200), `log_window` (`sensitive-output`: **off by default**, per-job consent + `[What was sent?]` transparency, local redaction, cap 200 lines / 16 KiB, max 3 calls/dive, indexed by `log_offset`), and `extract` (deterministic extraction returning series only, never raw log text, cap 10 metrics / 2,000 points).
  - **Zero tokens while healthy:** Wakes only on anomalies (`degraded`, `action_required`, `phase.overrun`, baseline divergence) or explicit user pull. Per-dive cap: `<= 6` tool calls, `~8k` tokens, max 1 dive per `(job, trigger)` per 30 min, memoized on event cursor. Default mode is **telemetry-only** (zero log text leaves the machine).
- **"LLM Drafts Declarative Artifacts Once; Deterministic Engine Executes Forever":**
  - Rather than burning tokens continuously, the LLM drafts reviewable **declarative `x-slurm.phases` triggers and `extract:` regex tables** (`regex` crate linear-time subset, locally verified for match coverage/monotonicity & checked against baseline logs, cached by `(image_digest, command_sha256)`).
  - Once approved (`[Approve and pin]`), the extraction rule lives beside the spec (or in `annotations.jsonl`) and renders inside the unified zero-CDN **uPlot + Rust SVG** Two-Track HTML canvas (bound strictly by reference; inline numbers rejected; exportable as single offline HTML) with **0 tokens on reps 2–N**.
- **Confounder-Aware Differential Drill-Down ("Why did `model_load` slow down vs Job Y?"):**
  - Deterministic differential table first (per-phase deltas, config drift, `host_facts` drift, `power_draw_w` vs `power_limit_w`), then model ranks hypotheses from a closed taxonomy (`cold_cache | node_heterogeneity | contention | config_drift | input_size | power_capping | other`) linked to table rows and drafts one discriminating rerun (copy-only).

### D.2 ICPE 2027 Future Work Paragraph & Follow-Up Research Evaluation

- **Paper placement (~100 words, ~0.10 pp merged into Conclusion/Outlook):** Frame `hpc-compose`'s 45 schemas, `agent-command-policy.json`, `events.jsonl`, and `annotations.jsonl` as a substrate for *measurement-grounded assistance* where the model is a one-time authoring aid producing reviewable declarative phase/extraction artifacts, never a runtime dependency or measurement source.
- **Follow-up paper evaluation sketch (replayed offline on `--archive-root` fault corpus):**
  1. *Numbers-by-reference channel:* unsupported-number rate, rejection rate, answer completeness (with vs. without enforcement).
  2. *Value of phases for diagnosis:* top-1 root-cause accuracy & tokens/diagnosis across `logs-only` vs `telemetry` vs `telemetry + phases` on fault-injected runs.
  3. *Anomaly-triggered vs fixed-interval polling:* tokens per job-hour & detection latency.
  4. *Model-drafted log triggers vs marker ground truth:* boundary error (seconds) and induced per-phase Wh error.

---

## 5. Workstream E — User Experience Design & End-to-End User Flows

### E.1 Four-Tier Progressive Disclosure & Two-Axis Visual Language

- **Tier 0 (1-second glance — menu bar / tray / `tmux` / optional pet):** Worst last-known attention wins (`✗1 ▲1 ●2`); shape carries state for monochrome bars (`·` / `◐` / `●` / `▲` / `✗` / `✓`, UTF-8 at `watch_ui.rs:3562-3580` + `●` at `term.rs:464`, ASCII fallbacks at `watch_ui.rs:3582`); freshness overlays as blue key `⚿` (`auth_required`) or hollow glyph `○` (`stale/offline`, after >3 missed intervals) without ever faking red; optional pet off by default, animates once per state entry.
- **Tier 1 (10-second triage — one popover card per job):** Mirrors `watch` vocabulary (`RUNNING` + `WALL` bar, unified horizontal phase strip `queue | boot | model_load | warmup | [eval] | teardown`, live GPU%/VRAM/W/kWh/idle/coverage, `AttentionSummary` headline, 1-click actions) + dedicated **3 AM Post-Mortem Card** (`OUTCOME`, `Cause`, `Fix`, `Where`, `Before` sparkline, `Log tail`, `Saved`, `Evidence: status --verify`).
- **Tier 2 (Minutes — terminal handoff):** Bar stores `{project_root, profile, job_id}` and launches exact CLI commands at project root. Read-only actions run immediately; mutating actions (`restart`, `cancel --graceful`, `up --relation rerun`, `down`) open the terminal and leave confirmation to the CLI (**never** passing `--yes`); disabled with reason when session lapsed; exiting terminal triggers immediate job refresh.
- **Tier 3 (On request — Adaptive AI Canvas):** Solid `━━ FACTS · deterministic · locked ━━` top half above dashed `┄┄ ADAPTIVE · generated · not verified ┄┄` bottom half with `[Inspect rule]`, `[Approve and pin]`, `[Dismiss]`, `[What was sent?]`.

### E.2 Six Verified End-to-End Researcher Flows

1. **Flow 1 (Authoring & Pre-Submit):** Base `eval.yaml` (with `metrics`, `watchdog`, `phases`) + `haicore.yaml` overlay → `--offline validate --strict-env`, `lint`, `plan --explain`, `explain --field x-slurm.partition`, `[Proposed] doctor phases --log-file <prev.log>`, `test --submit --dev-cluster`, `diff --against-spec --remote` → `up --remote --detach --format json` (1 OTP; `--dry-run` stays local, costing 0 OTP).
2. **Flow 2 (Happy-Path Ambient Run):** `◐ queued (Priority, est. start)` → `◐ boot` → `● model_load` → `● warmup` → `● eval 91%` → `complete_on` teardown (`vllm` shown stopped, not failed) → single final `job.finished` banner with summary metrics + `Export Bundle` / `Compare` (never emitting and retracting "completed" if artifact collection fails; never-start pending reasons like `PartitionTimeLimit`/`BadConstraints` raise `✗` while still pending).
3. **Flow 3 (3 AM Silent Crash / OOM Rescue):** Compute node logs `OUT_OF_MEMORY` (exit 137) + flushes telemetry + Slurm mail fires if configured → on wake, Flow 5 replays `events --since` → single coalesced alert opens deterministic Post-Mortem Card → optional consent-gated Tier 3 AI triage → bump `x-slurm.mem`, verify 1-field delta with `diff --against-spec --remote`, relaunch via `up --remote --parent-job <id> --relation rerun` (tracked in `jobs list --lineage`).
4. **Flow 4 (Wedged Job Burning Quota):** GPU drops to 0% with VRAM resident → card gauge reflects 0% immediately; after watchdog window (`resident_idle`) or `phase.overrun`, amber `▲` escalates after 30m/2 unused GPU-h → inspect via `logs --remote` + sibling `shell --service client --remote` (no 2nd OTP) → recover in-place via `restart client --wait --remote` OR stop cleanly keeping evidence via **`cancel --graceful --remote`** (`down --graceful` stays behind an explicit "Stop and clean up…" prompt warning that metadata is deleted).
5. **Flow 5 (2FA/OTP Expiry & Laptop Sleep Recovery):** On wake, mark non-terminal snapshots stale → run local routing-table/DNS check only for `offline/VPN?` (**never** probe TCP port 22, which can trip strict `fail2ban` rules) + local `ssh -O check` (**0 network packets**, 0 `fail2ban` attempts) + fail-closed `ProxyCommand=/usr/bin/false` → user clicks `[Refresh OTP]` (`[Proposed] remote login`, clearing stale socket first) → single batched fetch + `events --since <cursor>` (across requeue attempts if needed) delivers one coalesced summary per job.
6. **Flow 6 (Comparison & Paper Artifact Export):** `jobs list --lineage --remote` → `diff --jobs ... --remote [--by-phase] --format csv` (flagging any `uncovered_s > 0` runs) → `jobs export --remote --jobs ... --out ./publish-bundle --ro-crate --tarball` (fetches & verifies locally) → separate offline `jobs export --verify ./publish-bundle` + `--offline diff --jobs ... --archive-root ./publish-bundle --format csv`.

### E.3 Notification Hygiene & Anti-Fatigue Rules

- **Four severity levels:** `timeline` (card only) · `badge` (silent icon change) · `banner` (transient) · `alert` (persistent, phone-sink eligible).
- **Two dedup keys:** Supervisor events key on `(cluster, job, attempt, seq)`; observer-derived conditions (watchdog, auth) key on `(cluster, job, attempt, condition)` with open/resolved states. **Write ledger *before* delivery** (a crash loses a banner, never spams duplicates).
- **Anti-fatigue:** Default quiet hours (`22:00–07:00`), wake-up coalescing (`+N earlier events`), array-failure roll-ups (`<= 3` alerts/min global cap), scoped snooze mirrored to `annotations.jsonl` (escalation to `✗` breaks through snooze), and zero log text/paths in webhook payloads.

### E.4 Top 5 Code-Verified UX Friction Points Today

1. **Invisible/unsafe 2FA expiry (`ControlPersist=10m`, no `ssh -O check`, `auth_required` collapsed to `unreachable`).**
2. **Double-SSH + N+1 polling** (`probe_remote_binary` before every RPC at `remote.rs:926`, `jobs list` skips scheduler, no push-shaped `events.jsonl`).
3. **Broken/contradictory `watch` TUI header & unconfirmed `r` restart** (truncates warnings in `header_gauge_row` above `"all services healthy"`, `r` restarts immediately with no confirmation at `watch_ui.rs:2811-2824`, omits fleet watts & terminal summary, `"stopped"` → `"STATE"`, `"exited"` colored red).
4. **Laptop remote path loses TUI & drops overlay/profile context** (`watch --remote` bans TUI despite `build_interactive_ssh_args` in `shell --remote`; `remote_followup_hints` and `watch_ui.rs:5325` omit `-f` overlays and `--profile`).
5. **Opaque `RUNNING` interval, slow default watchdog (~40m), and missing `debug --archive-root` / `cancel --graceful --timeout`.**

---

## 6. Prioritized Rollout Strategy (Before Feb 4 ICPE Freeze vs. Post-Submission)

| Wave | Scope | Why Here |
| :--- | :--- | :--- |
| **Wave 1 — Pre-`v0.4.0` Freeze (~6–8 Days, Maximum ICPE ROI)** | **(1) Evaluation fault/counter harness** (fault drills, `dev-cluster` `node1` simgpu fix, scripted simgpu claim profile, textbook + gap-aware manual baselines, 1 Hz NVML energy-counter logger); **(2) Read-side `stats --by-phase`** over canonical built-in phases (`queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail`); **(3) P0 state-machine bugs + ~1.5d `watch_ui` fixes** (leaf readiness `readiness.rs:202-231`, `status.rs:220-238`, `scheduler.rs:375-384`, `term.rs:576-578`, dedicated attention row, `y`-only `r` confirm modal, shared `HintContext`, `STOP`, fleet watts, one-shot terminal hold-frame summary); **(4) `HostFacts`/`evidence` in `diff.rs` + `"attempt k of n only"` disclosure** *(optional: `MaxStepCount` lint check & `cleanup()` monotonic terminal write)*. | Directly powers our balanced multi-pillar Section 4 (Table 1, Table 2 centerpiece, Figure 2) and eliminates live `watch` hazards without delaying the Feb 4 deadline. |
| **Wave 2 — `v0.5.0` Core Extensions** | Full `x-slurm.phases` (`service`/`marker`/`log` triggers + `expect_idle` + `warn_after_seconds` + `diff --jobs --by-phase` + `doctor phases --log-file`), append-only `events.jsonl` + `events --since` + `AttentionSummary`, `ssh -O check` / `remote login` / `reason_kind: auth_required`, batched `jobs list --with-status`, PTY `watch --remote` (gated on `RemoteBinary.version`), zero-CDN offline HTML report (`stats --html`, `diff --html`, `jobs export --report` + uPlot + Rust SVG), `debug --archive-root`, cross-attempt summary rollup, full enum/7-reader refactor. | Completes the full contract needed for rock-solid ambient tooling and interactive offline reports without rushing high-risk Bash log scanning pre-freeze. |
| **Wave 3 — External Companions & Follow-Up Paper** | **Separate-repo 2-day Rust `hpc-compose-bar` CLI** ("One Brain, Many Faces": `tmux` / `SwiftBar` / `Waybar`, works on `v0.4.0` today via `HPC_COMPOSE_REMOTE_SSH_OPTS`, later adding thin native macOS Swift + Linux `ksni` edge shells + pet) and **`hpc-compose-mcp` + Two-Track Adaptive AI Monitor** (numbers-by-reference wall, model-drafted declarative triggers/extractors, fault-injection evaluation paper). | Drives community adoption (strong SPEC RG evidence!) and becomes a genuine follow-up research publication without bloating core or risking AEC paid-API/anonymity traps. |

---

## 7. Workstream F — ICPE 2027 Manuscript & Empirical Evaluation Redesign

*Authoritative balanced multi-pillar specification lives in [`icpe2027-consolidated-assessment.md`](icpe2027-consolidated-assessment.md#e-balanced-icpe-2027-evaluation--paper-framing-multi-pillar-methodologically-bulletproof).*

### F.1 Current Doubts & Early UX-Proof Ideas

- **Core user doubt:** *"That the evaluation truly measures or assesses what we want to show, and not just what someone else could also do, maybe more 'manually' ... having just CLI stuff or boring templating is not going to cut it."*
- **Balanced framing resolved in [`icpe2027-consolidated-assessment.md`](icpe2027-consolidated-assessment.md):** Keep R6's analytic fault-injection rigor while evaluating **all five core pillars** (multi-service orchestration & recovery, closed-loop RO-Crate provenance/redaction/replay, multi-metric fault-honest observability across utilization/idle/watchdog/coverage/energy, phase amortization, and shipped UX in Section 5 & demo video — cutting the 2FA table from the 4-page paper while keeping a crisp 35s shipped-CLI fault-triage split-screen in the video).

### F.2 Balanced Multi-Pillar Section 4 Summary (~1.25 Pages, ~40–50 GPU-h Total, ~30 Min `./check.sh`)

- **Shared Setup:** Pinned HAICORE `normal` A100 node (exclusive for latency-sensitive runs); digest-pinned images + ungated 7–8B model (`lm_eval --limit`); paired observers (`hpc-compose`, persistent manual `nvidia-smi --loop`, 1 Hz NVML cumulative energy counter); all campaign jobs exported in **one** `jobs export` call.
- **Table 1 — Observer Cost, Multi-Metric Fidelity & Lifecycle Control (1-col):** Blocked perturbation (5 arms: `off`, manual `--loop`, `30s`/`5s`/`1s`, per-run p99 latency Δ with bootstrap CI) + steady/bursty NVML counter fidelity + Slurm control-plane ops/hr (2-node step-count scaling live on `dev-cluster`). Concedes manual `--loop` ties/wins on fault-free cost.
- **Table 2 — Multi-Metric Fault Honesty, Lifecycle Recovery & Provenance Integrity (2-col, THE CENTERPIECE):**
  - *Group A (Telemetry & Watchdog Fault Honesty):* Load-transition faults on analytic `dev-cluster` (`250W`/`25W` `simgpu`) + real A100 30s/120s blackouts against **both** textbook naive and gap-aware manual baselines — reporting **idle GPU-s, energy Wh, watchdog gating, `uncovered_s`, and degraded flags**, plus honest negative rows (`preemption/requeue` latest-attempt-only & `unobserved_tail`).
  - *Group B (Multi-Service Lifecycle & Recovery, live `dev-cluster`):* `complete_on` clean companion teardown, in-place `restart client` keeping warm server allocation, `cancel --graceful` salvaging partial outputs + metadata.
  - *Group C (Provenance, Tamper & Redaction Integrity, `detected / injected`):* 1-byte archive tamper (`jobs export --verify`), single-field spec mutations (`diff --against-spec`), 15 identifier redaction canaries + pseudonym grammar check.
- **Figure 2 — Coupled Multi-Service Phase Attribution & Amortization (1-col stacked bars):** 1m / 5m / 20m `vLLM` + `lm_eval` runs (×8 randomized) via read-side `stats --by-phase` (`queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail`), cross-validated against manual `date` markers; shows GPU-s (util + idle) and GPU-Wh outside serving shrinking with work size while `diff` provenance (`+ host` rows) proves only `--limit` varied.
- **Round-Trip Verification Paragraph (~30 min `./check.sh`):** Offline recomputation of every number via `jobs export --verify` + `--offline --archive-root`, live cluster-to-bundle equality on `dev-cluster`, explicit `"known answer, simulated GPU"` vs. `"replay, real A100"` labels, plus optional sealed zero-CDN `report.html` (uPlot + Rust SVG) as a 1-minute zero-install reviewer entry point.

#### Pre-Flight Verification Items Before Starting M7 Pilots

1. **Test Slurm `MaxStepCount` on `dev-cluster`:** Confirm whether 2 fan-out `srun` steps/tick exhausts ~40,000 default (~28h at 5s, ~5.6h at 1s); if confirmed, add a Wave 1 static `lint` warning.
2. **Verify HAICORE NVML energy counter & `normal` partition spelling:** Confirm unprivileged `nvmlDeviceGetTotalEnergyConsumption` readability, exact GRES spelling (`gpu:1` vs. `gpu:full:1`), and `--exclusive` policy.
3. **Fix `dev-cluster` `node1` GPU GRES & verify PATH-shadow fault injection:** **Confirmed blocker on disk:** `dev-cluster/slurm.conf:81-82, 90-92` & `entrypoint.sh:137-150` expose `simgpu`/`nvidia-smi` only on `node2`, causing every 2-node GPU tick to degrade (`1/2 nodes`). Add `simgpu` GRES to `node1` (or drill override) and confirm PATH-shadowed `nvidia-smi` reaches `command -v nvidia-smi`.
4. **Related-work & citation checks:** Verify Yang, Adámek, Armour (`arXiv:2312.02741`) and add admin-deployed cluster monitors (`EAR`, `ClusterCockpit`, `DCGM-Exporter`, `Zeus`) to Section 6.
