# `hpc-compose` Implementation Progress Tracker

> **Purpose:** Single checkbox-driven execution tracker for working stage-by-stage across sessions.
> **Scope Policy:** Do **not** cut features prematurely for a fixed deadline; build cleanly stage-by-stage until the user calls stop.
> **Prior-Art Reuse Policy:** Drawing relevant code and patterns from compatible-licensed open-source prior art (`SlurmHUD`, `SlurmBar`, `CodexBar`, `uPlot`, `ksni`, `turm`, `nvitop`, etc.) is explicitly encouraged when helpful — verify license compatibility and add proper attribution/notice before integrating.
> **Authoritative Design Docs:**
>
> - Master blueprint & resolved decisions: [icpe2027-consolidated-assessment.md](icpe2027-consolidated-assessment.md)
> - UI stack, visual tokens, `watch` TUI & offline HTML spec: [ui-architecture-and-design-spec.md](ui-architecture-and-design-spec.md)
> - Living ideas & schema details: [icpe2027-ideas-and-improvements.md](icpe2027-ideas-and-improvements.md)
> - ICPE 2027 artifact, campaign, paper & video plan: [icpe2027-artifact-plan.md](icpe2027-artifact-plan.md)

## Status Legend & Working Rules

- `[ ]` Not started
- `[~]` In progress
- `[x]` Done and verified
- `[!]` Blocked (note blocker inline)

**Rules for every session:**

1. Preserve `AGENTS.md` invariants: single-allocation Slurm scope, thin `src/main.rs`, strict acyclic module DAG (`tests/architecture_contracts.rs`), coverage gates (`92/91/88%` core), additive `OUTPUT_SCHEMA_VERSION = 1` changes, and zero persistent login-node daemon / zero HTTP client / zero LLM inside core `hpc-compose`.
2. Before marking a stage `[x]`, run its verification commands and record any deviations or new findings in the **Session Handoff Log** at the bottom.
3. Update checkboxes in this file as tasks complete so any fresh session can resume cleanly.
4. **Hard pause before Stage 5:** Stage 5 design is drafted as a blueprint, **not finalized**. Stop and grill the user on the 5 open questions in the Stage 5 Gate (recommend `/grill-me`) before writing Stage 5 code.

---

## Stage Overview

| Stage | Focus | Status | Primary Reference |
| :--- | :--- | :--- | :--- |
| **Stage 0** | Pre-Flight Checks & Repo Hygiene | `[~]` | [Assessment §4.E.3](icpe2027-consolidated-assessment.md) · [Artifact Plan §3.2 & §7](icpe2027-artifact-plan.md) |
| **Stage 1A** | P0 State Machine & Supervisor Fixes | `[x]` | [Assessment §4.A.1](icpe2027-consolidated-assessment.md) · [Ideas §1.A.1](icpe2027-ideas-and-improvements.md) |
| **Stage 1B** | `watch` TUI Redesign & Remote PTY | `[x]` | [UI Spec §4](ui-architecture-and-design-spec.md) · [Ideas §5](icpe2027-ideas-and-improvements.md) |
| **Stage 1C** | Diff, Telemetry Disclosures & Eval Harness | `[x]` | [Assessment §4.E](icpe2027-consolidated-assessment.md) · [UI Spec §5.2](ui-architecture-and-design-spec.md) |
| **Stage 2** | `events.jsonl`, `AttentionSummary`, 2FA Guard & Fleet Polling | `[x]` | [Assessment §4.A.2 & §4.C](icpe2027-consolidated-assessment.md) · [UI Spec §2.2](ui-architecture-and-design-spec.md) |
| **Stage 3** | Declarative Semantic Phases (`x-slurm.phases` & `--by-phase`) | `[x]` | [Assessment §4.B](icpe2027-consolidated-assessment.md) · [Ideas §2](icpe2027-ideas-and-improvements.md) |
| **Stage 4** | Zero-CDN Offline Interactive HTML Report & Shared Rust SVG Writer | `[x]` | [UI Spec §3 & §5](ui-architecture-and-design-spec.md) |
| **Stage 5** | External Companions (`hpc-compose-bar` + `hpc-compose-mcp` / AI Monitor) — **Grill User First** | `[x]` | [UI Spec §1–§3](ui-architecture-and-design-spec.md) · [Assessment §4.C & §4.D](icpe2027-consolidated-assessment.md) |
| **Stage 6** | Release Freeze, Real HAICORE A100 Campaigns, Artifact Bundle, Paper & Video | `[ ]` | [Artifact Plan §4–§7](icpe2027-artifact-plan.md) · [Assessment §4.E](icpe2027-consolidated-assessment.md) |

---

## Stage 0 — Pre-Flight Checks & Repo Hygiene

Run the quick technical probes early and clean up confirmed drift before major feature work or cluster campaigns.

- [x] **0.1 `dev-cluster` 2-node `simgpu` GRES & PATH-shadow probe:** Fix `dev-cluster/slurm.conf` (`node1` currently has 0 GPUs) and `dev-cluster/entrypoint.sh` (`nvidia-smi` symlink only on nodes listed in `gres.conf`) so 2-node GPU drills succeed cleanly; verify PATH-shadowed hanging `nvidia-smi` intercepts `command -v nvidia-smi` (`src/render/metrics.rs`). *(Added `DEVCLUSTER_SIMGPU_NODES=all` + `scripts/devcluster.sh simgpu {all|default}` keeping default `node1` CPU-only for policy tests; verified 2-node `2/2` non-degraded GPU/CPU coverage and PATH-shadowed `sampler_timeout` without teardown hang.)*
- [x] **0.2 Slurm `MaxStepCount` exhaustion check:** Lower `MaxStepCount` on `dev-cluster` to confirm whether multi-node fan-out `srun` sampler ticks hit Slurm's ~40,000 step ceiling; if confirmed, plan/add a static `lint` warning. *(Confirmed cumulative cap at `MaxStepCount=10` on Slurm 25.11.2 with graceful `batch_node` degradation; added static lint rule `HPC015` in `src/lint/mod.rs` + docs/tests.)*
- [~] **0.3 HAICORE live environment probe:** Verify unprivileged `nvmlDeviceGetTotalEnergyConsumption` access on a HAICORE A100 node, exact `normal` GRES syntax (`gpu:1` vs. `gpu:full:1`), and `--exclusive` policy. *(NVML `total_energy_consumption_mj` FFI probe in `src/job/metrics_probe.rs` & `HPC_SLURM_EXCLUSIVE` / energy probe flags in `scripts/remote_gpu_e2e.sh` landed; live 1-OTP HAICORE A100 check awaits user SSH session.)*
- [x] **0.4 Clean up compute-node `curl` webhook example:** Replace or caveat the compute-node `curl` webhook snippet in [docs/src/spec-reference.md](../src/spec-reference.md) (`L1194`) to align with the policy-safe notification architecture.
- [~] **0.5 Release & archival metadata hygiene (non-blocking until freeze, track early):** Verify `CHANGELOG.md` `[Unreleased]` vs. target release, `Formula/hpc-compose.rb` (`0.1.52` → release PR), ORCID IDs in `CITATION.cff` / `.zenodo.json` / `codemeta.json`, Zenodo DOI reservation, ICPE chair email, HAICORE redacted-telemetry publication confirmation, and external non-author replicator invite. *(Tracked for Stage 6 release freeze: ORCIDs, Zenodo DOI, chair email, HAICORE data policy, external replicator.)*
- [x] **0.6 Literature citation verification:** Confirm exact bibliographic metadata for `nvidia-smi` power-sampling sensor validity (`arXiv:2312.02741`) and admin-deployed cluster monitoring/energy related work (EAR, ClusterCockpit, DCGM-Exporter, Zeus). *(Verified entries saved in `docs/plans/verified-references.bib`.)*

---

## Stage 1A — P0 State Machine & Supervisor Fixes

Reference: [icpe2027-consolidated-assessment.md §4.A.1](icpe2027-consolidated-assessment.md)

- [x] **1A.1 Leaf-service readiness checks:** Fix `src/render/readiness.rs` (`L202-231`) so services with `readiness:` always execute `wait_until_<svc>_ready` even when no downstream service has `depends_on: condition: service_healthy`.
- [x] **1A.2 Preserve `PsServiceRow.healthy` after exit & in `--archive-root`:** Fix `src/job/status.rs` (`L220-238`) so terminal health is retained (fixing `src/commands/runtime/smoke_test.rs:48` and offline archive replay parity).
- [x] **1A.3 Check `scheduler.terminal` before stale Slurm PID:** Fix `src/job/scheduler.rs` (`L375-384`) so services killed by `SIGKILL` / `TIMEOUT` / `OOM` do not remain stuck in `"running"`/`"ready"` and trigger false `verify.rs:153-164` failures.
- [x] **1A.4 Monotonic terminal `cleanup()` & atomic writes:**
  - Separate `lifecycle` stage (`running` | `stopping` | `collecting_artifacts` | `staging_out` | `terminal`) from terminal `status` in `state.json` (`src/render/supervisor.rs:244-281`); write terminal `COMPLETED` / `FAILED` / `CANCELLED` **once** after `collect_artifacts` and `stage_out_paths`.
  - Use PID-unique `.tmp.$$` atomic renames in supervisor/metrics writes.
  - Make runtime symlink swaps atomic (`ln -sfn` / `mv -T`, fixing `runtime_env.rs:583-592`).
  - Clear stale `control/stop.request` on startup/requeue (`supervisor.rs:101-102`).
  - Fix watchdog `started_at` fallback parity across supervisor and status paths.
- [x] **1A.5 Formal Rust enums & centralized `ServiceRuntimeStateFile`:** Replace scattered raw stringly-typed status checks with typed enums and one canonical deserializer; ensure `src/term.rs:578` colors clean `"exited"` (exit code 0) neutrally/positively instead of `danger` red.
- [x] **1A.6 Stage 1A verification:** Unit + fake-tool integration tests for every P0 bug; `just check` and `just test-linux` green.

---

## Stage 1B — `watch` TUI Redesign & Remote PTY

Reference: [ui-architecture-and-design-spec.md §4](ui-architecture-and-design-spec.md) · keep hand-rolled `crossterm` pure-function renderer (`src/watch_ui.rs`, no third-party TUI crate).

- [x] **1B.1 Dedicated never-truncated attention row + `fit_segments`:** Extract highest-priority warning/degraded/watchdog/auth alerts out of `header_gauge_row` (`watch_ui.rs:3853-3855`) into a dedicated top-priority attention row that never gets silently sliced off above `"all N services healthy"` (`L3963-3974`).
- [x] **1B.2 Destructive-action `y`-only confirmation modal:** Gate `r` (`watch_ui.rs:2811-2824`) behind `InputMode::Confirm` (`y` confirms, `n`/`Esc` cancels); add `c` for graceful stop (`cancel --graceful`) by lifting `graceful_cleanup_already_finished` into shared `runtime_control`. Add `--readonly` flag.
- [x] **1B.3 Shared `HintContext` & honest clipboard UX:** Fix `command_hint_for_key` (`watch_ui.rs:5325`) and `remote_followup_hints` (`remote.rs:2706`) to preserve `-f` overlays and `--profile` from `SubmissionRecord` (`src/job/model.rs:24, 76`). Fix `y` copy-hint honesty over SSH/tmux OSC-52 and print fallback command on exit.
- [x] **1B.4 Status labels, fleet watts, and terminal hold-frame:** Add missing `"stopped"` → `STOP` label (`watch_ui.rs:5071-5103`), clean up `collector_coverage_summaries(..., 1)` (`L1429`), display fleet GPU watts in header, and show a clean post-completion hold-frame summary (duration, exit status, energy/coverage, next commands) instead of abrupt exit.
- [x] **1B.5 Interactive PTY `watch --remote`:** Unblock `watch --remote --watch-mode tui` (`src/commands/mod.rs:1173-1193`) via `build_interactive_ssh_args` (`remote.rs:1909-1916`), passing `--hint-*`, `--glyphs`, and `NO_COLOR` gated on `RemoteBinary.version` (`probe_remote_binary`).
- [x] **1B.6 Power navigation & responsive layout breakpoints:** Add `v` (evidence/coverage drawer), `x` (export/share hint), `1`–`9` service jump, `p` (pause log follow), phase strip (wired cleanly to Stage 3), and wide-terminal (`>=160x40`) telemetry band + ASCII fallback parity (`--glyphs ascii`).
- [x] **1B.7 Offline replay mode (`watch --archive-root`):** Allow `watch` to inspect a sealed archived run offline for post-mortem triage and demos.
- [x] **1B.8 Stage 1B verification:** Golden-frame snapshot tests at narrow/standard/wide breakpoints (UTF-8 + ASCII), `just check`, and remote PTY smoke test on `dev-cluster`.

---

## Stage 1C — Diff, Telemetry Disclosures & Evaluation Harness Foundations

Reference: [icpe2027-consolidated-assessment.md §4.E](icpe2027-consolidated-assessment.md) · [ui-architecture-and-design-spec.md §5.2](ui-architecture-and-design-spec.md)

- [x] **1C.1 `HostFacts` & `evidence` sections in `src/job/diff.rs`:** Read `host.json` (`GPU model`, driver, VRAM, MIG, kernel, Slurm/runtime version) and telemetry coverage/scope/degraded counts into `JobMatrixReport` so hardware confounders (`A100-80G` vs. `H100-80G`) and unequal coverage surface automatically.
- [x] **1C.2 Honest telemetry coverage disclosures (`src/job/telemetry_summary.rs`):**
  - Surface `"attempt k of n only"` disclosure when metrics cover only the latest requeue attempt.
  - Account for `unobserved_tail` (between `stop_metrics_sampler` and final `collect_artifacts` / `stage_out_paths`).
  - Count and report skipped malformed JSONL lines in `read_jsonl` (`L206-219`) instead of dropping silently.
- [x] **1C.3 Evaluation fault-injection & paired-observer harness:** Build reusable harnesses for:
  - Analytic simulated-GPU load-transition blackout drills on `dev-cluster` (`250W` claimed / `25W` idle, hanging `nvidia-smi`, 1-of-2-node frozen `slurmd` watchdog suppression, node loss, walltime kill, requeue, `restart`, `cancel --graceful`).
  - Paired NVML 1 Hz cumulative energy reference logger + two honest manual baselines (textbook trapezoid/naive idle + independent gap-aware script).
- [x] **1C.4 Stage 1C verification:** Unit/integration tests for `diff.rs` `HostFacts` & `telemetry_summary.rs` disclosures, schema checks (`just docs-check`), `just ci`, and `just dev-cluster-e2e`.

---

## Stage 2 — `events.jsonl`, `AttentionSummary`, 2FA Guard & Fleet Polling

Reference: [icpe2027-consolidated-assessment.md §4.A.2 & §4.C](icpe2027-consolidated-assessment.md) · [ui-architecture-and-design-spec.md §2.2](ui-architecture-and-design-spec.md)

- [x] **2.1 Append-only `events.jsonl` & `hpc-compose events`:**
  - Single supervisor writer emitting monotonic `seq`, `ts`, `kind` (`service.*`, `signal.received`, `phase.*`, `watchdog.*`, `job.finished`), and `log_offset` byte cursors.
  - CLI command `hpc-compose events [--since <seq>] [--format json]` + schema registration + `agent-command-policy.json` (`automatic-read-only`).
  - Export, redact, and hash-seal `events.jsonl` inside `jobs export` and verify in `jobs export --verify`.
- [x] **2.2 Orthogonal `AttentionSummary` & `Freshness` contract:** Add additive `attention` (`ok` | `running` | `completed` | `degraded` | `action_required` | `failed`) and `freshness` (`live` | `stale` | `auth_required` | `offline`) fields to status/list JSON outputs (under `OUTPUT_SCHEMA_VERSION = 1`).
- [x] **2.3 Fail-closed 2FA/OTP guard & explicit remote session commands:**
  - Local `ssh -O check` + fail-closed `-o BatchMode=yes -o ControlMaster=no -o ProxyCommand=/usr/bin/false` for non-interactive polling, returning structured `reason_kind: "auth_required"` with **0 network packets**.
  - Add `hpc-compose remote login|status|logout` with session-expiry awareness (measure whether `ssh -O check` resets OpenSSH `ControlPersist`).
  - Add `scripts/devcluster_otp_e2e.sh` acceptance test proving **0 new `sshd` auth-log lines** on a poll with no master socket.
- [x] **2.4 Fleet & remote efficiency:**
  - Cache `probe_remote_binary` version checks per remote session/TTL.
  - Add batched `hpc-compose jobs list --with-status [--all-profiles] --format json` (single remote round-trip per profile).
  - Add `debug --archive-root`, RPC deduplication where redundant calls occur, `--timeout` on `cancel --graceful` / `down --graceful`, and `diff --jobs --remote` tests.
- [x] **2.5 Stage 2 verification:** `just ci`, `just docs-check`, `just examples-check`, `just test-linux`, `just dev-cluster-e2e`, `just dev-cluster-otp-e2e`.

---

## Stage 3 — Declarative Semantic Phases (`x-slurm.phases` & `--by-phase`)

Reference: [icpe2027-consolidated-assessment.md §4.B](icpe2027-consolidated-assessment.md) · [icpe2027-ideas-and-improvements.md §2](icpe2027-ideas-and-improvements.md)

- [x] **3.1 Slice 1 — Read-side canonical built-in phases (`stats --by-phase` & `diff --jobs --by-phase`):**
  - Partition every job cleanly into canonical phases: `queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail` (using existing `ready_at`, Slurm submit/start/end, and sampler bounds).
  - Enforce exact boundary-clipped conservation: sum of phase durations, idle GPU-seconds, and GPU-Wh equals total within documented tolerance; partial coverage stays honestly flagged per phase.
- [x] **3.2 Slice 2 — Declarative `x-slurm.phases` (`type: service` + `type: marker`):**
  - Additive YAML schema in `src/spec/observability.rs` + `SlurmConfig.phases` (`warn_after_seconds`, `min_seconds`, `expect_seconds`, `expect_idle: [gpu|cpu]`, `repeat`, `expect_count`) with strict validation in `src/spec/validation.rs`.
  - Expose `$HPC_COMPOSE_PHASE_FILE` JSONL marker file for user scripts; emit `phase.entered` / `phase.exited` / `phase.overrun` events into `events.jsonl`.
  - Separate `declared_idle` vs. `undeclared_idle` in `stats --by-phase` and watchdog gating.
- [x] **3.3 Slice 3 — Incremental `type: log` phase trigger scanner:**
  - Bounded incremental byte-offset scanner (`\r` → `\n` normalization, early disarm once matched, linear-time POSIX ERE ∩ Rust `regex` subset validated statically).
  - Add `hpc-compose doctor phases --log-file <PATH>` to dry-run and verify phase triggers locally before spending cluster hours.
- [x] **3.4 Slice 4 — Concurrent `track:` overlays & clipped per-phase watchdog windows:**
  - Support orthogonal secondary phase tracks without breaking primary phase conservation.
  - Clip watchdog idle-detection windows strictly to non-`expect_idle` intervals.
- [x] **3.5 Wire phases into `watch`, `examples/`, and docs:** Show live phase progress/overrun in `watch` TUI phase strip; update runnable examples and `docs/src/spec-reference.md`.
- [x] **3.6 Stage 3 verification:** Conservation property tests, fake-tool + `dev-cluster` end-to-end phase tests, `just ci`, `just docs-check`, `just examples-check`, `just test-linux`.

---

## Stage 4 — Zero-CDN Offline Interactive HTML Report & Shared Rust SVG Writer

Reference: [ui-architecture-and-design-spec.md §3 & §5](ui-architecture-and-design-spec.md)

- [x] **4.1 Shared visual design tokens JSON:** Commit single WCAG 2.1 AA / CIELAB / Machado-2009 CVD-verified design token JSON file (light + dark palettes, `#00669E` light `auth_required` banner label, 45-degree hatch rules, tabular numerals, 6 canonical glyphs + ASCII fallbacks) consumed by TUI, SVG writer, HTML report, and Stage 5 companions.
- [x] **4.2 Shared deterministic Rust SVG writer:** Single Rust SVG figure renderer powering both CLI figure export and HTML report `"Export Paper Figure (SVG)"` + `@media print` (guarantees paper Figure 2 and interactive artifact share one code path).
- [x] **4.3 Single-run offline HTML report (`stats --html` & `jobs export --report`):**
  - Zero external network requests, browser-enforced `Content-Security-Policy: default-src 'none'`.
  - Inline minified `uPlot` (~47.9 KB Canvas 2D; verify MIT license & notice) for 100k-point synchronized timelines with visible null/blackout gaps (`spanGaps: false`), Perfetto-style drag selection inspector, phase bands, and self-verifying JS-vs-Rust trust strip.
- [x] **4.4 Multi-run comparison HTML report (`diff --html`):**
  - Diff-only Factor-Isolation Matrix incorporating `HostFacts` (`host.json`) with amber confounder highlights.
  - Statistical & coverage guardrails: default inclusion requires `>=95%` coverage, `allocation` scope on multi-node jobs, non-failed terminal state; dashed excluded lines with exploratory `[include]` toggle; Rust-computed 95% CIs only for `n >= 3` (`n = 2` range only); explicit `n = k of m runs`; `"not comparable"` on unequal coverage; phase-aligned overlay (`t = 0` at phase start).
- [x] **4.5 Stage 4 verification:** Deterministic HTML/SVG snapshot tests, CSP offline verification (zero external URLs/CDNs), accessibility/contrast check, `just ci`, `just docs-check`.

---

## Stage 5 — External Companions (`hpc-compose-bar` & Adaptive AI Monitor / `hpc-compose-mcp`)

> **STOP AND GRILL THE USER BEFORE STARTING STAGE 5.**
> Architectural blueprints are already documented in [ui-architecture-and-design-spec.md §1–§3](ui-architecture-and-design-spec.md) and [icpe2027-consolidated-assessment.md §4.C–§4.D](icpe2027-consolidated-assessment.md), **not yet finalized**. Use `/grill-me` (or ask directly) to lock down the 5 open questions below before creating repos or writing code.

### Stage 5 Decision Gate (Locked In)

- [x] **Q1 — Repo layout:** Isolated sub-crates in this repo (`companions/hpc-compose-bar` and `companions/hpc-compose-mcp`) with their own `[workspace]` + `Cargo.lock`, consuming `hpc-compose` strictly via CLI (`--format json`) + JSON schemas (zero Rust library link to `hpc_compose`).
- [x] **Q2 — Starting host for `hpc-compose-bar`:** Both in sequence — Rust CLI brain + `tmux` / SwiftBar / Waybar renderers first, plus native macOS Swift 6.4 SwiftUI `MenuBarExtra(.window)` shell (`companions/hpc-compose-bar/macos`) and Linux `ksni` D-Bus tray adapter over `snapshot.json`.
- [x] **Q3 — Status pet design:** Opt-in (`pet_enabled = false` default) minimal monochrome pixel/vector ear-tufted creature mapped strictly to `AttentionSummary × Freshness` (static at rest with 0 timers, `<=3`-frame `3×30ms` one-shot transitions, deterministic 5-cell ASCII/UTF-8 fallback).
- [x] **Q4 — Daily notification sinks:** Native macOS notifications (`UNUserNotificationCenter` / `terminal-notifier` / argv `osascript`), terminal-native `OSC-9` / `OSC-777` + `tmux`, Linux `notify-send`, laptop-outbound `ntfy` (via `/usr/bin/curl` with `X-Tag` dedup), and custom argv-only local shell hook.
- [x] **Q5 — Adaptive AI Monitor UI home:** Coding-agent chat via `companions/hpc-compose-mcp` + opt-in Tier 3 Adaptive panel in the single-run offline HTML report (`src/report/html.rs`, strictly below a hard `FACTS` vs `ADAPTIVE` divider).

### Stage 5A — `hpc-compose-bar` (Ambient Visibility & Policy-Safe Notifications)

- [x] **5A.1 Core snapshot brain & fail-closed poller:** Config + `projects.toml`, fail-closed `ssh -O check` + `ProxyCommand=/usr/bin/false` fetch guard, `AttentionSummary × Freshness` reducer, atomic `snapshot.json`, wake detection, explicit keepalive policy, command audit log, `--demo` mode, JSON-schema fixture tests against `hpc-compose schema --output`.
- [x] **5A.2 Host renderers (per Q2 decision):** `tmux` / SwiftBar / Waybar renderers and/or native macOS Swift `MenuBarExtra` shell + Linux `ksni` D-Bus tray adapter (drawing from compatible-licensed `SlurmHUD`, `SlurmBar`, `CodexBar`, `ksni` patterns with attribution).
- [x] **5A.3 Safe terminal hand-off & notifications:** Argv-only terminal launcher (validated job ID regex, zero `--yes` on mutating verbs), ledger-first deduplicated notifications for user-chosen sinks (per Q4), optional opt-in static-template pet with <=3-frame one-shot transitions (per Q3).

### Stage 5B — `hpc-compose-mcp` & Measurement-Grounded Adaptive AI Monitor

- [x] **5B.1 Core-side non-authoritative wall (`annotations.jsonl`):** Define `<job_root>/annotations.jsonl` schema and ensure `jobs export` excludes non-authoritative AI notes by default.
- [x] **5B.2 Policy-compiled read-only `hpc-compose-mcp` server:** Mechanically compile the 8 bounded tools (`fleet`, `status`, `stats`, `compare`, `drift`, `events`, consent-gated `log_window`, `extract`) solely from `automatic-read-only` entries in `docs/src/agent-command-policy.json`, compiling out `--show-values` and `--show-script` (zero actuator surface, telemetry-only default).
- [x] **5B.3 Numbers-by-Reference enforcement & declarative drafting:** Deterministic post-checker rejecting any bare prose digits not bound to a verified `(call_id, json_pointer)` tool result; four provenance classes (`measured`, `declared`, `app_reported`, `inferred`); anomaly-triggered O(1)-token wakeups; locally self-verified drafted `x-slurm.phases` / `extract:` specs cached by `(image_digest, command_sha256)`.
- [x] **5B.4 Offline benchmark harness:** Evaluate numbers-by-reference accuracy, hallucination/unsupported-number rate, diagnosis accuracy, and token cost over archived fault-injected `--archive-root` runs (zero live API key required for reproducible artifact checks).

---

## Stage 6 — Release Freeze, HAICORE Campaigns, Artifact Bundle, Paper & Video

Reference: [icpe2027-artifact-plan.md §4–§7](icpe2027-artifact-plan.md) · [icpe2027-consolidated-assessment.md §4.E](icpe2027-consolidated-assessment.md)

- [ ] **6.1 Release freeze & tag:** Finalize `CHANGELOG.md`, run full `just ci`, `just release-check`, `just test-linux`, `just dev-cluster-e2e`, `just dev-cluster-otp-e2e`; cut release tag and merge automated `Formula/hpc-compose.rb` update.
- [ ] **6.2 Real HAICORE A100 campaigns (~40–50 GPU-h total):**
  - Blocked perturbation & fidelity study (5 arms × 10 blocks; paired steady + coprime-bursty runs vs. 1 Hz NVML cumulative energy).
  - Real A100 load-transition blackout replay study (30s & 120s blackouts × 5 runs).
  - Coupled `vLLM` + `lm_eval` phase-attribution & overhead-amortization study (~1m, 5m, 20m × 8 randomized runs).
  - Export **all campaign jobs in a single `jobs export --ro-crate --tarball` call** for consistent cross-job pseudonyms, then verify offline with `jobs export --verify`.
- [ ] **6.3 Build self-contained artifact package (`hpc-compose-icpe27-artifact/`):** Assemble `ARTIFACT_README.md`, `./check.sh` (~30 min, labeling `"known answer, simulated GPU"` vs. `"replay, real A100"`), sealed zero-CDN `report.html` 1-minute reviewer entry point, multi-arch container tarballs, and Zenodo archive draft.
- [ ] **6.4 External clean-machine validation:** Run `./check.sh all` and the 10-minute Repurpose Exercise with an external non-author replicator on a fresh machine; record actual measured timings in `ARTIFACT_README.md` and paper.
- [ ] **6.5 Write 4-page ACM `sigconf` Tool Artifact paper & <=5:00 demo video:** Draft Sections 1–7 within the 4.00-page (+ <=1.00 pp refs) budget using single-code-path Rust SVG figures; record <=5:00 demo video using strictly shipped binaries; verify via camera-ready checks and submit.

---

## Standard Verification Gates

Run the relevant subset before finishing each stage:

```bash
just check                  # Workflow lint, rustfmt, clippy, Rust test suite
just docs-check             # mdBook, links, a11y, typos, markdownlint-cli2, agent assets
just examples-check         # Shipped examples + shellcheck on rendered scripts & 15 repo scripts
just release-check          # Release metadata, dependency policy, coverage thresholds
just test-linux             # Linux-only Rust tests inside dev-cluster toolchain image
just dev-cluster-e2e        # Live 3-node Slurm dev-cluster end-to-end suite
just dev-cluster-otp-e2e    # 1-OTP remote workflow + 0-packet auth guard suite
```

---

## Session Handoff Log

- **2026-12-09 (Planning Complete):** Completed 9-subagent multi-model audit (`R1`–`R8` + completeness & WCAG verification). Created synced blueprints (`icpe2027-consolidated-assessment.md`, `ui-architecture-and-design-spec.md`, `icpe2027-ideas-and-improvements.md`, `icpe2027-artifact-plan.md`) and this progress tracker. Zero Rust source files modified yet. Ready to start **Stage 0** and **Stage 1A** in the next session.
- **2026-12-10 (Stage 0 local probes & Stage 1A complete):**
  - **Stage 0:** Added opt-in 2-node `simgpu` topology (`DEVCLUSTER_SIMGPU_NODES=all`, `scripts/devcluster.sh simgpu {all|default}`) preserving default CPU-only `node1` policy checks; verified `2/2` non-degraded GPU/CPU coverage and PATH-shadowed hanging `nvidia-smi` `sampler_timeout` degradation without teardown hang (`0.1`). Confirmed Slurm 25.11.2 enforces `MaxStepCount` cumulatively per job (`MaxStepCount=10` capped `sacct` at 10 steps while user job `COMPLETED` and CPU fan-out degraded cleanly to `batch_node`), and added static lint rule `HPC015` in `src/lint/mod.rs` + `docs/src/lint-rules.md` + `docs/src/ci-integration.md` + `tests/cli_spec.rs` (`0.2`). Added optional `nvmlDeviceGetTotalEnergyConsumption` (`total_energy_consumption_mj`) to `src/job/metrics_probe.rs` + `schema/outputs/metrics-probe.schema.json` and `HPC_SLURM_EXCLUSIVE` / energy probe to `scripts/remote_gpu_e2e.sh` (`0.3`, awaiting user 1-OTP HAICORE session). Replaced compute-node `curl` webhook snippet in `docs/src/spec-reference.md` with shared-FS alert append (`0.4`). Saved verified BibTeX entries in `docs/plans/verified-references.bib` (`0.6`).
  - **Stage 1A:** Implemented leaf-service readiness execution + fast-exit log probe + clean exit-0 leaf handling + post-restart readiness re-check (`1A.1`), preserved `PsServiceRow.healthy` after exit & in `--archive-root` (`1A.2`), reconciled stale Slurm PIDs on `scheduler.terminal` + downgraded abrupt-kill `verify` drift to warning (`1A.3`), made `cleanup()` monotonic with lifecycle stages + `.tmp.${BASHPID:-$$}` + cross-platform atomic `replace_with_symlink` + stale `stop.request` clear + shared `resolve_watchdog_started_at` (`1A.4`), and centralized `ServiceRuntimeStateFile` + tolerant formal enums (`ServiceStatus`, `LifecycleStage`, `StopReason`, `FailurePolicyMode`, `AssertionStatus`) + neutral `"exited"` color in `src/term.rs` (`1A.5`).
  - **Verification:** `just check`, `just examples-check`, all installed `docs-check` steps (`generate_site_guides`, `generate_agent_assets`, `package_skill`, Python unittests, `mdbook`, `cargo doc -D warnings`, `gen-manpages`, `typos`, `markdownlint-cli2`, `lychee` 3,938 links; `pa11y-ci` not installed locally), `just release-check` (`cargo deny` + `92/91/88%` core & `90.1/87.7/88.1%` whole-crate coverage), `just test-linux`, and `just dev-cluster-e2e` all passed. Ready for **Stage 1B**.
- **2026-12-10 (Stage 1B complete):**
  - **Stage 1B (`watch` TUI Redesign, Remote PTY & Offline Replay):** Added dedicated never-truncated `header_attention_row` + `fit_segments` + factual service counts + `<9`-row title alert chip (`1B.1`); `InputMode::Confirm` (`y`-only confirm for `r` restart and `c` graceful stop via shared `runtime_control::graceful_cleanup_already_finished`) + `--readonly` (`1B.2`); shared `HintContext` in `src/output/mod.rs` preserving `-f` overlays, `--profile`, `--remote`, and `--archive-root` across `watch_ui.rs` and `remote_followup_hints`, plus honest `"sent to clipboard (OSC 52)"` notices and exit fallback hints (`1B.3`); `STOP`/`RESTRT` labels, fleet GPU watts, expected-node coverage cleanup, and one-shot `WatchTerminalSummary` hold frame (`1B.4`); interactive SSH PTY `watch --remote --watch-mode tui` gated on TTY and `RemoteBinary.version >= 0.4.0` forwarding `--hint-*`, `--glyphs`, and `--color never` (`1B.5`); `v` evidence drawer, `x`/`X` hints, `1`–`9` service jump, `p` pause, `P` band toggle, canonical phase strip, dual scheduler/metrics freshness, `>=160x40` wide telemetry band with `▁..█`/ASCII ramp and `╱` gap hatch (`1B.6`); and offline `watch --archive-root` replay exempt from `--offline` rejection (`1B.7`). Also fixed `dev-cluster/pty-run.py` to reap child exit status on PTY EOF and updated `resolve_binary()` in `scripts/devcluster_remote_e2e.sh` / `scripts/devcluster_otp_e2e.sh` to prefer the newer of `target/debug` vs `target/release`.
  - **Verification:** `just check` (1,938 tests + doctest), `just examples-check`, all installed `docs-check` steps (`mdbook`, `cargo doc -D warnings`, `gen-manpages --check`, `typos`, `markdownlint-cli2` 0 issues, `lychee` 3,938 links 0 errors, agent assets, Python unittests), `just release-check` (`cargo deny` + `92/91/88%` core & `90.0/87.6/87.8%` whole-crate coverage), `just test-linux`, `just dev-cluster-e2e`, and `just dev-cluster-remote-e2e` (including live SSH PTY `watch --remote --watch-mode tui`) all passed. Proceeding to **Stage 1C**.
- **2026-12-10 (Stage 1C complete):**
  - **Stage 1C (Diff, Telemetry Disclosures & Evaluation Harness):** Added `host` (`HostFacts`) and `evidence` (collector scope/nodes/degraded/degraded_ticks/supports_allocation_conclusions + coverage ratio/attempt scope/unobserved tail/skipped JSONL rows) sections + hardware confounder & unequal/incomplete coverage notes to `JobMatrixReport` and additive `host_changes` to pairwise `JobDiffReport` in `src/job/diff.rs` + conditional text rendering in `src/output/mod.rs` (`1C.1`). Added `load_coverage_events_with_skips_bounded` (`src/job/telemetry.rs`), `parsed_jsonl_lines`/`skipped_jsonl_lines`/`unobserved_tail_seconds`/`summarized_attempt`/`total_attempts`/`attempt_scope` (`"attempt k of n only"`) on `RunTelemetrySummary` (`src/job/telemetry_summary.rs`), notes in `src/job/stats.rs`, summary lines in `src/output/mod.rs`, and re-blessed output schemas (`1C.2`). Extended `dev-cluster/simgpu/nvidia-smi` with `timestamp` + `-l`/`--loop`, added `metrics` + `watchdog` to `examples/eval-harness.yaml` (catching and fixing an SC2337 pipefail race in `src/render/metrics.rs:907`), built reusable `scripts/eval_baselines.py` (analytic truth, textbook naive & gap-aware baselines, 1 Hz NVML ctypes + `--simgpu-claims-dir` reference logger, `compare` CLI) with unit tests in `scripts/tests/test_eval_baselines.py`, and built live `just dev-cluster-case eval-drills` (`scripts/devcluster_eval_drills.sh`) (`1C.3`).
  - **Verification:** `just check`, `just examples-check`, all installed `docs-check` steps (including 8/8 Python unittests in `scripts/tests/`), `just release-check` (`cargo deny` + `92/91/88%` core & `90.05/87.66/87.96%` whole-crate coverage), `just test-linux`, `just dev-cluster-e2e`, and `just dev-cluster-case eval-drills` (all 4 live drills: `load-blackout`, `multinode-watchdog`, `walltime-kill`, `lifecycle-recovery`) all passed. Ready for **Stage 2**.
- **2026-12-10 (Stage 2 complete):**
  - **Stage 2 (`events.jsonl`, `AttentionSummary`, 2FA Guard & Fleet Polling):** Added single-writer append-only `events.jsonl` (`src/tracked_paths.rs`, `src/render/{runtime_env.rs,supervisor.rs}`) emitting monotonic `seq`, `ts_unix`, `attempt`, `kind`, and POSIX `wc -c` `log_offset` byte cursors, Rust reader `src/job/events.rs`, bundle export/node pseudonymization/`events_sha256` verification + `annotations.jsonl` omission (`src/job/bundle.rs`), and CLI `hpc-compose events [--since <seq>] [--archive-root <dir>] [--remote] [--format json]` (`2.1`). Added layer-0 `src/job/attention.rs` (`AttentionSummary`, `FreshnessSummary`, `EventCursor`, enforcing orthogonality and terminal non-stale invariants) wired additively onto `StatusSnapshot` and `JobInventoryEntry` (`2.2`). Added fail-closed 0-packet `ssh -O check` + `ProxyCommand=false` mux-only polling (`--mux-only` / `HPC_COMPOSE_REMOTE_MUX_ONLY=1`), `reason_kind: "auth_required"` on `RemoteProfileJobsEntry`, `hpc-compose remote login|status|logout`, `/usr/sbin/sshd -E /var/log/sshd.log` + `otp-sim sshd-log-lines` in `dev-cluster/otp-sim.sh`, and zero-packet `sshd` auth-log proof in `scripts/devcluster_otp_e2e.sh` (`2.3`). Added live Unix-socket-keyed TTL caching for `probe_remote_binary`, batched `jobs list --with-status [--all-profiles] [--mux-only]` via `probe_scheduler_status_many`, `debug --archive-root` + `ps_snapshot_from_status` RPC deduplication, `--timeout` on `cancel`/`down --graceful`, and `diff --jobs --remote` integration tests (`2.4`). Regenerated agent policy assets, manpages, and 49 output schemas.
  - **Verification:** `just check` (1,953 tests + doctest), `just examples-check`, all installed `docs-check` steps (`generate_agent_assets --check`, 8/8 Python tests, `mdbook`, `cargo doc -D warnings`, `gen-manpages --check`, `typos`, `markdownlint-cli2` 0 issues across 64 files, `lychee` 3,942 links 0 errors), `just release-check` (`cargo deny` + `92/91/88%` core & `89.61/87.18/87.51%` whole-crate coverage), `just test-linux`, `just dev-cluster-e2e`, `just dev-cluster-remote-e2e`, and `just dev-cluster-otp-e2e` (proving 0 new `/var/log/sshd.log` lines on no-socket polls and 1 OTP across 9+ remote commands) all passed. Ready for **Stage 3**.
- **2026-12-10 (Stage 3 complete):**
  - **Stage 3 (Declarative Semantic Phases `x-slurm.phases` & `--by-phase`):** Added declarative `x-slurm.phases` (`service`, `$HPC_COMPOSE_PHASE_FILE` JSONL `marker`, and portable linear-time POSIX ERE ∩ Rust `regex` `log` triggers; concurrent `track:` overlays; `expect_idle`; `min_seconds`/`expect_seconds`/`warn_after_seconds`; `repeat`/`expect_count`; per-phase `watchdog` overrides) in `src/spec/{observability.rs,validation.rs,slurm.rs,compose.rs,effective.rs}`, JSON Schema definitions (`schema/hpc-compose.schema.json`), static stdout-buffering lint `HPC016` (`src/lint/mod.rs`), and local pre-submission dry-run `hpc-compose doctor phases --log-file <PATH>` (`src/commands/doctor.rs`, `src/output/doctor.rs`, `schema/outputs/doctor-phases.schema.json`). Implemented the pure-Bash supervisor phase engine (`src/render/phases.rs`, `src/render/supervisor.rs`) with incremental byte-offset log scanning (`\r` → `\n`, early disarm, `[hpc-compose]` banner skip), timestamp-clamped marker ingestion, one-shot `phase.overrun` / `phase.too_short` events in `events.jsonl` (zero raw log text persisted), and `phases/` omission in `jobs export` (`src/job/bundle.rs`). Implemented exact boundary-clipped trapezoidal GPU-Wh + left-sample-hold `declared_idle` vs. `undeclared_idle` conservation + sub-interval energy withholding + canonical fallback phases (`queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail`) + `proptest` conservation proofs in `src/job/phases.rs`, wired into `stats --by-phase`, `diff --jobs --by-phase`, clipped `watchdog.rs` windows, `attention.rs`, `watch_ui.rs` phase strip, `examples/eval-harness.yaml`, and docs (`spec-reference.md`, `runtime-observability.md`, `cli-reference.md`).
  - **Verification:** `just check`, `just examples-check` (including ShellCheck on `eval-harness.sbatch` and all 15 repo scripts), all installed `docs-check` steps (`generate_site_guides --check`, `generate_agent_assets --check`, `package_skill --check`, 8/8 `scripts/tests`, 9/9 `skills/hpc-compose/tests`, `mdbook`, `cargo doc -D warnings`, `gen-manpages --check`, `typos`, `markdownlint-cli2` 0 issues across 64 files, `lychee` 3,946 links 0 errors), `just release-check` (`cargo deny` + `>= 92/91/88%` core & `89.61/87.21/87.49%` whole-crate coverage), `just test-linux` (1,469 Linux unit tests + all integration/doc tests), `just dev-cluster-e2e`, and `just dev-cluster-case eval-drills` (all 5 live Slurm drills including `semantic-phases`) all passed. Ready for **Stage 4**.
- **2026-12-10 (Stage 4 complete — PAUSED AT STAGE 5 DECISION GATE):**
  - **Stage 4 (Zero-CDN Offline Interactive HTML Report & Shared Rust SVG Writer):** Committed single WCAG 2.1 AA / CIELAB / Machado-2009 CVD-verified visual design token JSON (`schema/design-tokens.json`) with zero-dep Rust loader & mathematical contrast/CVD verifier (`src/design_tokens.rs`) (`4.1`). Implemented deterministic archive-root series loader (`src/report/series.rs`, MIG dedup, >50k-tick pre-bucketing, zero wall-clock `dataset_sha256`), multi-run Factor-Isolation Matrix & statistical guardrail engine (`src/report/comparison.rs`, `HostFacts` amber confounders, default inclusion `>= 95%` coverage / `allocation` scope / non-failed terminal state, exact Student's-`t` 95% CIs for `n >= 3`, range-only for `n = 2`, unequal-coverage `"not comparable"`, phase-aligned `t = 0` coarsest-interval resampling), and shared deterministic Rust SVG writer (`src/report/svg.rs`, 45-degree `<pattern id="hpc-hatch-unobserved">`, broken `<path>` across gaps, separate Power W panel, `<metadata>` provenance) (`4.2`). Vendored MIT-licensed `uPlot` v1.6.32 (`src/report/vendor/uplot/`, SHA-256 verified, MIT notice preserved) and built zero-CDN offline HTML reports (`src/report/html.rs`, `src/report/mod.rs`) with SHA-256-pinned `Content-Security-Policy: default-src 'none'`, `spanGaps: false` hatched blackout timelines, Perfetto-style brush selection + `[Copy CLI for this window]`, self-verifying JS-vs-Rust integrator trust strip, accessible `[Table View]`, `@media print` & `[Export Paper Figure (SVG)]`, and exploratory `[include]` toggle (`4.3`–`4.4`). Wired CLI `--html` / `--svg` / `--window` on `stats`, `--html` / `--svg` / `--factor` on `diff`, and `--report` on `jobs export` via zero-cycle `BundleReportGenerator` callback in `src/job/bundle.rs` (sealing `report.html` into `SHA256SUMS` and `ro-crate-metadata.json`), updated `agent-command-policy.toml`, `schema/outputs/jobs-export.schema.json`, manpages, and docs.
  - **Verification:** `just check`, `just examples-check`, all installed `docs-check` steps (`generate_site_guides --check`, `generate_agent_assets --check`, `package_skill --check`, 8/8 `scripts/tests`, 9/9 `skills/hpc-compose/tests`, `mdbook`, `cargo doc -D warnings`, `gen-manpages --check`, `typos`, `markdownlint-cli2` 0 issues across 64 files, `lychee` 3,946 links 0 errors), `just release-check` (`cargo deny` + `>= 92/91/88%` core & `89.63/87.30/87.44%` whole-crate coverage), and `just test-linux` (1,476 Linux unit tests + all integration/doc tests, including CSP SHA-256 verification, zero-CDN check, XSS escaping, verbatim CLI JSON equality, Node.js JS-vs-Rust pass & tamper-fail, live redaction, confounder + CI/range checks, and `jobs export --report --ro-crate --verify` + tamper rejection) all passed. **STOPPED before Stage 5 to grill the user on `Q1`–`Q5`.**
- **2026-12-10 (Stage 5 & Modern Visual Redesign complete):**
  - **Stage 5A (`companions/hpc-compose-bar`):** Built isolated Cargo workspace consuming `hpc-compose` strictly via CLI `--format json` + JSON schemas: fail-closed `ssh -O check` + `ProxyCommand=/usr/bin/false` poller, `AttentionSummary × Freshness` reducer, atomic `snapshot.json`, `tmux` / SwiftBar / Waybar renderers, native macOS Swift 6.4 SwiftUI `MenuBarExtra(.window)` app (`companions/hpc-compose-bar/macos`) with `HpcComposeBarSelfTest` (48 template icons + pixel-alpha check), Linux `ksni` D-Bus StatusNotifierItem tray (`tray_linux.rs` with `async-io` + `blocking` + live `handle.update` watcher), argv-only safe terminal hand-off (zero `--yes`), ledger-first deduplicated notifications across all 5 sinks (macOS, `OSC-9`/`OSC-777`+`tmux`, Linux `notify-send`, laptop-outbound `ntfy` via `/usr/bin/curl`, custom shell hook), and opt-in monochrome ear-tufted creature status pet (`pet_enabled = false` default, static at rest, 0 timers, `3×30ms` one-shot blink).
  - **Stage 5B (`companions/hpc-compose-mcp` & Tier 3 HTML Wall):** Added core non-authoritative `<job_root>/annotations.jsonl` schema & deterministic Numbers-by-Reference verifier (`src/job/annotations.rs`, `schema/annotations.schema.json`), default exclusion from `jobs export` with `--include-annotations` opt-in, isolated `companions/hpc-compose-mcp` workspace mechanically compiling its 8 read-only tools from `automatic-read-only` entries in `docs/src/agent-command-policy.json` (zero actuator surface, `--show-values`/`--show-script` compiled out), anomaly-triggered O(1)-token wakeups, locally self-verified `x-slurm.phases` / `extract:` draft caching, offline benchmark harness (`all_passed=true`, `forged_passthrough=0.0%`, `actuators=0`), and opt-in Tier 3 Adaptive panel in `src/report/html.rs` strictly below `FACTS · deterministic · locked` vs `ADAPTIVE · generated · not verified`.
  - **Modern Visual Redesign & Visual Audits:** Investigated MIT-licensed `SlurmHUD`, `SlurmBar`, and `CodexBar` prior art, ran external design audit passes (critiqued and filtered against locked WCAG 2.1 AA Okabe-Ito tokens, trapezoidal energy integration, and `.macOS(.v14)` compatibility), and redesigned all visual surfaces: publication SVGs (`src/report/svg.rs`: `nice_ticks`, open hairline grids, neutral phase zebra bands, gapped vertical gradient fills, merged non-truncating outage callout pills, segment-cap gap dots, Cleveland horizontal Dot-&-CI energy comparison plot), offline HTML reports (`src/report/html.rs`: unified 5-column divided KPI strip, `GiB` VRAM scaling, `Print Preview` paper-mat toggle, synchronized multi-lane `uPlot` stack with inline live cursor readouts + shared tooltip + `.card` inner-width sizing + preserved CPU continuity across GPU-only outages in `src/report/series.rs`, `clean_zero` in `src/job/diff.rs`), borderless macOS SwiftUI popover (`HpcComposeBarApp.swift`), and `watch` TUI historical telemetry seeding (`src/watch_ui.rs`). Pixel-verified all rendered PNG screenshots directly via `read_file`.
  - **Verification:** `just check`, `just companions-check` (`hpc-compose-bar` 12/12, `hpc-compose-mcp` 6/6 + offline benchmark, Swift 6.4 build + `HpcComposeBarSelfTest`), `just examples-check`, all installed `docs-check` steps (`generate_site_guides --check`, `generate_agent_assets --check`, `package_skill --check`, 8/8 `scripts/tests`, 9/9 `skills/hpc-compose/tests`, `mdbook`, `cargo doc -D warnings`, `gen-manpages --check`, `typos`, `markdownlint-cli2` 0 issues across 64 files, `lychee` 3,946 links 0 errors), `just release-check` (`cargo deny` + `>= 92/91/88%` core & `89.59/87.28/87.25%` whole-crate coverage), `just test-linux` (1,482 Linux core unit tests + integration/doc tests), Linux container tests for BOTH companions (`hpc-compose-bar` 13/13 including `tray_linux::tests::linux_tray_builds_24x24_and_48x48_pixmaps_and_menu_items` + `hpc-compose-mcp` 6/6), `just dev-cluster-e2e`, and `just dev-cluster-otp-e2e` (live 0-packet `/var/log/sshd.log` proof for both `hpc-compose` and `hpc-compose-bar poll` + 1-OTP-per-session across 9+ commands) all passed. Ready for **Stage 6**.
