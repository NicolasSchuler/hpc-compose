# Changelog

All notable changes to `hpc-compose` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.3] - 2026-12-19

### Added

- **CI workflow security scanning and secret detection:** Added `zizmor` auditing and SHA-256-verified `betterleaks` commit-range secret scanning (with unreachable-SHA fallback) to the `workflow-lint` CI job.
- **Dependabot cooldowns and update grouping:** Added 7-day cooldowns and grouped minor/patch updates across GitHub Actions, core and companion Cargo manifests, and the `dev-cluster` Docker base images.
- **Homebrew `livecheck` block:** Added a `:github_latest` `livecheck` stanza to `Formula/hpc-compose.rb` and `scripts/update_homebrew_formula.py`, and refreshed the tracked formula and published-release marker to `v0.5.2`.

### Changed

- **GitHub Actions hardening and release automation:** Pinned all workflow actions with version tags, enforced `persist-credentials: false`, explicit `timeout-minutes`, and `env`-scoped script inputs across CI/release/reusable workflows, removed build caches from release jobs so attested artifacts build cleanly, switched Homebrew tap updates to pull requests with `--force-with-lease` and `GIT_CONFIG_*` credentials, upgraded Node.js to 24 and `mdbook` to `0.5.4` across CI and `justfile`, and switched Linux release packaging tool installs to `taiki-e/install-action` (`cargo-deb` `3.8.0`, `cargo-generate-rpm` `0.21.1`).
- **Benchmark harness and HTML report parser alignment (`scripts/benchmark/`, `scripts/eval_baselines.py`):** Aligned live RTX 4090 `gsm8k` evaluation specs (`vllm serve`, pinned container digests, `lm-eval` metric selection), checked `scontrol show config` for `AcctGatherEnergyType` in `pilot_preflight.sh`, refined phase-breakdown SVG axis/CI rendering, and updated `extract_report_inclusions` to support wrapped comparison-mode HTML report payloads.

## [0.5.2] - 2026-12-17

### Added

- **New manual chapters for interactive allocations, spec grammar, and telemetry methodology:** Added `docs/src/interactive.md`, `docs/src/spec-grammar.md`, and `docs/src/telemetry-methodology.md`, indexed in `SUMMARY.md` and `llms.txt`.
- **Benchmark campaign harness and pilot preflight (`scripts/benchmark/`):** Added the five-point pilot pre-check (`pilot_preflight.sh`), seeded randomized-block campaign runner (`run_campaign.py`), open-loop/GPU/RAPL load generators (`load_generators.py`), RO-Crate 0.5 + redaction canary/tamper auditor (`verify_integrity.py`), statistical analyzer and SVG phase chart generator (`analyze_campaign.py`, `plot_phase_breakdown.py`), and extended NVML/blackout scoring in `scripts/eval_baselines.py`.

### Changed

- **Spec v2 terminology alignment across CLI help, schemas, manpages, docs, and examples:** Replaced remaining legacy `x-slurm` / `x-runtime` / `healthcheck` / `interval_seconds` references in CLI help, rustdoc, output/settings schemas, manpages, examples, and the user manual, and added `lint --migrate` (and `--dry-run` with `--migrate`) to the agent command policy.
- **CI and dev-cluster build optimizations:** Switched CI and release workflows to `dtolnay/rust-toolchain` + `Swatinem/rust-cache` with explicit job-scoped keys, added `dorny/paths-filter` (`some-with-excludes`) path gating, and removed unused docs/examples layers from `dev-cluster/Dockerfile`.

## [0.5.1] - 2026-12-17

### Added

- **Dedicated Homebrew tap (`NicolasSchuler/homebrew-tap`) with macOS and Linux support:** Published a standard Homebrew tap enabling one-command installation (`brew install NicolasSchuler/tap/hpc-compose`) on macOS (`arm64`, `x86_64`) and Linux (`arm64`, `x86_64` musl), and extended the release workflow and `scripts/update_homebrew_formula.py` to publish formula updates directly to `NicolasSchuler/homebrew-tap`.

### Changed

- Updated installation documentation, `README.md`, `CONTRIBUTING.md`, and `.github/RELEASE_TEMPLATE.md` to use `brew install NicolasSchuler/tap/hpc-compose`.

## [0.5.0] - 2026-12-16

### Added

- **Simplified `version: "2"` YAML spec grammar, formal EBNF specification & `lint --migrate` (`DX-11`, `DX-08`):** Introduced clean top-level and service keys (`slurm`, `runtime`, `env`, `telemetry`, `artifacts`, `phases`, `extract`, `complete_on`, `ready`, `hooks`, `mpi`, `storage`, `mount`, `prepare`) with concise string/mapping shorthands, Draft-07 JSON Schema parity (`schema/hpc-compose.schema.json`), a formal EBNF + 8-stage evaluation semantics reference in `docs/src/spec-reference.md`, `HPC018` legacy-syntax detection, and diff-previewing `hpc-compose lint --migrate [--dry-run]` to upgrade `v0.4.x` (`x-*`) compose files safely.
- **Overlay-friendly generic service profiler wrapper (`services.<svc>.wrap` & `--wrap`, `RW-12`):** Allows wrapping any service command with fine-grained profilers (`nsys`, `rocprof`, `LIKWID`, `perf`, `Kieker`, etc.) via a single-line string/argv shorthand in an overlay or repeatable `--wrap <[SERVICE=]ARGV>` CLI flag without duplicating base `command:`, preserving shell quoting, `working_dir`, `exec`/signal forwarding, and `complete_on`. Records redaction-safe `ServiceWrapProvenance { label, argv_sha256 }` (basename-only label + SHA-256 of wrapper argv) so `diff`, `diff --jobs`, and `diff --jobs --html` automatically flag profiled vs. unprofiled runs as a confounder without leaking host paths or secrets. Includes `examples/profiler-overlay.yaml`.
- **1-key cryptographic `SSHSIG` bundle/artifact/image signing (`Provenance Option 2`):** Added pure-Rust `SSHSIG` verification and `allowed_signers` parsing (`src/trust.rs` using `ssh-key`, zero HTTP/async deps, RHEL 8 compatible) plus Layer 2 `src/signing/` with smart SSH key auto-discovery and `ssh-keygen -Y sign` agent/FIDO2 fallback:
  - `jobs export --sign` / `--verify <DIR_OR_TARBALL> --verify-key <PUB> | --allowed-signers <FILE>` and `artifacts --sign` / `--verify` (fail-closed when a key or policy is supplied, zero nagging on unsigned bundles without a policy, symlink/size/count DoS guards).
  - `hpc-compose cache sign <IMAGE_PATH>` for detached `.sqsh.sshsig` image signing, with additive `cache-sign.schema.json` output schema (`OUTPUT_SCHEMA_VERSION = 1`).
  - Opt-in `runtime.verify` (1-line `verify: blessed_base` shorthand or expanded mapping) supporting `@sha256:` pinning (including Enroot `#` URIs), air-gapped `cosign verify` / `apptainer verify --local/--key`, detached `.sqsh.sshsig`, cache-hit SHA-256 re-check under lock, `blessed_only` enforcement, `at_launch` `sha256sum -c` guard, and `HPC019` lint.
  - Opt-in portable container hardening via `runtime.isolation` (`mount_home: false`, `remap_root: false`) and `services.<svc>.read_only: true`, probed in `preflight` and rendered per backend.
  - Non-circular `"Provenance & Chain of Custody"` panel in `report.html` showing container verification receipts and copyable offline verification commands (`hpc-compose jobs export --verify` and `ssh-keygen -Y verify`).
- **Telemetry- & phase-reactive companion pet (`DX-12`, `companions/hpc-compose-bar`):** Added deterministic 8-state `PetState` (`sleeping`, `loading`, `working`, `sprinting`, `sweating`, `dozing`, `celebrating`, `alert`) and 13 pairwise-distinct `PetPose`s (barbell during `model_load`/startup, speed ticks under high GPU compute, brow droplet near power/VRAM/thermal limits, dozing `z` on `undeclared_idle` watchdog warnings) mirrored across Rust (`src/snapshot.rs`, `src/icons.rs`, `tray_linux.rs`, `render_text.rs`) and macOS SwiftUI (`Models.swift`, `JobPresentation.swift`, `MenuBarIcons.swift`, `PetCompanionView.swift`, `HpcComposeBarApp.swift`, `HpcComposeBarSelfTest`), keeping `pet_enabled = false` by default and 100% isolated from core `hpc-compose`.

### Changed

- **Breaking (`version: "2"` compose grammar):** Existing `v0.4.x` specs using `x-slurm` / `x-runtime` / `x-env` keys should run `hpc-compose lint --migrate` (or `lint --migrate --dry-run` to preview the unified diff) to upgrade cleanly to `version: "2"`.

## [0.4.1] - 2026-12-16

### Added

- **Archive DVR replay (`watch --archive-root <DIR> --replay`):** Play back recorded run telemetry in the terminal TUI with `Space` (play/pause), `←`/`→` or `[`/`]` (step backward/forward), and `+`/`-` (speed `1x`–`60x`), with a live header `REPLAY` / `PAUSED` progress badge and replay footer keycaps.
- **Zero-daemon SSH terminal notifications (`up --notify`, `watch --notify` / `HPC_COMPOSE_NOTIFY`):** Sanitized `OSC 777` / `OSC 9` (with `tmux` DCS passthrough) and terminal bell notifications on edge transitions (`PENDING` → `RUNNING`, all services ready, service failure / critical telemetry alert, `COMPLETED` / `FAILED`) in both TUI and line modes, with remote SSH dialect/TTY forwarding for `up --remote` and `watch --remote`.
- **One-command browser open (`stats --open`, `diff --open`):** Renders an offline zero-CDN HTML report (to `--html <FILE>` or a unique owner-only `0o700` temp directory) and launches the platform browser (`open`, `xdg-open`, `rundll32 url.dll,FileProtocolHandler`; overridable via `HPC_COMPOSE_BROWSER_BIN`).
- **Thermal-printer GPU Run Receipt (`stats --receipt`, `stats --receipt-svg <FILE>`, `--co2-g-per-kwh <G>`):** Compact terminal receipt and deterministic Swiss thermal-paper SVG card with honest `≥` lower-bound energy/idle badges, optional opt-in CO2 estimate, and dataset SHA-256 barcode.
- **Offline README & artifact SVG badges (`stats --badge <FILE>`, `jobs export --badge`):** Shields.io-style zero-CDN SVG badges using checked-in Okabe-Ito WCAG AA tokens, also sealable inside `jobs export` bundles (`badge.svg` bound in `bundle-receipt.json`, `provenance-statement.json`, `ro-crate-metadata.json` with `image/svg+xml`, and `SHA256SUMS`, verified by `jobs export --verify`).
- **Ultra-fast local shell prompt segment (`hpc-compose prompt`):** Strictly local, zero-SSH, zero-Slurm-fork status segment for Starship, zsh, fish, and tmux (`--format text|starship|tmux|json`, `--source auto|local|bar`, `--bar-state-dir`, `--show-completed`, `--ascii`, `--max-age-seconds`), reading `.hpc-compose/` and/or `hpc-compose-bar`'s cached `snapshot.json` and remaining silent (exit 0) when idle.
- **Zero-cloud local experiment trends (`hpc-compose jobs trends`):** Chronological offline experiment ledger across recent tracked runs or `--archive-root <DIR>` with Unicode/ASCII sparklines (explicit `·`/`?` gap placeholders, never plotting missing values as zero), git commit SHAs + dirty markers, allowlisted/redacted config deltas vs. the immediately preceding run, wall time, GPU/CPU telemetry, honest `≥` lower-bound energy indicators, and `x-slurm.extract` / `$HPC_COMPOSE_APP_METRICS_FILE` application metrics (`--limit 1..=200`, `--metric`, `--all-kinds`, `--archive-root`, `--format text|json|csv`).
- **Deterministic offline asciinema v2 screencast export (`watch --archive-root <DIR> --export-cast <FILE.cast>`):** Synthesizes a byte-deterministic asciinema v2 NDJSON recording directly from an unpacked archive using the watch TUI frame renderer and timeline replay (`--cast-speed 0.05..=1000`, `--cast-cols`, `--cast-rows`), completely immune to dropped SSH connections and redacted by construction when exported from a publish-safe bundle.

### Fixed

- **Canonical `events.jsonl` event catalog & HTML classification parity:** Added `KNOWN_EVENT_KINDS` (19 canonical `job.*`, `service.*`, and `phase.*` event kinds) guarded by a render-script coverage test, emitted `service.readiness_failed` on readiness probe timeouts in the rendered supervisor, fixed `report/html.rs` and `JobEvent::is_failure` event classification for nonzero `service.exited`, failed `job.finished`, `watchdog`, `service.backoff`, and `phase.too_short`, and updated the event catalog in `docs/src/runtime-observability.md`.
- **Offline stats artifacts, signed-zero normalization & prompt telemetry parsing:** Allowed `--offline stats` with local artifact flags (`--receipt`, `--receipt-svg`, `--badge`, `--html`, `--svg`, `--open`), normalized IEEE-754 `-0.0` durations/deltas across phase rollups and trend sparklines, exposed `x-slurm.job_name` in public config diffs, and parsed production RFC 3339 `sampled_at` / string-encoded `utilization_gpu` rows in `hpc-compose prompt`.

## [0.4.0] - 2026-12-15

### Added

- **Publish-safe run-bundle export, SLSA v1 provenance & allowlisted redaction (`jobs export`):** Added `hpc-compose jobs export` (`--job-id`, `--jobs`, `--out`, `--tarball`, `--include-logs`, `--include-artifacts`, `--include-annotations`, `--ro-crate`, `--report`, `--verify`, `--archive-root`, `--remote`) exporting an `--archive-root`-replayable directory with deterministic pseudonymization (`node-01`, `gpu-01`/`mig-01`, `user-01`, `account-01`), strict allowlist exclusions (never copying submitted launchers, notebook logs, `metrics/diagnostics/**`, `gpu_processes.jsonl`, `phases/`, `control/`, or `.env`), `bundle-receipt.json`, `redaction-report.json`, standard `in-toto` Statement v1 / SLSA Provenance v1 (`provenance-statement.json`), `SHA256SUMS`, Workflow Run RO-Crate 0.5 JSON-LD (`ro-crate-metadata.json`), deterministic `.tar.gz` + `.tar.gz.sha256`, and built-in/standalone replay + integrity verification (`--verify`, including `artifacts/manifest.json` `file_digests` and `provenance-statement.json` subject cross-checks).
- **Sealed submitted scripts, image-digest & `prepare` derivation chain, and job lineage:** Every submission now seals an immutable per-job `.hpc-compose/jobs/<job-id>.sbatch` alongside `script_sha256` on `SubmissionRecord`. `prepare`, cache sidecars, `JobProvenance.image_digests`, `diff`, and `bundle-receipt.json` record content-addressed `.sqsh`/`.sif` SHA-256 digests (`content_digest`, optional `registry_digest`) plus `base_artifact_sha256` and `prepare_recipe_sha256` across `x-runtime.prepare` derivations without storing plaintext commands or environment values. Added parent-child `JobLineage` (`resume`, `rerun`, `derived`) with automatic resume-chain detection, `up --parent-job` / `--relation`, and `jobs list --lineage`.
- **GPU energy integration, AMD ROCm & NVIDIA MIG telemetry parity, and bounded samplers:** `stats --summary` now reports trapezoidal time-integrated GPU energy (`gpu_energy_joules`, `gpu_energy_wh`, `gpu_power_mean_w`, `gpu_energy_basis`) with outage subtraction and NVIDIA MIG physical-board deduplication, and `diff --jobs --format csv` exposes `gpu_energy_j` and `gpu_energy_wh`. Added NVIDIA MIG enumeration and `[N/A]` memory tolerance, AMD ROCm (`amd-smi` / `rocm-smi`) sampling & `host.json` / `doctor` / `preflight` parity, and per-tick `timeout` guards logging `"sampler_timeout"` in `coverage.jsonl`.
- **Offline HTML reports and SVG figures:** `stats --html <FILE>` and `--svg <FILE>` render one run, `diff --jobs a,b,c --html/--svg` (with `--factor <PATH>` and `--by-phase`) compares several, and `jobs export --report` adds `report.html` to a bundle. The pages load nothing from the network (`CSP: default-src 'none'`), render byte-identically from the same data, and check their own recomputation of GPU energy, idle GPU time, GPU utilization, and telemetry uptime against the `stats` run summary (`✓ Cross-checked`). The comparison report counts a run only when its telemetry uptime is at least 95 %, every node was observed, and the job completed, says why it left out any other run, and states a one-sentence verdict with a 95 % confidence interval (3 or more runs per level) or the observed range (2 runs), naming an uncontrolled difference such as a different GPU driver. `stats --window <start_unix>..<end_unix>` clips the summary to a time window.
- **Declarative application-metric extraction (`x-slurm.extract` & `$HPC_COMPOSE_APP_METRICS_FILE`):** services can emit numeric JSONL rows to `$HPC_COMPOSE_APP_METRICS_FILE` or declare `x-slurm.extract` regex rules (`name`, `service`, `pattern`, `unit`, `direction`). Single-run HTML reports plot synchronized `uPlot` lanes aligned with GPU/CPU telemetry (or step-indexed curves when logs lack timestamps, and compact readout tiles for single-sample metrics), comparison reports show final values per run in the Runs table, and `jobs export` materializes purely numeric `app_metrics.jsonl` pinned by `app_metrics_sha256` while redacting raw patterns in config snapshots.
- **Declared phases & lifecycle events:** `x-slurm.phases` declares phases that services mark through `HPC_COMPOSE_PHASE_FILE` or that log patterns trigger, recorded into append-only `events.jsonl` (read with `hpc-compose events [--since <SEQ>]`). `stats --by-phase` and `diff --jobs --by-phase` report per-phase duration, telemetry uptime, GPU use, declared and undeclared idle GPU time, and energy with a conservation check; `doctor phases --log-file <PATH>` dry-runs log triggers; `watch` shows phases in its phase strip. `status --format json` and `jobs list --with-status` report separate `attention` and `freshness` summaries, `job_started_at_unix`, and compact telemetry and per-service briefs.
- **`watch` shows the run's telemetry:** a framed telemetry panel from 100×30 terminals, a badge for how current the data is (`● LIVE`, `○ DELAYED`, `■ FINAL`, `▶ ARCHIVE`), live values at the sampler interval, a chart window key `t` (whole run, last 15 min, last 5 min), a telemetry quality overlay `v`, hatched stretches without samples, a summary of finished and archived runs with the same numbers as the HTML report, a jobs strip and picker (`<`, `>`, `J`), dependency and file drawers (`D`, `F`), and a copy menu on `y`.
- **Interactive remote sibling shell, non-TUI `restart`, and SSH session commands:** Added `shell --service --remote` (allocating `ssh -t` with `RemoteCommand=none` over the active ControlMaster socket so `srun --pty` works with zero second OTP), top-level `hpc-compose restart <service>... | --all [--wait] [--timeout] [--remote]`, and `remote status` / `remote login` / `remote logout`. `jobs list --all-profiles --with-status --mux-only` fails closed with `reason_kind: "auth_required"` instead of prompting when no session is open.
- **Multi-cluster profiles & cluster profile drift checks:** Added additive `remote_dir`, `ssh_opts`, and `cluster_profile` fields to `.hpc-compose/settings.toml` defaults/profiles, `jobs list --remote` and `jobs list --all-profiles` with explicit per-profile `ok`/`unreachable`/`version_skew` degradation, and `doctor cluster-report --diff` / `--check` / `--against` / `--include-volatile` / `--replace-policy` / `--remote` preserving human-maintained site policy sections by default.
- **Multi-file Compose overlays (`-f base.yaml -f site.yaml`):** Added repeatable `-f`/`--file` (and platform-delimited `HPC_COMPOSE_FILE` / `settings.toml` `compose_files`) with Docker Compose-aligned field-aware left-to-right merge (`environment` & `depends_on` list+map normalization, `volumes` target-path dedup, replace-semantics `command`/`entrypoint`/`complete_on`/`collectors`, append-semantics `submit_args`/`extra_srun_args`/`prepare.commands`/`modules`/`env_file`/`artifacts.paths`, `!reset` & `!override` YAML tags, explicit unknown-tag rejection), first-file anchoring, field-level `source_file` provenance in `explain`, persisted `overlay_files` on `SubmissionRecord`, and in-repo `--remote` overlay forwarding.
- **Static plaintext-secret lint (`HPC017`):** `hpc-compose lint` warns when hardcoded values under sensitive environment keys, high-confidence API/cloud token prefixes (`hf_`, `gh*`, `sk-`, `AKIA`), PEM private keys, or inline URL passwords appear literally in the pre-interpolation compose file (`environment`, `x-env.env`, `prepare`, `script`, `command`, `entrypoint`, `readiness.url`, `healthcheck.test`, and service hooks), without ever echoing the matched value.
- **Menu bar companion (`companions/hpc-compose-bar`):** a separate program that polls tracked jobs through the public `--format json` output without triggering 2FA prompts, writes `snapshot.json`, sends alerts for job and cluster sign-in transitions (desktop, terminal, ntfy, and shell-hook sinks), renders status lines for tmux, SwiftBar, and Waybar, and ships a macOS menu bar app and a Linux tray adapter.
- **MCP companion (`companions/hpc-compose-mcp`):** a separate program with a read-only MCP server over stdio that is limited to the checked-in agent command policy, MCP read-only/idempotent tool annotations on all 8 tools, repeatable `-f`/`--compose-file` forwarding for `drift`, a check that quarantines any number in model-written text that is not bound to a tool result, and an offline benchmark harness.
- **Local three-node Slurm dev cluster & release gates:** Upgraded `dev-cluster/` to a login node and two compute nodes in three unprivileged containers on Ubuntu 26.04 with Slurm 25.11, site policy (`job_submit.lua`, partitions `compose`/`short`/`gpu`/`scavenger`, `debug` QOS, partition-priority preemption), simulated GPUs on `node2`, `dev-cluster/cluster-profile.toml`, `just test-linux`, standalone `docker-compose`/`podman compose` support, and release workflow gating on all three dev-cluster suites.

### Changed

- Building the CLI or either companion from source now requires Rust 1.100.1 or newer. Prebuilt binaries still run without a Rust installation.
- Added canonical `$id` URIs (`https://nicolasschuler.github.io/hpc-compose/schema/outputs/<name>.schema.json`) to all output JSON schemas (`OUTPUT_SCHEMA_VERSION = 1`, `SUBMISSION_SCHEMA_VERSION = 3` preserved additively).
- **Scheduler times in JSON are UTC:** `squeue`, `sacct`, and `sstat` now run with `TZ=UTC` and `SLURM_TIME_FORMAT=%Y-%m-%dT%H:%M:%SZ`, so scheduler time strings in `status`, `stats`, `debug`, and `jobs list` JSON end in `Z` instead of being login-node local time. Scripts that parsed the old local times need to read them as UTC.
- **Different numbers for runs in which the sampler stalled:** a reading now counts for one sampler interval; when the next reading of the same source comes more than two intervals later, only the first interval is credited and the rest counts as not observed. GPU energy and idle GPU time are no longer interpolated across such a stall, so for these runs `stats --summary`, `stats --by-phase`, and `diff --jobs` report lower energy, idle time, and telemetry uptime than before.
- **Totals state their evidence class:** `stats --summary` adds `allocation_evidence` (`complete`, `lower_bound`, `partial_node_scope`), and its text shows GPU energy and idle GPU time as `≥ … (lower bound, telemetry uptime …)` after a gap, or `not stated (allocation only partly observed; …)` when telemetry never covered the whole allocation.
- **Telemetry uptime wording:** the `stats --summary` line reads `telemetry uptime:  97.0% (53m 18s observed, 1m 53s not observed)` instead of `coverage:`, and the node count column of the collector table is `NODE COVERAGE` instead of `COVERAGE`.
- **Recovered telemetry gaps are told apart:** collector coverage in `status`, `stats`, and `debug` JSON adds `currently_degraded` (from the collector's last three ticks), and a gap the collector has recovered from reads `TELEMETRY GAPS: GPU telemetry was interrupted earlier (2/2 nodes reporting)` instead of `TELEMETRY DEGRADED`.
- **Idle watchdog window:** the idle watchdog judges telemetry only from the start of its own evaluation window, so a gap that ended before the window no longer holds back an idle warning.
- **One duration style:** CLI text, `watch`, and the HTML and SVG reports write durations as `45s`, `1m 05s`, `1h 05m`, `2d 03h`, or, with a zero minor unit dropped, `2h`, including the `status` DURATION column (`38m 09s`, it was `38m9s`) and the `queue wait`, `time to ready`, and `wall time` summary lines; GPU time reads `2.5 GPU-h` or `12 GPU-min`.
- **Offline HTML report progressive disclosure & Swiss Precision Instrument design:** single-run and comparison HTML reports lead with a Verdict + Context Strip, single-number tabular-mono KPI tiles, conditional diagnostics, hero synchronized timelines, and collapsed appendix drawers (files, logs, commands, export), using cool-slate light/dark palettes, grounded chart baselines, and `prefers-reduced-motion` support while preserving `CSP: default-src 'none'`.
- **Standalone `artifacts` provenance sealing:** `_hpc-compose/bundles/<name>.json` now includes `script_sha256`, `git`, `source_content_hash`, and `image_digests`, and is hashed directly inside `_hpc-compose/bundles/<name>.sha256`.

### Fixed

- `HPC_COMPOSE_REMOTE_SSH_OPTS` now uses POSIX shell-word splitting so quoted values with spaces (such as `-i "/path with spaces/id_ed25519"` or `-o 'ProxyCommand=...'`) work safely across SSH, `rsync -e`, and `pull --remote`.
- `shell --service` now mounts the active attempt directory for parity with running services and enforces a submitted-config structural drift guard (bypassable with `--allow-drift`).
- Dependency waits in generated batch scripts now poll `<job>/control/stop.request` and restart signals so graceful teardown and restarts are not delayed until upstream readiness times out; the Watch TUI `r` restart shortcut now targets the active control directory.
- `diff --remote --against-spec` now normalizes host-default implicit `cache_dir` paths (while still detecting real changes to explicit `x-slurm.cache_dir`).
- A job whose `x-slurm.complete_on` trigger stopped companion services ended `FAILED` on real Slurm: the generated supervisor compared the signal name inside an arithmetic expression, where bash reads `TERM` and `KILL` as variable names and aborts the teardown.
- `cancel` and `down` stop a `--local` job again (they compared the supervisor's command line with the rendered script while the supervisor runs the sealed copy), require a shell interpreter when verifying supervisor PID identity, and reap direct-child zombies cleanly before marking `CANCELLED`.
- The failed-service hint after a run, `diff`, `watch`, and HTML/SVG reports no longer name a service as failed when `hpc-compose` stopped it on purpose (a service with a `stop_reason` such as `completed_trigger`, `graceful_stop`, or `cleanup`).
- The effective-config snapshot of a spec without `x-env` loads again; `status` and `stats` printed a "snapshot unavailable" note for such runs.
- The service log of a host-backend service says "command starting via srun" instead of announcing a container.
- `doctor cluster-report` keeps all nodes, GRES, and features of a partition whose nodes differ, no longer records the heading of `srun --mpi=list` as an MPI type on Slurm 25.11+, no longer stores a CPU-only partition's `TRES` summary in `gres`, normalizes `scontrol` `TRES` GRES entries into standard GRES notation, handles heterogeneous `4+` CPU counts, and preserves socket-affinity lists like `(S:0,2)`.
- `stats` and `run_telemetry` deduplicate same-second GPU and Slurm step rows so two ticks landing in the same integer second never double-count VRAM, power, capacity, or step rows, and `stats` no longer prints `"covers only part of the allocation (2/2)"` when only the sticky degraded flag is set after full node recovery.
- `preflight --fs-probes` forwards `x-slurm.partition`, `account`, `qos`, and `reservation` to `sbatch` as distinct CLI arguments so probes work on policy-enforced clusters.
- `status --archive-root` and `ps --archive-root` retain failure diagnoses while emitting archive-safe follow-up commands instead of suggesting live `logs --follow`, `down`, or `up`.
- `debug`, `status`, and `ps` substitute the concrete job ID into `<job-id>` fix text (such as `scontrol release <job-id>`).
- Resume config-drift checks now compare against prior `Main` submissions matching the target `x-slurm.resume` directory instead of unrelated compose files sharing the same `.hpc-compose/latest.json`.
- `x-env.modules` detection and rendered `hpc_compose_module` helpers now check `$MODULESHOME/init/bash` and standard Lmod/Environment Modules init paths in addition to `/etc/profile.d/modules.sh`.
- The Windows build compiles again (`doctor` used a Unix-only writability check).
- **`watch` no longer keeps a CPU core busy after its terminal goes away:** after a dropped SSH session or a closed terminal window, `watch` now exits promptly on terminal hangup / SIGHUP (exit status 129) and SIGTERM (exit status 143).
- **`jobs export` no longer blanks ordinary values in a bundle:** values of credential-named variables from the login node's environment, settings, or profiles are now hidden by value only from 8 characters on (so `XDG_SESSION_ID=3` no longer turns every `"3"` into `<redacted>`); declared `secrets:` values are still hidden at any length, and credential-named keys are still hidden by name.
- **Workflow Run RO-Crate 0.5 conformance & artifact payload cross-check:** `ro-crate-metadata.json` includes required root `description`, RFC 3339 `datePublished`, `license`, the workflow-run `@context`, Process Run Crate `0.5` profile metadata, `ContainerImage` nodes, `#verify-bundle` `CheckAction`, full `CreateAction.result` outputs, accurate `actionStatus`/`endTime`, and `encodingFormat`; `jobs export --verify` cross-checks `artifacts/manifest.json` `file_digests` against `SHA256SUMS`.
- **Offline report fidelity, archive-replay snapshot parsing & SVG contrast:** section-level snapshot readers (`EffectiveComposeConfig::snapshot_*`) recover `x-slurm.phases` (including `expect_idle`), `nodes`, `watchdog`, `metrics.interval_seconds`, and GPU flags from publish-redacted config snapshots whose `readiness.url` or `readiness.pattern` was stripped on export; single-sample (`n = 1`) application metrics render as accessible compact readout tiles instead of empty charts; comparison reports surface all-run setting/provenance/outcome differences with plain-English provenance labels when fewer than two runs are counted and wrap long app-metric headers cleanly; and right-edge SVG labels render with contrast halos.
- **Apptainer remote URI canonicalization:** `SifBackend::import_base_image` now rewrites Enroot's `docker://registry#repo` syntax to `docker://registry/repo` before invoking `apptainer build`.
- **Baseline evaluation timezone handling:** `scripts/eval_baselines.py` now parses naive `nvidia-smi` timestamps in local timezone by default (`--naive-tz {local|utc}`).

### Security

- **Eliminated `/proc/<pid>/cmdline` secret exposure during service launch:** generated batch scripts now export `launch_env` inside the isolated launch subshell (`export -- "${launch_env[@]}"`) before `exec "${srun_cmd[@]}"` instead of passing `KEY=VALUE` pairs as argv to `exec env`.
- **Report log excerpts stay inside the bundle:** the HTML report reads log excerpts only from files inside the run's recorded log directories, so a crafted bundle cannot make it quote a file from elsewhere on the machine that renders it.
- **Short values of credential-named variables are no longer redacted by value in `jobs export`:** a value shorter than 8 characters of a variable whose name matches the credential list (for example `AUTH_MODE=basic`) can now appear in an exported bundle wherever it occurs under a non-credential key. Values declared through `secrets:` are still hidden at any length, and the value of any credential-named key is still hidden by name.

## [0.3.0] - 2026-12-07

### Added

- **Self-verifying artifact exports (schema v4):** `artifacts` now emits standard `sha256sum -c` sidecars (`_hpc-compose/bundles/<bundle>.sha256`), records `tarball_sha256` alongside `--tarball`, and supports opt-in compute-node teardown SHA-256 hashing (`x-slurm.artifacts.digests: true`, bounded by `digest_timeout_seconds`) with cross-verification on export.
- **Declarative experiment shutdown & readiness timing:** Added `x-slurm.complete_on`, `x-slurm.teardown_grace_seconds` (`1..=600`), bounded `SIGTERM -> SIGKILL` service teardown, per-service `ready_at` and `stop_reason` fields in `state.json`, and an `assert.exit_code: 0` guard when `complete_on` triggers teardown.
- **Always-on host facts & degradation-aware telemetry rollups:** Every run now captures an allowlisted, redaction-safe `<job>/host.json` snapshot. Enabled samplers emit per-interval `metrics/coverage.jsonl` with sticky `degraded` / `degraded_ticks` counters in `meta.json`. Added `stats --summary` (`RunTelemetrySummary` + `host_facts`) and measured `metrics` rows (`queue_wait_s`, `time_to_ready_s`, `wall_s`, `gpu_util_mean_pct`, `gpu_mem_peak_mib`, `idle_gpu_s`, `observed_s`, `uncovered_s`) in `diff --jobs --format csv`.
- **Read-only offline archive replay (`--archive-root`):** Added `--archive-root <DIR>` to `status`, `ps`, `stats`, `logs`, and `diff` for zero-Slurm inspection of moved archives (with relative latest-attempt symlinks, broken-symlink fallback to `attempts/<n>`, strict path-containment validation, and zero live scheduler or host-PID probing).
- **Single-OTP thin-client parity:** Added `artifacts --remote`, `diff --remote` (including read-only laptop-side `--against-spec` snapshot diffing), `pull --exported` with laptop SSH host and ControlMaster preservation under `pull --remote`, two-phase `reach --remote` (resolve remotely, tunnel locally, with loopback-listener warnings), and release-version pinning in `--remote-install`.
- **File-based live Slurm control & honest sibling shell:** Unified `<job>/control/` polling in live Slurm jobs for in-allocation service restarts (`watch` `r` key) and graceful artifact-preserving teardown (`cancel --graceful`, `down --graceful`), plus `shell --service <name>` to open an interactive `srun --jobid=<id> --overlap --pty` sibling step alongside a running service.
- **Citation & archival metadata:** Added `.zenodo.json` and `codemeta.json`, digest-pinned `dev-cluster/Dockerfile` and benchmark/artifact example images, and added `tests/archive_replay.rs`.

### Changed

- **Breaking:** Streamlined the CLI around the core single-allocation lifecycle (36 visible top-level commands):
  - Folded the top-level `tmux` dashboard command into `logs --tmux`.
  - Removed experimental, meta, and ancillary commands (`lsp`, `evolve`, `docs`, `examples`, `new`, `setup`, `feedback`, `germinate`, `score`, `inspect --rightsize`, `sweep`, `experiment`, `rendezvous`, `checkpoints`, `weather`, `when`, `replay`) as well as the temporary SLR static-analysis/scan modules (archived at git tag `archive/slr-2026`).
  - As a one-time pre-1.0 cleanup accompanying those command removals (keeping `OUTPUT_SCHEMA_VERSION = 1`), dropped the obsolete JSON fields `context.binaries.sprio`, `context.binaries.sshare`, `tags` / `note_count` (on `jobs-list` and `clean`), and `sweep` (on `spec-config` and tracked records).
- Refactored core library boundaries into a strict acyclic top-level module DAG by eliminating the `commands <-> output` cycle (moving smoke-test and cache-inspect presentation DTOs into `output::{doctor,runtime,cache}`), decomposing `planner`, `preflight`, `cluster`, and `commands/runtime` into layered acyclic submodules, and promoting `job::stats` into a top-level consumer.
- `up` warns when a configuration of four or more nodes or eight or more GPUs
  has never completed and never had a canary, and when the last run of the
  unchanged configuration failed.
- `status --array` lists the tasks that did not complete as an
  `x-slurm.array` value (`rerun_array`).
- The batch output starts with the allocation (job ID, nodes, CPUs, GPUs) and
  ends with each service's wall time and exit code.
- Generated service steps get three defaults, each overridden by a value the
  spec or the cluster profile's distributed environment sets for the same name: `OMP_NUM_THREADS` equal to the step's
  `cpus_per_task` when it is above 1 (not for torchrun, deepspeed, accelerate
  or horovodrun, which size their workers' threads), `PYTHONUNBUFFERED=1` so
  logs follow the program, and `TMPDIR` pointing at the job scratch directory
  when `x-slurm.scratch` is configured. Set the variable in `environment` to
  keep the old behaviour (for example `PYTHONUNBUFFERED: ""`).
- A raw `--export` in `submit_args` that exports less than `ALL` no longer
  reaches the generated steps: the script sets `SLURM_EXPORT_ENV=ALL` before
  launching them, so they keep the environment the script builds.
- Apptainer and Singularity image preparation keeps its layer cache under
  `x-slurm.cache_dir/apptainer-cache` and builds in the resolved temporary
  directory instead of `$HOME` and `/tmp`, unless `APPTAINER_CACHEDIR`,
  `APPTAINER_TMPDIR` or their `SINGULARITY_*` forms are already set.
- Validation now rejects inputs that Slurm would ignore or misread:
  `submit_args` entries with no option (empty or only a comment, such as a
  pasted `#SBATCH --exclusive`); abbreviated long options in `submit_args` and
  `extra_srun_args` (`--exclus`), which bypassed the planner-owned option
  checks; `--dependency`/`-d` in `extra_srun_args`, which `srun` ignores inside
  an allocation; `hint` combined with `cpu_bind` in one scope (other than
  `verbose`/`quiet`); and an exec-form command whose first argument starts with
  `-`, which `srun` parsed as its own option.
- Validation also rejects: memory sizes Slurm does not accept (`1.5G`, `4X`)
  in `mem` and `mem_per_gpu`; GPU `gres` entries with a zero or malformed
  count; `gpus_per_node` with a GPU `gres`; raw options that contradict a
  typed field of the same scope (`--mem-per-cpu` with `mem` or `mem_per_gpu`,
  `--ntasks-per-gpu` with `gpus_per_task` or `ntasks_per_node`, core and
  thread layout options with `hint`); and job-time variables such as
  `${SLURM_PROCID}` or `${CUDA_VISIBLE_DEVICES}` in `environment`, `x-env.env`
  or exec-form command items, which were interpolated on the submission host.

### Fixed

- `artifacts` no longer copies stale files from an existing `export_dir` into
  subsequent `--tarball` archives and preserves symbolic links inside tarballs
  instead of dereferencing them.
- `wait_for_http` now bounds each `curl` probe with `--connect-timeout` and
  `--max-time` clamped to the remaining readiness budget and detects early
  service exit instead of hanging past `timeout_seconds`.
- Live supervisor control polling guards `shopt -p nullglob` under
  `set -euo pipefail` so restart requests cannot abort the batch script when
  `nullglob` is disabled.
- `parse_slurm_time_limit` now parses explicit zero-day time limits (`0-HH`,
  `0-HH:MM`) as hours instead of minutes/seconds.
- Relative `--settings-file` paths now resolve against the resolved request
  working directory (`request.cwd`) before checking existence.
- Cluster PMI-2 library discovery preserves `LD_LIBRARY_PATH` and `srun`-adjacent
  search-path precedence instead of lexicographically sorting system directories first.
- Rendered metrics sampling restores the shell's `nullglob` option rather than
  leaking `shopt -s nullglob` into the rest of the batch script.
- `lint --fix` recognizes inline flow-mapping `depends_on` entries
  (`redis: {condition: service_started}`) as already explicit.
- `clean --deep` validates that `<cache_dir>/runtime` is not a symlink and every
  target lies directly under `<cache_dir>/runtime/<job_id>` before deletion,
  uses symlink-safe size traversal, and avoids overflow on large `--age` values.
- `diff --jobs` preserves dotted service names in matrix rows and surfaces
  `provenance.source_content_hash` differences.
- `watch` now threads custom `--sstat-bin` overrides into live step telemetry,
  `debug` uses bounded tail reading on service logs, `notebook --format json`
  suppresses human prepare progress lines, `run --image` recognizes
  `--huggingface-cli-bin` as taking a value, `test` duration errors cite the
  actual flag (`--timeout` / `--preemption-grace`), and shell completions match
  the current CLI flags.
- `x-slurm.signal` with `shell: batch` now reaches the service step: the
  forwarding trap signalled the launch subshell, which died, orphaned `srun`
  and failed the job instead of letting it checkpoint. Teardown now also stops
  `srun` itself.
- A line break in the top-level `name` or `x-slurm.runtime_root` is rejected; it
  could inject arbitrary `#SBATCH` lines into the batch header.
- Top-level `x-slurm.cpu_bind` is exported as `SLURM_CPU_BIND` for the service
  steps instead of rendering `#SBATCH --cpu-bind` (and `salloc --cpu-bind`),
  which neither command accepts.
- A top-level `x-slurm.cpus_per_task` now reaches service steps without their
  own value on every Slurm version: Slurm 22.05–23.02 stopped passing it to
  `srun`, so those steps ran on one CPU.
- `HPC002` divides the per-node `x-slurm.mem` by the CPUs requested per node
  instead of by the whole allocation, and skips `mem: 0`.
- OOM and timeout summaries name `x-slurm.mem`/`x-slurm.time` and point to
  `stats --accounting`.
- `HPC010`/`HPC011` messages say that generated `--overlap` steps share CPUs and
  GPUs instead of claiming Slurm serializes them.
- `HPC014` also reports `SBATCH_ACCOUNT`, `SBATCH_PARTITION`, `SBATCH_QOS`,
  `SBATCH_TIMELIMIT` and `SBATCH_RESERVATION` overrides.
- Removed redundant `package.homepage` from `Cargo.toml` and unused license
  allowances from `deny.toml`.

## [0.2.4] - 2026-08-30

### Changed

- Reworked terminal onboarding and help around a safer preview-first workflow:
  templates are grouped and recover from invalid selections, generated commands
  preserve the selected file path, and real submission is clearly distinguished
  from `up --dry-run`.
- Made watch and replay adapt their layout and available-action help to terminal
  size, backend, and live-versus-replay mode. Line mode is now explicitly
  documented for piping, recording, and assistive tools.
- Refined internal planner, runtime, tracked-job, configuration, diagnostics,
  command, and output ownership into focused modules, with corresponding
  contributor architecture documentation and no intended behavior change.

### Fixed

- Restored raw mode, alternate-screen, cursor, mouse, and signal semantics after
  normal quit, setup failure, panic, SIGINT, SIGTERM, and SIGHUP. Slow scheduler
  probes now complete before terminal takeover instead of leaving a blank UI.
- Made `up --dry-run` render-only apart from its requested preview script, without
  staging provenance into the shared cache, and made JSON bootstrap commands
  reject interactive or incomplete invocations before prompting or writing.
- Corrected semantic usage exit codes, quiet validation, closed-pipe completion
  output, explicit color and locale handling, watch-setting validation, and
  terminal-cell layout for wide and combining Unicode text.

## [0.2.3] - 2026-07-17

### Changed

- Consolidated integration coverage into nine explicit test binaries backed by
  shared harnesses, while retaining isolated targets for timeout-sensitive and
  process-global suites. A release-metadata guard now requires every top-level
  integration-test source to be registered exactly once within that budget.
- Comprehensive local and CI gates now use workspace-aware Cargo commands with
  incremental compilation disabled, while focused development commands keep
  incremental builds. Local artifact maintenance adds a required `cargo-sweep`
  preview and a default 8 GB cache budget.
- Refreshed contributor and architecture guidance for the shared test harnesses,
  build artifact policy, repository structure, and supported allocation scope.

### Fixed

- Kept `AGENTS.md` typo and link checks consistent between the local
  documentation gate and pull-request CI.
- Restored Linux release verification by isolating watchdog status coverage
  from temporary-cache preflight checks and making diagnostic assertions
  insensitive to renderer line wrapping. CI now surfaces per-test failure
  details as check annotations.

## [0.2.2] - 2026-07-11

### Added

- Added an additive, local-first run-evidence protocol for new tracked jobs:
  immutable run manifests and input locks, typed append-only annotation events,
  and an atomically rebuilt view under `.hpc-compose/evidence/<job-id>/`.
  `experiment bundle` is the first read-only consumer and includes only
  evidence that validates; comparison, generalized results, lineage, workspace,
  sweep-control, and other product features remain deferred.
- Added a bounded lifecycle for opt-in shared-filesystem probes, including a
  configurable `scancel` binary and `HPC_COMPOSE_FS_PROBE_TIMEOUT_MS`. The probe
  now records the parsable Slurm job id, cancels accepted work after client-side
  failure or timeout, and retains bounded diagnostics.

### Fixed

- Hardened tracked-job persistence and cleanup against unsafe job ids, corrupt
  or symlinked metadata, stale cleanup inventories, concurrent annotations and
  latest-pointer updates, scheduler-id reuse, and caller-supplied deletion
  paths. Cleanup now derives destructive paths from a locked, validated
  canonical record.
- Made image preparation and pruning transactional at the artifact boundary:
  builders publish through unique staging files under a strict per-artifact
  lock, manifests act as commit markers and self-heal after a successful
  rebuild, local image content participates in cache identity, and prepare
  diagnostics remain byte-bounded even for newline-free output.
- Historical experiment views now reconstruct from the persisted effective
  configuration without consulting changed interpolation inputs or requiring
  the original compose file, and rank-count arithmetic reports overflow instead
  of panicking.
- Hardened remote SSH/rsync operand validation, made watch/replay tests
  explicitly non-interactive, preserved bounded subprocess output on failures,
  and made release/formula automation reject stale releases and safely update
  an existing refresh branch.
- CI now captures bounded, redacted dev-cluster evidence before teardown, while
  release metadata tracks the latest actually published GitHub release instead
  of assuming the crate version already has downloadable assets.

## [0.2.1] - 2026-07-11

### Added

- Added `sweep submit --resume [--sweep-id <ID>]` to re-drive a partial sweep
  manifest after a failed submission. Resume submits only the trials that never
  got a job (those with a `submit_error` or a missing `job_id`) and leaves
  already-submitted trials untouched, keeping the sweep's id and `submitted_at`.
  Before resubmitting, it re-expands the current compose file with the stored
  sweep id (so `matrix: random` samples and per-replicate seeds reproduce) and
  refuses to continue if the sweep block drifted since the original submission.
  Spec edits outside the sweep block (a changed service `command:` or `image:`)
  are not covered by that hard guard, so resume also records the compose file's
  content hash at submit time and warns on stderr when the file changed since,
  since the resumed trials render from the current file and may diverge from
  already-submitted siblings.
  `--resume` composes with `--dry-run` (preview the resume set without
  submitting), `--max-trials`, `--skip-prepare`, `--force-rebuild`,
  `--no-preflight`, and `--format`. The `sweep-submit` JSON output gains
  additive `resumed`, `resubmitted`, and `skipped_already_submitted` fields (no
  `schema_version` bump).
- Added run tagging and notes on tracked job records: `experiment tag` attaches
  short set-semantic labels ("baseline", "lr-bug") and `experiment note` appends
  timestamped observations, both defaulting to the latest tracked run and
  targetable with `--job-id`. Tags and notes surface in `experiment show` and in
  `jobs list` (`tags`/`note_count`), and a repeatable `jobs list --tag <TAG>`
  filter keeps only jobs carrying every given tag. Tagging an older run never
  repoints the tracked "latest" record. Both commands support `--format json`
  with published schemas (`experiment-tag`, `experiment-note`); the record
  fields are additive, so existing records and schemas stay compatible.
- Added `render --annotate` and `plan --show-script --annotate`: the rendered
  preview script interleaves provenance comments (`# <- x-slurm.mem` field
  markers and `# --- artifact helpers (x-slurm.artifacts) ---` section banners)
  mapping generated lines back to the compose spec fields that produced them.
  Annotations are preview-only: submission paths never enable them, and without
  the flag the rendered script is byte-identical to previous releases.
- Added the static-safe `explain` command mapping spec fields to generated
  script lines and back: `explain --field x-slurm.time` lists the script lines
  a field produced (prefix matching allowed), `explain --line N` names the
  field behind one script line, and bare `explain` prints the full provenance
  map. `--format json` is a registered output schema (`schema --output
  explain`). Line numbers match the `render` / `plan --show-script` preview;
  echoed script fragments are secret-redacted.
- Added `diff --against-spec`: a pre-submit "what changed since job X" check
  that compares the current compose file's effective config against the config
  snapshot recorded on a tracked run (`--job-id <ID>`, default: the latest
  tracked run). Both sides are effective configs — interpolated and
  profile-merged — so an environment-variable change shows up even when the
  file is untouched; secret values are redacted on both sides, so a changed
  secret does not appear as a change. `--fail-on-change` exits non-zero when
  any change is found, for scripted pre-submit gates
  (`hpc-compose diff --against-spec --fail-on-change && hpc-compose up`).
  Sweep-trial records have their swept variables re-applied to the current
  side, so the sweep overlay itself does not read as drift. `--format json`
  output is pinned by the new `diff-spec` output schema.
- Added a `workspace` command group (`status`, `allocate`, `extend`,
  `release`) that drives the site's hpc-workspace tools (`ws_find`,
  `ws_allocate`, `ws_extend`, `ws_release`, `ws_list`) for the workspace named
  in the new settings `workspace` block (`[defaults.workspace]` /
  `[profiles.<name>.workspace]`). Allocation is idempotent and guarded by
  `ws_find`; `status` computes expiry from `ws_list`'s remaining time with a
  version-tolerant parser; `release` prompts for confirmation and refuses
  while tracked jobs keep cache or runtime state under the workspace. Resolved
  facts persist per profile in `.hpc-compose/workspace-state.toml`, and all
  four commands support `--format json` with pinned output schemas. Phase 1
  runs the tools locally (on the login node); submit-time integration
  (auto-allocate/auto-extend, expiry warnings) is planned, and its settings
  (`auto_allocate`, `auto_extend`, `warn_days_left`, `queue_buffer_days`) are
  already part of the settings surface.

### Changed

- Semantic planning failures (an undefined `depends_on` target, a service
  without an `image`, an empty `services:` map, unsatisfiable allocation
  geometry) now exit `2` like every other invalid-spec failure, instead of the
  generic `1`. This makes `validate`'s documented exit-code contract hold for
  the whole validation surface, so CI gates that branch on `2` classify these
  correctly.
- The inline preflight gate in `up`, `alloc`, `run`, `shell`, `notebook`,
  `germinate`, `dev`, `when`, `debug`, and `sweep submit` now exits `3`
  (environment not ready), matching the standalone `preflight` command instead
  of the generic `1`.
- Spec type mismatches now name the exact offending field
  (`failed to deserialize spec at compose.yaml (field 'x-slurm.nodes')`)
  instead of only the file.
- Preflight helper-mount findings are now site-neutral ("site Pyxis helper
  path ...") instead of naming HAICORE on every cluster.
- `new` now includes `hpc-compose validate` in its printed next-step commands,
  matching the quickstart's validate-first flow.
- Lint finding `HPC002` now interprets a unit-less `x-slurm.mem` value as
  megabytes — the same reading Slurm applies and `HPC009` warns about —
  instead of bytes, so its per-CPU figure is no longer misleading.

### Fixed

- `prepare --help` and the `hpc-compose-prepare(1)` man page showed an example
  using a nonexistent `--force` flag; the example now uses `--force-rebuild`.
- `new --list-templates` omitted the `jupyter` template because its
  `interactive` category was missing from the text listing's category order;
  the listing now derives categories from the catalog so no template can be
  silently dropped.

## [0.2.0] - 2026-07-04

### Added

- Added a versioned JSON output-schema contract for `--format json`. Every JSON
  command output is now backed by a `schemars`-pinned schema, and a new `schema`
  subcommand prints a command's output schema (`schema --output <command>`, e.g.
  `schema --output status`) so downstream tooling can validate hpc-compose
  output against a stable, checked-in contract.
- Added sampled CPU utilization to the metrics pipeline. `stats`, `watch`, and
  the metrics JSONL now carry per-sample CPU usage alongside the existing GPU and
  memory samples.
- Added per-service GPU attribution to the metrics pipeline. The in-job sampler
  records raw attribution facts (per-PID cgroup and Slurm rank environment, plus
  a live step-id to step-name map in `steps.jsonl`), and `stats` resolves them
  cgroup -> Slurm step -> service, attributing a GPU device to a service only
  when every process on that GPU resolves unanimously to one service. `stats`
  text output shows `service=` on GPU device and process lines; JSON output
  fills the already-nullable `service`/`rank`/`local_rank` fields (strictly
  additive, no `schema_version` bump). Shared GPUs, MIG, unrecognized cgroup
  layouts, and dead PIDs stay `null` rather than guessing, and all sampler
  probes are best-effort and can never affect the job.
- Honor the CLICOLORS convention (`CLICOLOR` / `CLICOLOR_FORCE`) alongside the
  existing `NO_COLOR` / `--color` / `TERM=dumb` logic under the `--color auto`
  policy. Precedence, highest first: `NO_COLOR` > `CLICOLOR_FORCE` > `TERM=dumb`
  > not-a-tty > `CLICOLOR=0`. Documented in the CLI reference.
- Added an opt-in real-GPU end-to-end recipe (`just remote-gpu-e2e`, backed by
  `scripts/remote_gpu_e2e.sh`) that exercises the remote-submit path against a
  real GPU cluster from a laptop, documented in `dev-cluster/README.md`.
- Added examples for arrays, mail notifications, healthcheck sugar, and secrets.
- Reject per-service `x-slurm.partition`, `.qos`, and `.account` with a teaching
  error. A single hpc-compose allocation runs in one partition/account/qos, so
  these cannot be routed per service. Instead of serde's opaque "unknown field",
  the validator now points at the top-level `x-slurm` fields and the roadmap's new
  [Heterogeneous Jobs](docs/src/roadmap.md) section, which describes the planned
  hetjob mechanism for routing components to different partitions.
- Added first-class `x-slurm.requeue` and `x-slurm.signal`. `requeue: true`/`false`
  renders `#SBATCH --requeue`/`--no-requeue` to control whether Slurm re-queues the
  whole job after node failure or preemption. `signal: { name, at_seconds, shell? }`
  renders `#SBATCH --signal=[B:]<name>@<sec>`, delivering an early-warning signal
  before the time limit so a job can checkpoint. `name` accepts a name (`USR1`) or
  numeric alias (`10`) from the `HUP`/`INT`/`QUIT`/`USR1`/`USR2`/`TERM` whitelist;
  `at_seconds` must be `1..=65535`. The default `shell: step` delivers straight to
  each service's job step (no trap needed); `shell: batch` (`B:`) delivers only to
  the batch shell and installs a non-exiting forwarding trap that relays the signal
  to the running services. Both fields flow through validation and resume-diff, are
  rejected alongside conflicting raw `--requeue`/`--no-requeue`/`--signal` in
  `x-slurm.submit_args`, and compose with `x-slurm.resume` through
  `SLURM_RESTART_COUNT` with no extra config. Ships the `preemptible-checkpoint`
  example.
- Added per-service `env_file:` (docker-compose compatibility). A string or list
  of dotenv-style files is read on the submit host, relative to the compose
  file's directory, and folded into the service `environment` at spec-load time.
  Merge precedence is lowest-to-highest: `env_file` entries in list order, then
  inline `environment:`. File contents are literal (no `${...}` expansion) while
  the paths are interpolated. A missing file or malformed line surfaces as a
  `SpecError::EnvFileNotFound` / `SpecError::EnvFileMalformedLine` miette
  diagnostic. env_file entries redact the same as inline `environment:` (by
  sensitive key name and declared `secrets:` values). Ships the `env-file`
  example with `.env` fixtures.
- Added `${VAR:?message}` / `${VAR?message}` required-variable interpolation.
  `${VAR:?message}` fails at spec-load time when `VAR` is unset or empty, and
  `${VAR?message}` fails only when `VAR` is unset; the message is interpolated
  and an empty message falls back to a generic diagnostic. Unsatisfied required
  variables surface as a `SpecError::RequiredVariableUnset` miette diagnostic
  with `export`/`.env` help. The `secrets-hf-token` example now guards its token
  with this form.
- Added first-class `x-slurm.reservation` and `x-slurm.licenses` fields that
  render `#SBATCH --reservation` / `--licenses` directives, feed the interactive
  `alloc`/`shell` option builder, and keep validation, interpolation, redaction,
  and resume-diff on the values. Setting either field alongside a conflicting raw
  `--reservation`/`--licenses` (`-L`) entry in `x-slurm.submit_args` is rejected.
- Extended `x-slurm.notify.email.on` with the richer Slurm mail-type events
  `time_limit`, `time_limit_90`, `time_limit_80`, `time_limit_50`, `requeue`,
  `invalid_depend`, `stage_out`, and `array_tasks`. Events now render in a stable
  canonical (`man sbatch`) order, `all` still collapses to `ALL` while keeping an
  explicit `array_tasks` modifier, and using `array_tasks` without `x-slurm.array`
  is rejected.

### Changed

- **BREAKING:** every per-command "give up after this long" flag is now spelled
  `--timeout` and takes a DURATION string (`30s`, `5m`, `1h`, or a bare number
  of seconds). The old spellings are removed outright (no hidden aliases), and
  each command's default is unchanged:

  | Command | Before | After | Default |
  | --- | --- | --- | --- |
  | `test` | `--wait-timeout <DURATION>` (alias `--timeout`) | `--timeout <DURATION>` | `180s` |
  | `notebook` | `--ready-timeout <DURATION>` | `--timeout <DURATION>` | `10m` |
  | `germinate` | `--pending-timeout <DURATION>` | `--timeout <DURATION>` | `30m` |
  | `when` | `--timeout <DURATION>` | unchanged | none |
  | `sweep observe` | `--timeout <DURATION>` | unchanged | none |
  | `doctor mpi-smoke` / `fabric-smoke` / `readiness` | `--timeout-seconds <SECONDS>` | `--timeout <DURATION>` | `5m` (was `300` seconds; same duration) |

  `doctor --timeout` still accepts a bare number of seconds, so
  `--timeout-seconds 300` migrates to `--timeout 300` (or `--timeout 5m`).

- **Spec validation is now enforced at the planner chokepoint and covers more
  cases.** The full validator runs before any plan/render/submit, and it now
  guards Slurm time formats, `volumes:` short syntax (`host:container[:ro|rw]`),
  conflicting `gpus:`/`x-slurm.gres` GPU requests, memory-unit strings, and
  overlaps between first-class fields and raw `x-slurm.submit_args`. **Behavior
  change:** specs that earlier slipped through (invalid durations, malformed
  volume/memory strings, or a GPU count declared both ways) are now rejected with
  a miette diagnostic instead of being accepted and rendered incorrectly. Review
  specs
  that previously validated only by luck.
- `sweep stop` now routes through the shared destructive-action confirmation
  prompt, matching `down`/`cancel`, so stopping a running sweep asks before
  cancelling its trials (bypass with the standard non-interactive/force path).
- Scheduler probes for `sweep` and `diff` are batched and redundant `sacct`
  calls are gated, reducing the number and latency of scheduler queries on those
  paths.
- The `watch` TUI moves its scheduler probes onto a background worker thread, so
  the UI keeps repainting and stays responsive while probes are in flight.
- Documented and pinned the precedence of global versus per-service `x-slurm`
  settings so the resolution order is unambiguous and regression-tested.

### Removed

- **BREAKING:** the hidden deprecated `prepare --force` alias for
  `prepare --force-rebuild` is gone; `prepare --force` is now an unknown-flag
  error. `--force` now means only "overwrite the output file" (`new`/`evolve`)
  everywhere in the CLI. Use `prepare --force-rebuild`.

### Fixed

- `when --after-job` now treats `LAUNCH_FAILED` and `RECONFIG_FAIL` as terminal
  states, matching the job tracker's `JobState::is_terminal`. Previously the
  dependency resolver used a narrower terminal-state list that omitted these two,
  so a dependency job that ended in either state was classified as still pending
  and the `when` monitor polled forever (or exited with a timeout error) instead
  of resolving the condition. Now `afterany`/`afternotok` are satisfied and
  `afterok` fails fast with a "can never satisfy" error, as they already did for
  every other failed terminal state.
- Restore the terminal on `SIGTERM`/`SIGHUP` while the `watch` TUI is in the
  alternate screen, so an interrupted watch no longer leaves the shell in a
  broken state.
- Warn instead of silently ignoring corrupt state files and truncated scheduler
  output, so partial/damaged runtime state surfaces a diagnostic rather than
  being dropped.
- Flush a final metrics sample at job end and degrade GPU fanout gracefully when
  a device query fails, so end-of-run metrics are complete and a single failing
  GPU probe no longer aborts collection.
- Populate `gpu_count` from device samples and aggregate the `watch` GPU line so
  multi-GPU utilization is reported correctly.

### Security

- Redact secret values in `plan` output paths. Secret values (by sensitive key
  name and declared `secrets:` values) are now masked in `plan` text and
  `--format json` output the same way they are elsewhere, closing a path that
  could echo secrets into logs or captured command output.

## [0.1.52] - 2026-06-30

### Fixed

- Preserved existing user-managed file permission semantics for atomic rewrites
  by rejecting read-only regular destinations before replacing them.

## [0.1.51] - 2026-06-29

### Added

- Added a `plan_render` benchmark for tracking plan construction and render
  throughput against the development Python example.

### Changed

- Scheduler-backed probes now run through a shared timeout-aware command runner
  so unavailable or hanging Slurm commands surface quickly in stats, accounting,
  and queue diagnostics.
- `stats`, `logs`, and `watch` now read large JSONL metrics and log files from
  the needed suffix instead of loading full files for each refresh.

## [0.1.50] - 2026-06-28

### Changed

- Refined setup, runtime, cache, cleanup, schema, and observability docs so the
  examples match the current CLI behavior and generated command surfaces.
- Aligned HAICORE full-GPU examples and the bundled agent skill with the
  `normal` partition GRES syntax (`gpu:N`, for example `gpu:1`).

### Fixed

- Corrected the shipped pre-commit hook metadata and documentation so the
  default hooks only claim `compose.yaml`; `compose.yml` users now get an
  explicit override snippet that points both hooks at the staged filename.

## [0.1.49] - 2026-06-27

### Added

- Dev-cluster safe dry-runs are now a first-class, asserted capability: the
  in-container suite proves `up --dry-run` renders a valid sbatch while
  submitting nothing (queue and accounting unchanged, text and `--format json`),
  and the remote suite proves `up --remote --dry-run` stages-but-doesn't-
  submit on the login node.
- Real-scheduler e2e coverage for read-side affordances that were previously only
  fake-tool tested: `weather` (live node/queue signals, text + JSON), N-way `diff`
  of two real runs, `when` (evaluates live conditions and declines to submit when
  unmet), and the interactive `watch` TUI driven under a pseudo-terminal
  (`dev-cluster/pty-run.py`) — asserting it enters **and** restores the alternate
  screen so it never leaves the terminal in a bad state.
- New `dev-cluster-otp-e2e` harness (`scripts/devcluster_otp_e2e.sh`,
  `just dev-cluster-otp-e2e`) and an `otp-sim` toggle baked into the dev-cluster
  image (`dev-cluster/otp-sim.sh`): the SSH login-node stand-in can now require an
  OTP/2FA-style second factor, and the harness proves a multi-command laptop
  session (`up --remote`, `up --remote --dry-run`, a `pull`-style transfer)
  authenticates **exactly once** via SSH ControlMaster multiplexing. Wired into
  the CI `dev-cluster-e2e` job.

### Changed

- `notebook`'s Jupyter SSH tunnel hint now carries the same connection-
  multiplexing options (and OTP note) as `reach`/`pull`/`experiment`, so a login
  node that requires an OTP/2FA prompts only once per session instead of charging
  a fresh prompt for the notebook tunnel.

## [0.1.48] - 2026-06-22

### Added

- Local Slurm dev-cluster support, including single-node and multi-service
  examples plus an end-to-end dev-cluster CI path.
- New workflow inspection and retrieval commands: `experiment show`,
  `checkpoints`, N-way `diff`, `pull`, and `reach`.
- Sweep workflow upgrades: `sweep results`, sweep-aware `score`/`stats`,
  replicate rollups, and `objective.scaling_axis`.
- `hf://` model and dataset `stage_in` support with content-addressed cache
  reuse and immutable revision validation.
- Submit-time provenance now records tool, git, and image details, with
  `.hpcignore` support for content-addressed source snapshots.
- `run --dataset` / `--output`, notebook `login_host` and JSON output, and
  `x-slurm.parallelism` GPU cross-check metadata.

### Changed

- CLI help, validation, preflight, and prepare paths now share generated
  command-group metadata and provide more direct next-step hints.
- Runtime jobs expose `HPC_COMPOSE_JOB_DIR` for portable host-backend scripts and
  surface readiness-derived endpoints/next commands after startup.
- Manpages and CLI reference docs were regenerated for the new commands and
  flags.

### Fixed

- Hardened `hf://` staging against shell injection and partial downloads.
- Fixed sweep scoring/JSON edge cases, zero-baseline scaling, and
  `--huggingface-cli-bin` propagation.
- Stopped requesting unsupported `AllocTRES` fields from `sstat`.
- Repaired stale `up` lock reclamation and dev-cluster shellcheck
  compatibility.
- Fixed notebook JSON output, sweep trial scoring, and CLI reference markdown
  lint.

## [0.1.47] - 2026-06-20

### Added

- `x-slurm.runtime_root`: optional override for the per-job runtime-state
  directory (`<runtime_root>/<job-id>/{logs,metrics,state.json,artifacts}`),
  defaulting to `<submit_dir>/.hpc-compose`. Resolved to an absolute path at
  submit time and rejected by `preflight` when it points at node-local storage.
- `x-slurm.cleanup.runtime_cache` (`never` | `on_success` | `always`, default
  `never`): controls whether the batch teardown trap removes the per-job enroot
  runtime cache.
- New "Files and Directories" documentation page describing the metadata,
  runtime, and cache directory layouts, the path-affecting environment
  variables, and the cleanup scope of each command.

### Changed

- The rendered `JOB_ROOT` is now baked as a resolved absolute path at submit
  time instead of relying on `${SLURM_SUBMIT_DIR:-$PWD}` at job runtime, so a
  job's runtime state no longer depends on `$SLURM_SUBMIT_DIR` being set and
  shared-visible. Dry-run previews keep the portable form.
- The default batch-log location moved from `slurm-%j.out` in the submit
  directory to `<runtime_root>/logs/hpc-compose-%j.out` (created host-side
  before submission). Set `x-slurm.output` to override.
- `x-slurm.output` / `x-slurm.error` now reject parent-directory (`..`)
  traversal and whitespace-only patterns in addition to the existing
  line-break / null-byte checks.
- `jobs clean` and `down` now also reap the hpc-compose-managed default batch
  log, the per-job enroot runtime cache (`<cache_dir>/runtime/<job-id>`), and
  the rendezvous records the job owns; `cache prune` removes now-empty parent
  directories (never the cache root).
- Concurrent cache-manifest updates are serialized with a best-effort advisory
  lock, closing a lost-update window on shared filesystems.

### Fixed

- `jobs` latest-pointer repair now also repairs the tracked notebook pointer.
- The prepare-time enroot environment now exports `ENROOT_TEMP_PATH` so scratch
  lands on the cache filesystem instead of the node's default `/tmp`.
- GPU metric samples reuse a stable per-node directory instead of accumulating
  one directory per sampling interval.

## [0.1.46] - 2026-06-19

### Added

- macOS authoring guidance surfaced in `doctor`, `preflight`, and `up` so authors
  understand which commands are runtime-supported versus authoring-only.
- A minimum supported Rust version (`rust-version = "1.88"`) is declared so older
  toolchains fail with a clear error instead of an obscure edition-2024 build error.
- A CI `msrv` job that builds against the pinned `1.88` toolchain.

### Changed

- The install one-liner now leads with a zero-edit "latest release" command; the
  pinned-tag form is presented as the reproducible / cluster-recommended variant.
- Governance and supply-chain documentation: added `CHANGELOG.md`, `CODEOWNERS`,
  and `GOVERNANCE.md`, and clarified the `SECURITY.md` reporting channel to prefer
  GitHub private vulnerability reporting.
- Documentation now lists the full case-insensitive substring set that triggers
  name-based redaction, and documents the `test` command's canonical
  `--wait-timeout` flag (alias `--timeout`).
- Breaking CLI history is now explicit: the former top-level submit workflow is
  documented as the canonical `up` command (`submit` -> `up`) so release notes do
  not hide the rename.
- Release automation pushes the Homebrew formula refresh branch with
  `--force-with-lease` instead of `--force`.

### Fixed

- Install one-liner no longer requires manual version substitution to work on a
  literal copy/paste.
- Corrected `lint` documentation: warnings fail by default and `--allow-warnings`
  downgrades them to advisory; the non-existent `lint --strict` flag was removed.
- CI-integration snippets use `vX.Y.Z` / `${HPC_COMPOSE_VERSION}` placeholders so
  they no longer silently rot against a fixed release tag.

### Security

- Rendered scripts and persisted job state containing resolved secrets are now
  written owner-only (mode `0600`); documentation advises keeping secret-bearing
  specs and state in non-group-readable directories.
- Removed a stale advisory ignore (`RUSTSEC-2025-0119`) from `deny.toml` that no
  longer matched any crate in the dependency tree.
- Release binaries are stripped of symbols (`strip = "symbols"`) in the release
  profile.
