# Monitor a Run

Status, watch, logs.

After a real submission, `hpc-compose` writes per-job runtime artifacts under:

```text
<runtime-root>/<job-id>/
```

`<runtime-root>` defaults to `<submit-dir>/.hpc-compose` and can be overridden with `x-slurm.runtime_root`. The tracked submission record lives next to the compose file under `.hpc-compose/jobs/<job-id>.json`, and together those paths let follow-up commands reconnect without resubmitting.

## Common Commands

```bash
hpc-compose status -f compose.yaml
hpc-compose status -f compose.yaml --verify
hpc-compose ps -f compose.yaml
hpc-compose watch -f compose.yaml
hpc-compose watch -f compose.yaml --hold-on-exit always
hpc-compose watch -f compose.yaml --watch-mode line
hpc-compose logs -f compose.yaml --follow
hpc-compose logs -f compose.yaml --grep 'error|oom' --since 30m
hpc-compose stats -f compose.yaml
hpc-compose stats -f compose.yaml --accounting
hpc-compose diff 12345 12346 -f compose.yaml
```

| Command | Use it for |
| --- | --- |
| `status` | Scheduler state, batch log path, runtime paths, and failure-policy state. Add `--verify` when reconnecting after a laptop, SSH, or watch session was interrupted. |
| `ps` | Stable per-service snapshot with readiness, status, restart counters, and log path. |
| `watch` | Live terminal UI; falls back to line-oriented output on non-interactive terminals. |
| `logs` | Text log output, optionally focused, searched, or coarsely time-filtered. |
| `stats` | Tracked metrics, Slurm step statistics, and optional accounting rollups. |
| `diff` | Compact comparison between two tracked submissions. |

Use `--format json` on non-streaming commands when automation needs stable fields. `stats` also supports `--format csv` and `--format jsonl`.

## Status Verification

`hpc-compose status --verify` keeps the normal status view and adds a read-only reconciliation pass. It cross-checks the tracked submission record, scheduler status, latest runtime `state.json`, checkpoint history, batch and service logs, and artifact manifest location. The goal is to flag contradictions such as "accounting says the job failed, but local runtime state still looks running" or "artifact export was configured, but no teardown manifest exists for a terminal job".

Verification findings are diagnostic only. The command does not remove tracked records, rewrite latest pointers, cancel jobs, export artifacts, or clean runtime directories. Suggested fixes are printed as explicit follow-up commands so the user can decide whether to run `debug`, `logs`, `artifacts`, `down`, `clean`, or `clean --deep`.

## Watch UI

On an interactive terminal, `watch` and the default `up` follow mode open a live view. `run` streams line output by default; pass `--watch-mode tui` (or `--hold-on-exit`, which selects `auto`) to get the live view there. The header shows the spec, job ID, scheduler state with elapsed time, a walltime gauge, GPU/CPU/RSS telemetry when the sampler or Slurm reports it, and a one-line health banner (queued reason, failing services, or the remediation for a failed terminal state). A right-aligned badge shows how fresh the scheduler data is: `squeue ✓ 2s` when the last probe succeeded, `… 8s` while a slow probe is still running, and `✗ timeout` when it failed (`ok`, `..`, and `!!` on ASCII terminals). A failed probe or unreadable runtime state never closes the view: the last known state stays on screen with an error line in the footer.

At 90 columns or wider the services table (state, service, node, uptime, restarts, exit code), the selected service's details, and per-node GPU bars sit to the left of the log pane; narrower terminals such as 80×24 stack the services above the logs. A queued job shows its pending reason, estimated start, and time waited instead of an empty log pane. Services without a readiness probe show a neutral `-` instead of an unhealthy marker. The view holds the final screen on failures by default so the failing service, final scheduler state, and next diagnostic commands stay visible.

Keybindings:

| Key | Action |
| --- | --- |
| `Tab` | Switch focus between the services table and the log pane. |
| `j` / `Down`, `k` / `Up` | Select the next or previous service; with the log pane focused, scroll the log one line. |
| `g` / `G` | Jump to the first or last service; with the log pane focused, to the oldest or newest log line. |
| `Enter` | Open a detail panel for the selected service (placement, ntasks, nodelist, restart policy, timings, assertions); `Esc` or `Enter` closes it. |
| `/` | Filter services by name as you type; `Enter` keeps the filter and `Esc` restores the previous one. With the log pane focused, `/` finds in logs instead. |
| `f` | Find within log content as you type; the view jumps to the newest match, matching lines get a `/` marker, and the log header counts them. |
| `n` / `N` | Jump to the previous (older) or next (newer) match, wrapping around. |
| `e` / `E` | Jump to the previous or next error line (`error`, `fatal`, `panic`, `traceback`). |
| `Space` | Pause or resume log following. While paused the header shows `+N new` for lines that arrived meanwhile. |
| `PgUp` / `PgDn` | Scroll the log pane by one visible page. |
| `Home` / `End` | Jump to the oldest buffered line, or return to live follow. |
| `a` | Toggle between the selected service log and all tracked service logs merged in arrival order. |
| `w` | Toggle wrapping of long log lines (otherwise they are cut and marked with `›`). |
| `z` | Zoom the focused pane to the full screen; the zoomed log drops the severity marker column so copied text is clean. |
| `o` | Cycle service ordering between spec order and triage (failed, then failing readiness probes, first). |
| `r` | Request a live restart of the selected service (both Slurm batch jobs and local supervised jobs, via `<job>/control/restart/`). |
| `R` | Refresh scheduler state now instead of waiting for the next poll. |
| `d` / `l` / `s` | Show the exact `debug`, `logs`, or `stats` command in the footer and copy it to the clipboard (OSC 52; works over SSH). The last one is also printed after the view closes. |
| `y` | Copy a ready-to-run `logs` command for the selected service to the clipboard. |
| `L` | Open the selected service log in `$PAGER` (default `less -R +G`); quitting the pager returns to the live view. |
| `m` | Toggle mouse capture: on, the wheel scrolls the log pane three lines per step; off, the terminal's own text selection works. |
| `Ctrl-L` | Redraw the whole screen. |
| `?` | Toggle the keybinding overlay. |
| `Esc` | Close the help or detail overlay, then clear the search or filter, then leave zoom. |
| `q` / `Ctrl-C` | Leave the watch view without cancelling the job (the footer says `q detach (job keeps running)`). In `dev --tui`, `q` stops the dev job unless `--keep-running` is set, and the footer says `q stop & quit`. |

Each log row carries a marker column: `E` for lines mentioning `error`/`fatal`/`panic`/`traceback`, `W` for `warn`/`warning` (colored subject to the active color policy). Logs keep their own ANSI colors, but other terminal control sequences (cursor movement, screen clears, clipboard writes) are removed. Progress bars that redraw with carriage returns, such as `tqdm` and PyTorch, show their latest state live, before the line ends with a newline. Each view keeps the newest 2000 lines; `L` opens the full file.

Use `--hold-on-exit never|failure|always` on `up` or `watch` to control whether the final TUI stays open after a terminal scheduler state. After the view closes, the last 20 log lines of the selected (or failing) service are printed to the terminal so they are not lost with the alternate screen.

The `r` restart action writes a request under `<job>/control/restart/` consumed by the in-allocation Slurm batch supervisor or the local supervisor — the same protocol used by `hpc-compose restart` and `hpc-compose dev` file-watch reloads. Run `hpc-compose dev --tui` to get this live view during a dev session: file-watching keeps reloading changed services in the background while the watch UI (including `r` for an on-demand restart) runs in the foreground. Without `--tui`, `dev` keeps its line-oriented output, which is friendlier for CI and logs: service output streams with `[service]` prefixes, and each reload names the changed files and the services it restarts (for example `dev reload: changed src/app.py -> restarting api, worker`). The watcher ignores `.hpc-compose`, the cache directory, version-control directories such as `.git`, `target`, and dependency and tool-cache directories such as `node_modules`, `.venv`, and `__pycache__`.

The watch view is flicker-free: every frame is written in one synchronized terminal update that repaints only the rows that changed, which also keeps the bytes sent over SSH small. Log files are tailed every 250 ms and runtime state is re-read every second. Slurm is polled every 5 seconds while the job runs, every 15 seconds while it is pending (30 seconds after two minutes in the queue), and not at all once a terminal state is confirmed. Telemetry follows the metrics cadence, but a job without sampler step data is never queried with `sstat` more often than every 30 seconds. Environment variables tune the live view:

| Variable | Effect |
| --- | --- |
| `HPC_COMPOSE_WATCH_REFRESH_MS` | Fixed scheduler and runtime-state refresh interval in milliseconds, replacing the adaptive cadence above (clamped to 100–60000). Log tailing stays at 250 ms. |
| `HPC_COMPOSE_WATCH_METRICS_REFRESH_MS` | Telemetry refresh interval in milliseconds (default 5000, clamped to 500–600000). |
| `HPC_COMPOSE_WATCH_MOUSE` | Set to a non-zero value to start with mouse capture on (`m` toggles it live). Off by default so native terminal text selection keeps working. |
| `HPC_COMPOSE_FORCE_WATCH_UI` | Force the alternate-screen watch UI even when terminal detection would normally fall back to line mode. Intended for debugging terminal detection. |
| `HPC_COMPOSE_DISABLE_WATCH_UI` | Disable alternate-screen UI initialization and use line-mode fallback. Takes precedence over `HPC_COMPOSE_FORCE_WATCH_UI`; useful for automation with a controlling terminal. |

These display preferences can also be set per-project in `.hpc-compose/settings.toml` under a `[watch]` section; environment variables take precedence over the file:

```toml
[watch]
sort = "triage"          # spec | triage
wrap = true
refresh_ms = 500         # 100–60000; omit for the adaptive cadence
metrics_refresh_ms = 2000 # 500–600000
mouse = false
```

Use `hpc-compose up --watch-queue` when you want explicit queue polling before the watch view opens. It prints queue state changes, pending reason, and expected start time when Slurm exposes them; `--queue-warn-after <DURATION>` controls the one-time long-pending warning.

Use `--watch-mode line` when you are recording output, using a screen reader, running in CI, or working in a terminal where alternate-screen UIs are inconvenient. Line mode preserves detailed scheduler and log updates without alternate-screen control codes.

Line mode reports changes to pending reasons and estimated start times when
the scheduler supplies them, even while the job remains pending. A pending
reason explains what the scheduler is waiting for; it does not establish that
the application has stalled.

In `watch`, the service list follows keyboard selection when the services do not all fit and shows how many are hidden (`(+N more)`). Below 20×7 the view only shows the size it needs and how to quit. Use line mode or `logs --lines 200` when a very small terminal cannot show enough context.

## Logs

Runtime logs live under:

```text
<runtime-root>/<job-id>/logs/<service>.log
```

Unless `x-slurm.output` is set, real submissions also write the top-level batch log under `<runtime-root>/logs/hpc-compose-<job-id>.out`. Check the batch log first when a job fails before any service log appears.

Service names containing non-alphanumeric characters are encoded in log filenames. Prefer `[a-zA-Z0-9_-]` in service names for readability.

Each service log is bracketed by timestamped lifecycle markers so a run does not look stuck before it produces output. A `[hpc-compose] <ts> service <name>: container starting via srun …` line is written just before the container launch (which is where srun scheduling and the first-use image extract happen), and a `[hpc-compose] <ts> service <name>: command exited rc=<code>` line is written when the command finishes. The gap between the start marker and the command's own first line is the container-launch time, not a hang. With `runtime.backend: host` no container is started, so the start marker reads `command starting via srun`.

Use `--grep <pattern>` to print only matching raw log lines across selected service logs. Use `--since <duration>` for coarse time-bounded initial output, for example `30s`, `15m`, `2h`, `1d`, or `1h30m`. Because service logs do not include line timestamps, `--since` filters by each log file's modification time rather than by individual line time. Follow mode still starts from the current end of each selected log and applies `--grep` to appended lines. Use `logs --tmux` (with optional `--service`, `--session`, `--no-attach`, and `--tmux-bin`) to open a local multi-pane `tmux` dashboard tailing the tracked service logs. Each pane's border shows its service name. Inside an existing tmux client the dashboard is opened with `switch-client` instead of a nested attach. Sessions are addressed with exact `=NAME` targets, so `hpc-compose-1` never matches `hpc-compose-12`. With `--no-attach`, the command prints the attach, detach, and kill commands for the session.

## Event Hooks

Per-service `x-slurm.hooks` can run host-side observability scripts when `restart_on_failure` accepts a restart or when the rolling restart window blocks a crash loop. Hook stdout/stderr is appended to that service's log, and non-zero hook exits are logged without changing the restart or failure outcome.

Use `on: restart` for retry notifications and `on: window_exhausted` for crash-loop alerts. Event hooks receive service identity, exit code, Slurm attempt, and restart-window counters through `HPC_COMPOSE_*` environment variables; see [Spec reference](spec-reference.md#servicesnamex-slurmhooks) for the full list.

## Metrics

Every run writes an allowlisted, redaction-safe hardware and runtime snapshot to `<runtime-root>/<job-id>/host.json` (kernel, architecture, Slurm version, allocation nodelist/node count, runtime backend/version, and GPU model/driver/VRAM capacity — never GPU UUIDs, serial numbers, or environment secrets), even when `x-slurm.metrics` is disabled.

When `x-slurm.metrics` is enabled, sampler files are written under:

```text
<runtime-root>/<job-id>/metrics/
  meta.json
  coverage.jsonl
  gpu.jsonl
  gpu_processes.jsonl
  steps.jsonl
  slurm.jsonl
  cpu.jsonl
  diagnostics/
```

Each GPU and CPU sampler tick also appends a per-interval coverage record to `coverage.jsonl` (`ts`, `collector`, `scope`, `expected_nodes`, `observed_nodes`, `degraded`, `reason`). In `meta.json`, `coverage.degraded` is sticky across the run (`coverage.degraded_ticks` counts degraded ticks and preserves the first degraded reason) so a transient multi-node fanout failure cannot be hidden by a later healthy tick.

Pass `--summary` to `hpc-compose stats` to compute a deterministic, timestamp-delta-integrated `RunTelemetrySummary` (`observed_seconds`, `uncovered_seconds`, `coverage_ratio`, time-weighted CPU/GPU utilization `min`/`mean`/`p95`/`max`, `peak_gpu_memory_mib`, `idle_gpu_seconds`, `queue_wait_seconds`, `time_to_ready_seconds`, `wall_seconds`) together with the parsed `host.json` facts.

The sampler can collect GPU snapshots through `nvidia-smi`, job-step CPU/memory snapshots through `sstat`, and sampled host CPU utilization from `/proc/stat`. Collector failures are best-effort: missing `nvidia-smi`, missing `sstat`, an unreadable `/proc/stat`, or unsupported queries do not fail the batch job itself.

### Sampled CPU utilization

The `cpu` collector writes one `cpu.jsonl` row per node per interval with:

- `cpu_util_pct` — busy percentage (0–100, one decimal). It is computed as the non-idle over total delta of the aggregate `cpu` line in `/proc/stat` between the current and previous sample. The collector keeps the previous tick's counters in a per-node state file, so no extra sleep is spent inside a sample.
- `core_count` — the number of logical cores (per-core `cpuN` lines in `/proc/stat`).
- `loadavg_1m` — the 1-minute load average from `/proc/loadavg`.
- `node` — the sampling node, populated the same way GPU rows are, so multi-node allocations carry one row per node each tick.

On a multi-node allocation the collector fans out through `srun` (the same mechanism the GPU collector uses) and, if that `srun` fails for a tick, degrades to sampling the batch node's own `/proc/stat` rather than dropping the tick. `/proc/stat` is Linux-only; a node without it marks the CPU collector unavailable through the warn-once diagnostics instead of failing the job.

**First-sample caveat:** the very first sample for a given node has no previous counters to diff against, so its `cpu_util_pct` is `null`. Utilization appears from the second sample onward. `hpc-compose stats` surfaces the latest per-node `util`/`cores`/`load1` (plus a cross-node mean/max summary on multi-node jobs); the `--format json` snapshot exposes `sampler.cpu.nodes` and `sampler.cpu.summary`; the watch metrics line appends a compact `cpu: <mean>%` segment once utilization is available.

### Idle resource watchdog

`x-slurm.watchdog` turns sampler history into advisory idle-resource warnings. It is opt-in and currently warn-only:

- `status` and `stats` print a `Watchdog:` block and expose a structured `watchdog` object in JSON.
- `watch` adds a compact `watchdog: ...` segment to the metrics line only when a warning is active.
- The watchdog never cancels a job in the current implementation. `action: cancel` is reserved and rejected by validation.

The classifier reads a sustained history window, not just the latest sample. It waits until the scheduler reports `RUNNING`, the grace period has elapsed, and enough sampler timestamps cover the configured `window_seconds`.

GPU classifications use:

- compute: `gpu.jsonl` `utilization_gpu`
- memory residency: `memory_used_mib / memory_total_mib`

`utilization_memory` is GPU memory bandwidth and is intentionally not used as residency. Low GPU compute with low VRAM is reported as `idle`; low GPU compute with high resident VRAM is `resident_idle`.

CPU classifications use:

- compute: `cpu.jsonl` `cpu_util_pct`
- memory residency: step RSS from `slurm.jsonl` against memory in `AllocTRES`, when Slurm reports both

Low CPU compute with low memory is reported as `wrapper_stuck`; low CPU compute with high RSS is an `io_wait_like` warning. When RSS or allocation memory is unavailable, CPU warnings remain compute-only and say that memory residency is unavailable.

### Per-service GPU attribution

Because every service runs as its own Slurm step, sampled GPU processes can usually be attributed back to the service that owns them. Attribution is two-stage:

1. **At sample time (in the job)** the sampler captures, per GPU process row, the raw `/proc/<pid>/cgroup` content plus `SLURM_PROCID`/`SLURM_LOCALID` from `/proc/<pid>/environ`, and records the live step-id to step-name map through `squeue` in `steps.jsonl`. These facts exist only while the job is alive, so they must be captured live; every probe is best-effort and can never affect the job.
2. **At read time (`hpc-compose stats`)** the cgroup capture is parsed into the owning Slurm step (both the cgroup v2 `slurmstepd.scope/job_<id>/step_<sid>` and the cgroup v1 `/slurm/uid_<uid>/job_<id>/step_<sid>` layouts are recognized), the step is resolved to a service through `steps.jsonl` and the tracked step registry, and `gpu_processes.jsonl` rows get their `service` filled. A `gpu.jsonl` device row inherits a `service` only when **every** process observed on that GPU UUID resolves unanimously to one service.

The rule everywhere is **null, never guess**. `service`, `rank`, and `local_rank` stay `null` when:

- the GPU is shared by two services, by another job's process (`nvidia-smi` shows all processes on non-exclusive nodes), or by any process whose step could not be resolved;
- the cgroup layout is unrecognized (non-cgroup `proctrack` plugins) or `squeue` was unavailable while the job ran;
- the process belongs to a non-service step (the sampler's own multi-node fanout steps fall through to null by design);
- the job ran under **MIG** — attribution on MIG-partitioned devices is out of scope and reports `null`;
- the run predates this feature, or the PID exited between the `nvidia-smi` query and the `/proc/<pid>` probe.

`rank` and `local_rank` are filled from the captured `SLURM_PROCID`/`SLURM_LOCALID` only for services with distributed placement, where a Slurm task rank is meaningful; other services keep them `null`.

Per-backend reliability: enroot/pyxis, apptainer/singularity, and host services all run inside their step's cgroup with host-visible PIDs, so attribution behaves the same for all of them. Locally launched (non-Slurm) jobs have no steps and always report `null`.

### Energy, AMD ROCm, MIG, and Telemetry Notes

- **GPU energy integration, AMD ROCm & NVIDIA MIG telemetry:** `stats --summary` integrates per-GPU instantaneous power samples into trapezoidal energy totals (`gpu_energy_joules`, `gpu_energy_wh`, `gpu_power_mean_w`, and `gpu_energy_basis`), subtracting uncovered sampler outage intervals (`coverage.jsonl`) and deduplicating shared physical-board power across NVIDIA MIG instances. In the N-way matrix (`diff --jobs --format csv` / `text` / `json`), energy rows are emitted as `gpu_energy_j` and `gpu_energy_wh`. On AMD GPUs, `host.json`, `doctor`, `preflight`, and the runtime GPU collector support `amd-smi` (with `rocm-smi` fallback), writing the same normalized `gpu.jsonl` schema as NVIDIA GPUs. Each periodic sampler tick runs under a bounded `timeout` wrapper so a wedged NVML/ROCm or `srun` call records a `"sampler_timeout"` degradation event in `coverage.jsonl` instead of hanging the job.
- **`sstat`-derived GPU utilization and memory require cluster `acct_gather` NVML.** The `slurm.jsonl` collector exposes whatever `sstat` reports, but live per-step GPU accounting depends on the cluster having the NVML `acct_gather` plugin enabled, which is rarely present. The GPU numbers you can rely on come from the `nvidia-smi` / `amd-smi` / `rocm-smi` collector (`gpu.jsonl`), not from `sstat`.
- **A final sample is flushed at job end.** When the sampler stops during `cleanup()`, it takes one extra synchronous sample before tearing down the periodic loop, so the window between the last interval tick and job teardown is captured. The final sample is time-bounded so a hung `nvidia-smi`/`amd-smi` or `sstat` cannot delay cleanup.
- **Multi-node GPU fanout degrades to batch-node sampling.** On a multi-node allocation the sampler fans out to every node through `srun`. If that `srun` fails for a tick, the sampler falls back to sampling the batch node's own GPUs and records a degraded note on the GPU collector rather than dropping the whole tick.

Add `--accounting` to `stats` when you need post-run `sacct` rollups for reporting. The accounting summary includes allocated CPU-hours, total CPU-hours when available, allocated GPU-hours, allocation-based memory byte-seconds, and observed maximum RSS. Memory byte-seconds are labeled as allocation-based because Slurm's standard accounting fields do not reliably provide true per-line memory-seconds across all clusters.

## Diffing Runs

Use `hpc-compose diff <job-id-1> <job-id-2>` to compare two tracked submissions. The compact text view highlights outcome, resource, and config changes; `--format json` returns the full uncapped diff for notebooks or automation. Older tracked jobs without config snapshots still compare outcome metadata and report a note that config comparison is unavailable.

### N-Way Comparison Matrix

To compare more than two runs at once, drop the positional job ids and pass `--jobs a,b,c` (an explicit comma-separated list of tracked job ids). The result is a matrix with one column per run and one row per field that differs in at least one run — fields identical across every run are collapsed and omitted, so the output stays focused on what actually changed. The same outcome, provenance, resource, and config sections as the pairwise diff are projected across all runs, followed by a `metrics` section (`queue_wait_s`, `time_to_ready_s`, `wall_s`, `gpu_util_mean_pct`, `gpu_mem_peak_mib`, `idle_gpu_s`, `gpu_energy_j`, `gpu_energy_wh`, `observed_s`, `uncovered_s`) whenever telemetry or phase timings are recorded on any run.

Choose the output with `--format text|csv|json` (default `text`; the older `--matrix-format` spelling still works). `--format csv` emits a `section,field,<job_id>...` table for spreadsheets, while `--format json` serializes the full uncapped matrix (the text view caps the `config` section at 25 rows). This is a pure read-only projection over already-persisted records; like pairwise `diff`, it opens no connection and only probes the scheduler as much as `status` does.

```bash
hpc-compose diff --jobs 12345,12346,12347 --format csv
```

### Offline Archive Replay (`--archive-root`)

To inspect moved or published run archives on a laptop or reviewer machine without live Slurm access, pass `--archive-root <DIR>` to `status`, `ps`, `stats`, `logs`, or `diff` (combine with `--offline` to forbid any scheduler contact). `hpc-compose` rebases tracked runtime paths strictly beneath `<DIR>` in memory, falls back cleanly from broken symlinks to the latest recorded `attempts/<n>` directory, and never writes to disk.

```bash
hpc-compose --offline stats --summary --archive-root ./archive --job-id 12345
hpc-compose --offline diff --jobs 12345,12346 --archive-root ./archive --format csv
```

### Pre-Submit: What Changed Since a Run

`hpc-compose diff --against-spec` compares the current compose file's effective config against the config snapshot recorded on a tracked run — "you changed the learning rate and the image tag since job 12345" — catching accidental variable changes *before* they cost GPU-hours. Pass `--job-id <ID>` to pick the run; without it the latest tracked run is used.

Both sides are **effective** configs: the current side is recomputed through the same interpolation, resource-profile merging, and secret redaction that produced the snapshot at submit time. That cuts both ways deliberately — changing an interpolated environment variable shows up as a change even when the file on disk is untouched, and because secret values read `<redacted>` on both sides, a changed secret does not appear as a change. Records without a snapshot (`run`-style submissions and records written before config snapshots existed) fail with a clear message instead of a misleading empty diff.

`--fail-on-change` turns the check into a scriptable gate: it exits non-zero when any change is found and `0` when the spec is unchanged, so a pre-submit guard is one line:

```bash
hpc-compose diff --against-spec --job-id 12345 -f compose.yaml
hpc-compose diff --against-spec --fail-on-change && hpc-compose up
```

## Live Slurm Control & Interactive Inspection

Every running allocation polls a file-based control directory under `<runtime-root>/<job-id>/control/` on the shared filesystem — no daemon or extra network port is required:

- **Restart a service in-place (`hpc-compose restart <service>... | --all` or `watch` `r` key):** writes a file-based restart request under `<job-root>/control/restart/`. The batch supervisor sends `SIGTERM` to each named service's `srun` step, waits up to `x-slurm.teardown_grace_seconds` before `SIGKILL`, increments per-service `restart_count` and `last_restarted_at` in `state.json`, clears its previous `ready_at` / `finished_at` / `stop_reason` fields, re-invokes its launch function inside the existing Slurm allocation, and publishes an `ack-<request-id>` file so `restart --wait` observes completion deterministically. Pass `--remote` to delegate over ControlMaster SSH.
- **Graceful stop (`cancel --graceful` / `down --graceful`):** writes `<job-root>/control/stop.request`. Dependency waits and the main supervisor loop both poll `<job-root>/control/`, so teardown starts immediately even while a downstream service is waiting on upstream readiness. The supervisor marks live services with `stop_reason: "graceful_stop"`, executes bounded teardown, flushes final metrics, runs `collect_artifacts`, and writes `<job-root>/control/stopped` at the end of `cleanup()`. `down --graceful` waits for that completion marker (up to `HPC_COMPOSE_GRACEFUL_TIMEOUT_SECONDS`, default `30`) so artifacts can be exported cleanly before reaping metadata without calling `scancel`.
- **Interactive sibling shell (`hpc-compose shell --service <name> [--remote]`):** opens a fresh interactive `srun --jobid=<id> --overlap --pty --nodes=1 --ntasks=1` step targeting the service's node, image, active attempt directory mount (`/hpc-compose/job`), mounts, environment, and working directory, guarding against local spec drift (`--allow-drift` overrides). With `--remote`, it allocates an interactive PTY (`ssh -t`, `RemoteCommand=none`) over the active ControlMaster socket. Because it is a sibling Slurm step rather than `docker exec`, it prints an explicit notice to stderr and does not attach to the running service's process namespace.

## Related Docs

- [Operate a Real Cluster Run](runbook.md)
- [Troubleshoot a Failed Run](troubleshooting.md)
- [Manage the Cache and Clean Up](cache-management.md)
- [Artifacts and Resume](artifacts-and-resume.md)
