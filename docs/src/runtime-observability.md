# Monitor a Run

For a first look at a running job, [watch services and logs](watch.md).
To investigate a change in performance, [compare two runs](compare-runs.md).
This reference explains the displays, shortcuts and measurements in the
[development build](installation.md#match-the-manual-to-your-version).

## Common Commands

Use the project folder from submission. The CLI finds the tracked job in
`.hpc-compose/jobs/<job-id>.json` next to the compose file. Logs and state
live in `<runtime-root>/<job-id>/`. The runtime root defaults to
`<submit-dir>/.hpc-compose` and can be set with `x-slurm.runtime_root`.

| What do you need? | Command | Useful options |
| --- | --- | --- |
| Scheduler state, paths and failure policy | `hpc-compose status -f compose.yaml` | [`--verify`](#status-verification) checks for conflicting evidence. |
| Readiness, exit codes and restarts by service | `hpc-compose ps -f compose.yaml` | `--job-id 12345` selects a specific job. |
| A [live terminal view](#watch-ui) | `hpc-compose watch -f compose.yaml` | `--hold-on-exit always` keeps the final screen open. |
| [Log lines](#logs) | `hpc-compose logs -f compose.yaml` | `--follow` streams new output. `--grep 'error\|oom' --since 30m` narrows the search. |
| [Metrics](#metrics) and step statistics | `hpc-compose stats -f compose.yaml` | `--accounting` adds Slurm accounting data. |
| [Changes between jobs](#diffing-runs) | `hpc-compose diff 12345 12346 -f compose.yaml` | Replace both IDs with yours. |

For automation, use `--format json` on non-streaming commands.
`stats` also supports `--format csv` and `--format jsonl`.

## Status Verification

`hpc-compose status --verify` keeps the normal status view and adds a read-only reconciliation pass. It cross-checks the tracked submission record, scheduler status, latest runtime `state.json`, checkpoint history, batch and service logs, and artifact manifest location. The goal is to flag contradictions such as "accounting says the job failed, but local runtime state still looks running" or "artifact export was configured, but no teardown manifest exists for a terminal job".

Verification findings are diagnostic only. The command does not remove tracked records, rewrite latest pointers, cancel jobs, export artifacts, or clean runtime directories. Suggested fixes are printed as explicit follow-up commands so the user can decide whether to run `debug`, `logs`, `artifacts`, `down`, `clean`, or `clean --deep`.

<a name="watch-ui"></a>

## Watch screen and controls

[Follow a service and its logs](watch.md) or go straight to the
[keyboard shortcuts](#keyboard-shortcuts). Press `q` to leave a normal
session. The job continues. In `dev --tui`, check the footer first
because quitting can stop the development job.

### Choose a view

- **Interactive terminal.** `watch` and the default `up` follow mode open a
  live view. `run` streams lines by default. Add `--watch-mode tui` to
  request the interactive view or use `--hold-on-exit` to select `auto`.
- **Read-only session.** Use `--readonly` to disable restart and stop
  controls. Use `--glyphs ascii` for a terminal with limited character support.
- **SSH.** `watch --remote` defaults to lines. With `--watch-mode tui`, SSH
  allocates an interactive terminal (`ssh -t`). Local `-f` overlays,
  `--profile`, `--glyphs` and `NO_COLOR` still apply.
- **Archive.** [Replay recorded data](#offline-archive-replay---archive-root)
  using `--archive-root` and `--offline`.

### Check how current the data is

The header identifies the spec, job and scheduler state. Elapsed time
starts when the job starts, using the scheduler time or the supervisor’s
recorded start. A live job with no known limit shows `WALL limit unknown`.

| Badge | Meaning |
| --- | --- |
| `● LIVE` | State is current. If metrics are older than two sampling intervals, Watch shows both ages and labels the gauges with the last observation time. |
| `○ DELAYED` | A probe or read failed. The view shows the last good state, its age and the error. |
| `■ FINAL` | The job ended. The summary describes the run as a whole. |
| `▶ ARCHIVE` | Watch is replaying recorded files. |

ASCII terminals use `*`, `o`, `#` and `>` for these badges. Watch shows
the error once in the attention row or footer, even if it reads
`state.json` in the middle of an update. Restart and stop controls are
disabled while the state is unreadable.

### Read the services table

For a queued job, the log area shows the pending reason, estimated start
when available and time waited. Once services start, the table shows
state, dependencies, readiness, node, uptime, restarts and exit code.

| Display | How to read it |
| --- | --- |
| `[Services]` | Brackets identify the focused pane, including on terminals without color. |
| `db ═▶` in **NEEDS** | The selected service depends on `db`. In the graph, `═▶ api` under **UNLOCKS** points to the service that can start next. |
| `WAIT` | Details name the dependency that must start or become ready. |
| `-` in **READY** | No readiness check is configured. An ended service keeps the probe name and shows `ready  - (ended)` in its details. |
| `NOTRUN` | After a failure, there’s no evidence this service started. The attention row counts it and the graph shows an empty track. The phase strip marks the failed phase with `✗`. |

Without `--service`, Watch selects the first failing service, then the
first running service with a failing probe, then the first service.
By default a failure keeps the final screen open for diagnosis.

<details>
<summary>How the layout adapts to a small terminal</summary>

At 90 columns or more, the service table, selected details and per-node
GPU bars sit beside the logs. The log pane keeps at least 60 columns or
half the screen when space allows. Narrower terminals stack the panes.
Long service names shrink in the middle to preserve distinguishing
suffixes, down to 12 cells if still distinct, before Watch drops **NODE**
and **UP**. Node names keep up to 14 cells from the end, for example
`…cn[0214-0215]`.

The list scrolls with the selection. `(+N more)` counts hidden entries.
Below 20×7 the view shows the space it needs and the effect of `q`. Use
line mode or `logs --lines 200` for more context on a small screen.

</details>

### Read the telemetry panel

The header shows GPU, VRAM, power, CPU and RSS when available. Check the
attention row for gaps, warnings and probe failures. The phase strip uses
`x-slurm.phases` or the default sequence of `queue`, `boot_to_ready`,
`active_run` and `teardown`. Charts appear automatically at 100×30 or
larger, with gaps hatched.

A finished or archived run shows the same numbers as the [HTML report](#n-way-comparison-matrix--offline-htmlsvg-reports), because both read one shared derivation of the run's telemetry. The attention row becomes a summary line, the gauges show the run mean and peak, the totals carry their evidence class, and the walltime gauge shows the limit rather than the time taken:

```text
WALL limit 2h │ GPU ████░░░░ mean 52% · peak 95% │ CPU mean 36% · peak 53% │ ENERGY ≥1.52 kWh │ IDLE ≥2.5 GPU-h
✓ COMPLETED · 55m 09s · telemetry uptime 97% · largest gap 1m 30s · 1m 53s unobserved · nodes 2/2
PHASE ▲ stage_weights 16m 49s / 5m (warn after 15m) ▸ ✓ train 38m / 40m
```

The telemetry panel's statistics column then reads `mean · p95 · peak`; while the job runs it reads `now · p95 · peak`. In the whole-run window of a live job, p95 and peak come from every sampler tick so far, not from the chart's merged columns, so they do not change when the chart compacts its history; past about 260,000 ticks per series the percentile reads every other tick and the header shows `p95≈`. A phase that ran longer than its `warn_after_seconds` is marked `▲` and names the threshold (`(warn after 15m)`). Idle GPU time is stated in GPU-hours or GPU-minutes (`2.5 GPU-h`).

While the job runs, the telemetry comes from the sampler files at the metrics cadence (every 5 seconds by default), independent of the 30-second minimum between `sstat` queries. The header gauges, the per-node GPU rows, and the panel's `now` column all read the newest sampler tick in which every node reported, so they agree with each other. When only some nodes reported in that tick, the view keeps the last stats refresh, whose totals are lower bounds (`≥`). `t` cycles the charts through the whole run, the last 15 minutes, and the last 5 minutes; the panel title names the window and the time one column covers (`Telemetry · last 5 min · 3s per column`), and a notice confirms the change (`telemetry window: last 5 min`).

When part of the allocation goes unobserved, the panel hatches stretches nobody observed (`╱ not observed`) and gives stretches in which only some nodes reported their own pattern (`▒ partial`); the legend sits in the panel title. Fleet sums that a partial tick cannot support show as `—`, header power becomes a lower bound (`≥277/1600W`), and a node without samples is listed as `╱ no samples` under "GPU per node". A job whose spec requests no GPUs, and which has no GPU reading, shows only a CPU % row: no GPU, VRAM, or power gauges and no per-node GPU rows.

`v` opens a quality overlay (it scrolls with `j`/`k`, `PgUp`/`PgDn`, `g`/`G` when it is taller than the screen): telemetry uptime, the largest gap, unobserved time and node count; how densely the run was sampled and what one chart column covers (`sampled every 5s (645 samples) · charts: 44s per column (whole run)`); the partial stretches; the evidence class of the GPU energy and idle GPU totals; each collector's status with its reason; heuristic pattern findings with their time range; and what the sampling interval cannot resolve (`read at 5s resolution: dips shorter than 10s do not show`).

`watch` exits promptly when its terminal goes away: on a hangup of the terminal or on SIGHUP it ends with status 129, on SIGTERM with status 143, after restoring the terminal where it still can. A dropped SSH session therefore no longer leaves a `watch` process behind.

### Keyboard shortcuts

Press `?` for the actions available in the active view. The table covers
the development build. In 0.2.4, for instance, `Tab` selects the next
service and `y` copies a logs command.

| Key | Action |
| --- | --- |
| `Tab` | Switch focus between the services table and the log pane. |
| `j` / `Down`, `k` / `Up` | Select the next or previous service; with the log pane focused, scroll the log one line. |
| `1`–`9` | Jump directly to visible service 1 through 9. |
| `g` / `G` | Jump to the first or last service; with the log pane focused, to the oldest or newest log line. |
| `Enter` | Open a detail panel for the selected service (placement, ntasks, nodelist, restart policy, timings, assertions); `Esc` or `Enter` closes it. |
| `/` | Filter services by name as you type; `Enter` keeps the filter and `Esc` restores the previous one. With the log pane focused, `/` finds in logs instead. The selection stays on the service you chose: a filter that hides it, a re-sort, or a refresh does not move it to another service, and clearing the filter returns to it. |
| `f` | Find within log content as you type; the view jumps to the newest match, matching lines get a `/` marker, and the log header counts them. |
| `n` / `N` | Jump to the previous (older) or next (newer) match, wrapping around. |
| `e` / `E` | Jump to the previous or next error line (`error`, `fatal`, `panic`, `traceback`). |
| `Space` / `p` | Pause or resume log following. While paused the header shows `+N new` for lines that arrived meanwhile. |
| `P` | Cycle the phase strip and telemetry panel (`auto` / `on` / `off`). On `auto` the panel needs at least 100×30; forced `on`, 60×20. Between the two (80×24, for example) `auto` shows one condensed row instead, so the log keeps the room: `TELEMETRY  GPU p95 90% │ CPU p95 40% │ 2/2 · telemetry uptime 95%`, marked as a warning when coverage is incomplete, with `P graphs` on the right. |
| `t` | Cycle the telemetry charts through the whole run, the last 15 minutes, and the last 5 minutes. |
| `PgUp` / `PgDn` | Scroll the log pane by one visible page. |
| `Home` / `End` | Jump to the oldest buffered line, or return to live follow. A paused log keeps the line at the top of the pane while a detail view, the graph or an overlay covers it, when the terminal is resized, and when `w` rewraps it; a cursor line stays on screen. |
| `a` | Toggle between the selected service log and all tracked service logs merged. The recent lines loaded when the view opens are grouped per service; a marker line separates them from the lines that follow as each poll read them, service by service. The log title says so (`arrival order, not time-sorted`, or `not time-sorted` in a narrow pane): adjacent lines from different services are not ordered by time. Each line carries a distinct service label (long names keep both ends, `[distr…n-worker-a]`), and `y y` copies a merged line with its label. |
| `w` | Toggle wrapping of long log lines (otherwise they are cut and marked with `›`, and the log title shows `w wrap`). |
| `z` | Zoom the focused pane to the full screen; the zoomed log drops the severity marker column so copied text is clean. |
| `o` | Cycle service ordering between spec order and triage (failed, then failing readiness probes, first). |
| `v` | Toggle the quality overlay (telemetry uptime, gaps, partial stretches, collector status, and heuristic pattern findings). |
| `D` / `F` | Toggle the service dependency graph, or the files drawer (logs, artifacts grouped by bundle, telemetry, and the script). Every listed file has a row and the drawer scrolls; files the inventory counted without listing them show as `+N not listed by the inventory`. The graph always shows every service and says `full topology` while the service list is filtered; it scrolls to keep the selected service in view. |
| `<` / `>` / `J` | Switch to the previous or next tracked job, or pick one from the list of recent jobs. The picker's title says how many it lists (`Recent jobs · 12 of 23`); the other jobs' states are read from their state files, so each says how old that reading is (`running   as of 3m ago`, or `3m ago` in a narrow picker), and jobs from different projects or cluster profiles show where they ran (`project@profile`); the same job ID in two projects or profiles stays two entries. With two or more tracked jobs and at least 14 rows, a jobs strip under the header lists the recent ones and counts those that do not fit (`‹ N earlier`). After a switch, the exit text says which job the log tail and `next command` belong to (`Last viewed: job 82003`, `next command (job 82003): …`) and that the exit status refers to the job the watch was started on (`Originally invoked: job 82001`). |
| `r` | Open a `y`-only confirmation modal to request a live restart of the selected service (via `<job>/control/restart/`; disabled under `--readonly` and `--archive-root`). |
| `c` | Open a `y`-only confirmation modal to request a graceful stop (`SIGTERM` → artifacts → stage-out, keeping tracked metadata; never calls `scancel`; disabled under `--readonly` and `--archive-root`). |
| `R` | Refresh scheduler state now instead of waiting for the next poll. |
| `d` / `l` / `s` / `x` / `X` | Show the exact `debug`, `logs`, `stats`, `jobs export`, or `shell --service` command in the footer (preserving `-f` overlays, `--profile`, and `--remote`) and send it to the clipboard (OSC 52; printed on exit as fallback). An archive replay has no `X`. |
| `y` | Open the copy menu, then press one key: `l`, `a`, `p`, `s`, `d`, or `h` copies a ready-to-run `logs`, `artifacts`, `pull`, `stats`, `debug`, or `shell` command for the selected service, and `y` copies a log line, named in the menu for what it is: the `cursor line`, the `last line on screen` while paused, or the `latest line` (OSC 52; also printed on exit). An archive replay lists only the rows that work offline, as its footer and help do. `Esc` closes the menu without a notice. |
| `L` | Open the selected service log in `$PAGER` (default `less -R +G`); quitting the pager returns to the live view. |
| `m` | Toggle mouse capture: on, the wheel scrolls the log pane three lines per step; off, the terminal's own text selection works. |
| `Ctrl-L` | Redraw the whole screen. |
| `?` | Toggle the keybinding overlay; it lists only the keys that work in the current mode, spells out the table's `RST` and `EXT` columns (restarts used out of the maximum, last exit code), and scrolls when taller than the screen. While help, the quality overlay or the files drawer is open, the movement keys scroll it and never move the service selection or the log. |
| `Esc` | Close the help or detail overlay, then clear the search or filter, then leave zoom. |
| `q` / `Ctrl-C` | Leave the watch view without cancelling the job (the footer says `q detach (job keeps running)`). In `dev --tui`, `q` stops the dev job unless `--keep-running` is set, and the footer says `q stop & quit`; below 20×7 the view still says `q stops job`, and a screen too narrow to say so holds `q` back until it is enlarged (`Ctrl-C` always leaves). |

### Restart and stop confirmation

In the development build, `r` and `c` display the service, job and cluster
profile when set. Check the complete target. Only `y` confirms. Use
`n` or `Esc` to dismiss the prompt. `Enter` has no effect.

The controls are unavailable below 20×7, when state is unreadable or
after the job ends. If resizing hides any part of a prompt, Watch
dismisses it and sends no request. A key after a resize answers the
prompt currently visible. Watch rechecks job and service state immediately
before writing a request.

### Log markers and history

Each log row carries a marker column: `E` for lines mentioning `error`/`fatal`/`panic`/`traceback`, `W` for `warn`/`warning` (colored subject to the active color policy). Logs keep their own ANSI colors, but other terminal control sequences (cursor movement, screen clears, clipboard writes) are removed. Progress bars that redraw with carriage returns, such as `tqdm` and PyTorch, show their latest state live, before the line ends with a newline. Each view keeps the newest 2000 lines; `L` opens the full file. Following survives log rotation: when another file replaces the log (an atomic rename, even one of the same size), or the log is truncated or rewritten in place, the pane marks the point (`--- log file replaced; following the new file from its start ---`) and reads the new content from its start instead of skipping it. Opening a detail view, the graph or an overlay keeps a paused log position. In an archive replay the log title reads `END OF RECORDED LOG` instead of `FOLLOW`, and a log missing from the bundle reads `no log for <service> in this bundle` instead of promising output.

Use `--hold-on-exit never|failure|always` on `up` or `watch` to control whether the final TUI stays open after a terminal scheduler state. After the view closes, the last 20 log lines of the selected (or failing) service are printed to the terminal so they are not lost with the alternate screen.

The `r` restart action writes a request under `<job>/control/restart/` consumed by the in-allocation Slurm batch supervisor or the local supervisor — the same protocol used by `hpc-compose restart` and `hpc-compose dev` file-watch reloads. Run `hpc-compose dev --tui` to get this live view during a dev session: file-watching keeps reloading changed services in the background while the watch UI (including `r` for an on-demand restart) runs in the foreground. Without `--tui`, `dev` keeps its line-oriented output, which is friendlier for CI and logs: service output streams with `[service]` prefixes, and each reload names the changed files and the services it restarts (for example `dev reload: changed src/app.py -> restarting api, worker`). The watcher ignores `.hpc-compose`, the cache directory, version-control directories such as `.git`, `target`, and dependency and tool-cache directories such as `node_modules`, `.venv`, and `__pycache__`.

### Refresh intervals and settings

Watch repaints only changed rows in one synchronized terminal update.

- Log files refresh every 250 ms and runtime state every second.
- Slurm polling runs every 5 seconds for a running job, every 15 seconds
  for a pending job and every 30 seconds after two minutes in the queue.
  It stops once a terminal state is confirmed.
- Telemetry follows the metrics interval. Without sampler step data,
  Watch waits at least 30 seconds between `sstat` requests.

Use the following variables to adjust the view.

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

## Logs

To follow a service in a terminal, [open Watch](watch.md#3-follow-the-logs).
For a job that produced no output, [find the job and its logs](troubleshooting.md#first-triage).
The CLI stores one log per service.

```text
<runtime-root>/<job-id>/logs/<service>.log
```

Unless `x-slurm.output` is set, real submissions also write the top-level batch log under `<runtime-root>/logs/hpc-compose-<job-id>.out`. Check the batch log first when a job fails before any service log appears.

Service names containing non-alphanumeric characters are encoded in log filenames. Prefer `[a-zA-Z0-9_-]` in service names for readability.

Each service log is bracketed by timestamped lifecycle markers so a run does not look stuck before it produces output. A `[hpc-compose] <ts> service <name>: container starting via srun …` line is written just before the container launch (which is where srun scheduling and the first-use image extract happen), and a `[hpc-compose] <ts> service <name>: command exited rc=<code>` line is written when the command finishes. The gap between the start marker and the command's own first line is the container-launch time, not a hang. With `runtime.backend: host` no container is started, so the start marker reads `command starting via srun`.

Use `--grep <pattern>` to print only matching raw log lines across selected service logs. Use `--since <duration>` for coarse time-bounded initial output, for example `30s`, `15m`, `2h`, `1d`, or `1h30m`. Because service logs do not include line timestamps, `--since` filters by each log file's modification time rather than by individual line time. Follow mode still starts from the current end of each selected log and applies `--grep` to appended lines. Use `logs --tmux` (with optional `--service`, `--session`, `--no-attach`, and `--tmux-bin`) to open a local multi-pane `tmux` dashboard tailing the tracked service logs. Each pane's border shows its service and job, for example `api (job 12345)`. A window holds at most six panes; more services open further windows named `logs-2`, `logs-3`, and so on, so every pane stays readable. If a pane cannot be opened, the partly built session is closed again. Inside an existing tmux client the dashboard is opened with `switch-client` instead of a nested attach. Sessions are addressed with exact `=NAME` targets, so `hpc-compose-1` never matches `hpc-compose-12`.

hpc-compose marks each dashboard session it opens. When the session name is already taken, the command reuses that session only if hpc-compose opened it for the same job, services, and `--lines`, and every pane is still open. Otherwise it stops with an explanation and leaves the session untouched. For its own dashboards it names the attach and kill commands; for any other session it only suggests a free name such as `--session NAME-2`. With `--no-attach`, the command prints the attach, detach, and kill commands for the dashboard it opened or reused.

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

Each GPU and CPU sampler tick also appends a per-interval coverage record to `coverage.jsonl` (`ts`, `collector`, `scope`, `expected_nodes`, `observed_nodes`, `degraded`, `reason`). In `meta.json`, `coverage.degraded` is sticky across the run (`coverage.degraded_ticks` counts degraded ticks and preserves the first degraded reason) so a transient multi-node fanout failure cannot be hidden by a later healthy tick. Next to that sticky `degraded` flag, the collector coverage in `stats`, `status`, and `debug` JSON carries `currently_degraded`: whether any of the collector's last three ticks missed part of the allocation. The text output names the difference. A gap the collector has recovered from reads `TELEMETRY GAPS: GPU telemetry was interrupted earlier (2/2 nodes reporting)`; one that persists reads `TELEMETRY DEGRADED`, for example `TELEMETRY DEGRADED: GPU covers only part of the allocation (1/2)`. Only a running job whose latest ticks are incomplete gets the attention reason `coverage_degraded`. A gap that has recovered, and any gap of a finished job, is the informational reason `coverage_interrupted_earlier`, so a finished job with an earlier gap still reads `completed`.

Pass `--summary` to `hpc-compose stats` to compute a deterministic, timestamp-delta-integrated `RunTelemetrySummary` (`observed_seconds`, `uncovered_seconds`, `coverage_ratio`, `allocation_evidence`, time-weighted CPU/GPU utilization `min`/`mean`/`p95`/`max`, `peak_gpu_memory_mib`, `idle_gpu_seconds`, `gpu_energy_joules`, `queue_wait_seconds`, `time_to_ready_seconds`, `wall_seconds`) together with the parsed `host.json` facts. The text form states the totals with their evidence class:

```text
Summary:
  queue wait:        44s
  time to ready:     16m 59s
  wall time:         55m 09s
  telemetry uptime:  97.0% (53m 18s observed, 1m 53s not observed)
  unobserved tail:   2s (after sampler stop)
  cpu util:          min 0.0%  mean 36.4%  p95 52.3%  max 53.0% (1326 samples)
  gpu util:          min 0.1%  mean 51.8%  p95 91.1%  max 95.2% (645 samples)
  peak gpu mem:      63173 MiB
  idle gpu:          ≥ 2.5 GPU-h (lower bound, telemetry uptime 97.0%; <= 5.0%, observed_gpu_intervals (util <= 5%, per-device time-weighted across 8 GPU(s) and 5104 intervals))
  gpu energy:        ≥ 5483713.75 J (lower bound, telemetry uptime 97.0%; 1523.2538 Wh, mean 214.9 W)
```

**Telemetry uptime** is the share of the run the sampler observed, counted in node-time, so a stretch in which one of two nodes reported counts half (`coverage_ratio`, from `observed_seconds` and `uncovered_seconds`). A reading speaks for one sampler interval: when the next reading of the same collector or device arrives more than two intervals later, because the sampler stalled, only the first interval is credited and the rest of the stretch counts as not observed. The same rule decides telemetry uptime, GPU energy, idle GPU time, and the per-phase rows; energy and idle time are not interpolated across a stall. `allocation_evidence` says how far the allocation-wide totals (GPU energy and idle GPU time) are supported:

| `allocation_evidence` | Meaning | How totals are shown |
| --- | --- | --- |
| `complete` | Every expected node was observed for the whole run. | The value itself. |
| `lower_bound` | Every expected node was observed, but some stretches are missing (incomplete ticks or a stalled sampler). | `≥ …` with `lower bound, telemetry uptime …`. |
| `partial_node_scope` | The telemetry never covered the whole allocation. | `not stated (allocation only partly observed; …)` in text, `—` in the reports. |

Comparison reports apply the default 95% inclusion threshold to the unrounded coverage ratio. A run with 94.6% coverage fails that check. A run with 99.8% coverage can pass it while its totals remain lower bounds. Plots reduce long traces for display after computing peaks and totals from the original observations. Continuous buckets stay connected across the wider display intervals, and genuine sampling gaps remain visible.

In `stats --accounting`, `allocated_cpu_hours` measures allocated capacity. `total_cpu_hours` uses Slurm's `TotalCPU` and stays unknown if a required accounting row lacks that measurement. For example, eight allocated CPUs for one minute give 480 allocated CPU-seconds even if the program consumed only 60. A step without a reported GPU count keeps an unknown count even when the job has GPUs.

The run summary, phase rows, finished `watch` view and reports read the same GPU, CPU and coverage histories. Each malformed row, including invalid UTF-8 or a truncated final row, adds one to `skipped_jsonl_lines`. Valid rows on either side still count. With `--window`, `parsed_jsonl_lines` counts valid rows inside the requested interval. Integration retains the neighboring samples needed to measure intervals that cross either edge. The run summary and its phase rows use the same coverage collector for that window.

For offline archive inspection, status and statistics use the recorded end of the job or, for an unfinished capture, the latest available evidence. Moving an archive or reading it later does not add wall time to that observation.

Scheduler times that `status`, `stats`, `debug`, and `jobs list` take from `squeue`, `sacct`, and `sstat` are UTC and end in `Z`: hpc-compose runs those tools with `TZ=UTC` and `SLURM_TIME_FORMAT=%Y-%m-%dT%H:%M:%SZ`, whatever zone the login node uses, so they line up with the UTC sampler timestamps.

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

The classifier reads a sustained history window, not just the latest sample. It waits until the scheduler reports `RUNNING`, the grace period has elapsed, and enough sampler timestamps cover the configured `window_seconds`. An idle warning needs telemetry from every allocated node on every tick from the oldest sample in that window onwards: an interruption that ended before the window started does not hold the warning back, while a gap inside the window turns it into an `unavailable` observation that says the partial telemetry cannot support an allocation-wide idle classification.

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
- the cgroup layout is unrecognized (non-cgroup `proctrack` plugins, or Slurm `26.05+` default SLUID cgroup paths without `CgroupJobIdPaths=yes` in `cgroup.conf`) or `squeue` was unavailable while the job ran;
- the process belongs to a non-service step (the sampler's own multi-node fanout steps fall through to null by design);
- the job ran under **MIG** — attribution on MIG-partitioned devices is out of scope and reports `null`;
- the run predates this feature, or the PID exited between the `nvidia-smi` query and the `/proc/<pid>` probe.

`rank` and `local_rank` are filled from the captured `SLURM_PROCID`/`SLURM_LOCALID` only for services with distributed placement, where a Slurm task rank is meaningful; other services keep them `null`.

Per-backend reliability: enroot/pyxis, apptainer/singularity, and host services all run inside their step's cgroup with host-visible PIDs, so attribution behaves the same for all of them. Locally launched (non-Slurm) jobs have no steps and always report `null`.

### Energy, AMD ROCm, MIG, and Telemetry Notes

- **GPU energy integration, AMD ROCm & NVIDIA MIG:** `stats --summary` integrates per-GPU power into trapezoidal energy (`gpu_energy_joules`, `gpu_energy_wh`, `gpu_power_mean_w`, `gpu_energy_basis`), subtracting `coverage.jsonl` outages and counting board power once per physical GPU: MIG slice rows (`device_kind: "mig"` in `gpu.jsonl`) are skipped, because the board row already carries the wattage (`diff --jobs` emits `gpu_energy_j` / `gpu_energy_wh`). When the sampler stalls and the next sample arrives more than two intervals later, the earlier sample counts for one interval at its own power and the rest of the stretch is left out; the total is then not interpolated across the stall and `gpu_energy_basis` names `outage_excluded`, for example `trapezoidal_power_draw_w_covered (1 physical GPU(s), 5 intervals, outage_excluded)`. Telemetry uptime, idle GPU time, `allocation_evidence`, and the per-phase rows use the same rule, so a run with sampler stalls reports lower energy, idle time, and uptime than a straight trapezoid over the stall would. AMD GPUs use `amd-smi` (`rocm-smi` fallback) into the same `gpu.jsonl` schema. Periodic ticks run under `timeout` so wedged NVML/ROCm or `srun` calls record `"sampler_timeout"` in `coverage.jsonl` instead of hanging.
- **`sstat`-derived GPU utilization and memory require cluster `acct_gather` NVML.** The `slurm.jsonl` collector exposes whatever `sstat` reports, but live per-step GPU accounting depends on the cluster having the NVML `acct_gather` plugin enabled, which is rarely present. The GPU numbers you can rely on come from the `nvidia-smi` / `amd-smi` / `rocm-smi` collector (`gpu.jsonl`), not from `sstat`.
- **A final sample is flushed at job end.** When the sampler stops during `cleanup()`, it takes one extra synchronous sample before tearing down the periodic loop, so the window between the last interval tick and job teardown is captured. The final sample is time-bounded so a hung `nvidia-smi`/`amd-smi` or `sstat` cannot delay cleanup.
- **Multi-node GPU fanout degrades to batch-node sampling.** On a multi-node allocation the sampler fans out to every node through `srun`. If that `srun` fails for a tick, the sampler falls back to sampling the batch node's own GPUs and records a degraded note on the GPU collector rather than dropping the whole tick.

Add `--accounting` to `stats` when you need post-run `sacct` rollups for reporting. The accounting summary includes allocated CPU-hours, total CPU-hours when available, allocated GPU-hours, allocation-based memory byte-seconds, and observed maximum RSS. Memory byte-seconds are labeled as allocation-based because Slurm's standard accounting fields do not reliably provide true per-line memory-seconds across all clusters.

### Semantic Phase Attribution (`stats --by-phase` & `diff --jobs --by-phase`)

Use `--by-phase` to see the duration, telemetry uptime and GPU and CPU
utilization for each phase. Check `declared_idle_gpu_seconds` and
`undeclared_idle_gpu_seconds` for idle time. The CLI integrates power
with the trapezoidal rule, clipping intervals at phase boundaries to
compute `gpu_energy_wh`.

For a single job, `stats` supports text, JSON, CSV and JSONL.

```bash
hpc-compose stats --by-phase --job-id 12345
```

For a comparison, replace both job IDs with your own.

```bash
hpc-compose diff --jobs 12345,12346 --by-phase --format csv
```

To check how the CLI recognizes phases in your service output, replace
`./client.log` with the path to your service log.

```bash
hpc-compose doctor phases --log-file ./client.log
```

The text view of a finished run with declared phases looks like this:

```text
Phases (declared, sampler 5s):
  PHASE           TRACK      DUR  TELEMETRY UPTIME  GPU MEAN    IDLE (DECL/UNDECL)  ENERGY WH  FLAGS
  queue           main       44s        unobserved         -                     -          -  —
  stage_weights   main   16m 49s              100%      0.6%   2.2 GPU-h / 0 GPU-s   132.3374  overrun
  train           main       38m               95%     74.3%  0 GPU-s / 12 GPU-min  1388.0499  partial_telemetry
  (unattributed)  main       23s               91%      2.3%   0 GPU-s / 3 GPU-min     2.8666  partial_telemetry
  conservation: ok  total_wh=1523.2538  unattributed=23s
```

- **Canonical fallback:** Without `x-slurm.phases`, jobs partition into `queue`, `boot_to_ready`, `active_run`, `teardown`, and `unobserved_tail`.
- **Flags:** `overrun` marks a phase that ran past its `warn_after_seconds`, `partial_telemetry` a phase with any stretch the sampler did not observe, and `sub_interval` a phase shorter than one sampler interval, whose energy is withheld (`— (<5s)`) rather than guessed. The queue has no telemetry and reads `unobserved`.
- **Conservation:** Disjoint `"main"` phases plus `(unattributed)`, withheld sub-interval energy, and partial-telemetry residuals add up to the total duration, idle GPU-seconds, and GPU-Wh; the `conservation:` line says whether they do (`ok`) or leave a `residual`.
- **Live strip:** `watch` shows the active phase with its elapsed time and expected duration, repeat counts (`3/5` or `×2`), phases of other tracks as `[track:name 2m]`, and a phase that ran past its `warn_after_seconds` with `▲` and the threshold (`(warn after 15m)`).

### Application Metrics (`x-slurm.extract` & `$HPC_COMPOSE_APP_METRICS_FILE`)

To plot application-reported series such as training loss, throughput, or evaluation accuracy directly alongside hardware telemetry in offline HTML reports (tagged with `A · app-reported` provenance so they are never confused with hardware-measured NVML/Slurm telemetry), declare read-side log parsers under `x-slurm.extract` or emit JSONL rows to `$HPC_COMPOSE_APP_METRICS_FILE`:

```yaml
x-slurm:
  extract:
    - name: train_loss
      service: trainer
      pattern: 'step=(?P<step>\d+).*loss=(?P<value>[0-9.eE+-]+)'
      direction: lower_is_better
    - name: throughput
      service: trainer
      pattern: '([0-9.]+)\s+tok/s'
      unit: "tok/s"
      direction: higher_is_better
```

- **Time alignment:** Log lines with an ISO-8601 UTC timestamp (or an explicit `(?P<ts>...)` epoch/ISO-8601 capture) and rows written to `$HPC_COMPOSE_APP_METRICS_FILE` (`{"ts": 1765798005.2, "metric": "train_loss", "value": 1.42, "step": 100}`) align directly on the synchronized hardware timeline in `stats --html`. Untimestamped logs stay honestly step-indexed in a separate **Application Metrics** chart instead of fabricating timestamps.
- **Publish-safe bundles:** `hpc-compose jobs export` materializes extracted numeric rows into `app_metrics.jsonl` (pinned by `app_metrics_sha256` in `bundle-receipt.json`) and redacts `extract[*].pattern` in the config snapshot, so extracted curves travel safely even without `--include-logs`.
- **Comparison tables:** `diff --html` automatically adds final values of extracted application metrics to the Runs table.

## Diffing Runs

[Compare two tracked jobs](compare-runs.md) with
`hpc-compose diff <job-id-1> <job-id-2>`. The compact view highlights
changes in outcomes, resources and configuration. Use `--format json`
for the full diff. Older jobs without configuration snapshots still
provide outcome metadata. The CLI flags missing snapshots.

### N-Way Comparison Matrix & Offline HTML/SVG Reports

Start with [Compare runs](compare-runs.md) for a worked example. On the
development build, add `--jobs 12345,12346,12347` to compare several runs.
The matrix lists only fields that differ. Check the `host` and `evidence`
rows for differences in hardware or measurement coverage. Choose
`--format text`, `csv` or `json`. A text matrix can end with these notes.

```text
note: hardware confounder detected across compared runs (host.gpu_driver)
note: incomplete telemetry on job(s) 4252211; treat integrated metrics on degraded runs as lower bounds
note: unequal telemetry uptime across compared runs
```

#### Choose report files

The development build can write a self-contained HTML page and an SVG
figure from the same data. The HTML embeds the MIT-licensed uPlot library
and loads nothing from the network. The SVG is suitable for papers.
Repeated renders of the same data produce identical files.

For one archived job, replace the path and job ID below.
Use `--window <start_unix>..<end_unix>` to restrict the time range.
Add `--include-annotations` only if you want to include local notes from
`annotations.jsonl`. Check the notes for private information first.

```bash
hpc-compose --offline stats --archive-root ./archive \
  --job-id 12345 --html run.html --svg run.svg
```

For multiple jobs, choose the IDs present in your archive and a new filename.
Use `--factor <path>` to select the setting to compare.

```bash
hpc-compose --offline diff --jobs 12345,12346,12347 \
  --archive-root ./archive --html comparison.html
```

To create a new bundle from tracked runs instead, choose an unused output
directory. This writes the run records, a report and RO-Crate metadata.
[Review the contents](artifacts-and-resume.md#provenance-lineage-and-publish-safe-run-bundles)
before sharing them.

```bash
hpc-compose jobs export --jobs 12345,12346 --out ./bundle --report --ro-crate
```

When you request both `--html` and `--svg` in one command, both outputs use one report model and the same dataset digest. A comparison reads each selected run's telemetry once for its matrix and charts. The digest covers the archive dataset, including runs outside the selection.

**Single-run report** (`stats --html`, `jobs export --report`). The header gives the run date, the scheduler state, and a mode pill: `▶ ARCHIVE` for a page rendered from an archive, `■ FINAL` for a finished job, and `◐ SNAPSHOT` for a job that is still running (render again for newer data). Next to it a self-check pill reports whether the page's own recomputation of GPU energy, idle GPU time, GPU utilization, and telemetry uptime from the raw samples equals the `hpc-compose stats` run summary: `✓ Cross-checked`, `✗ browser ≠ Rust integrator: …` with the differing values, or `○ self-check skipped: …` with the reason. Totals carry their evidence class as in `stats --summary` (`≥` for a lower bound, `not stated · allocation only partly observed`). GPUs are named by node and index (`node-01 · GPU 2`), and a MIG-enabled board carries a `MIG` badge in the GPU heatmap. Services without a readiness probe say so, and the log section shows error and warning counts per log with "Warnings and errors" excerpts and their line numbers.

The verdict names failed services and services that never started before any telemetry, for example `Failed after 5m; inference failed (exit 137), benchmark never started; GPUs averaged 60% (time-weighted p95 88%) and used 102 Wh`. A service that never started gets an empty lane and a diagnostic that names the service it waited on. A probed service that never reported ready is marked "never reported ready", the `boot_to_ready` phase is shown as **Startup (never all ready)** and lasts the whole observed run, and no "ready after" time is given. The built-in phases read **Startup**, **Workload** and **Teardown** on the page and in the figure, with their exact names in the tooltips and the table. With no samples at all the page says there was nothing to assess, and with gaps it says "no telemetry anomaly in the observed time" instead of a green "no anomalies".

The tiles state time-weighted statistics (`GPU Compute (time-weighted mean · p95)`); the chart headers state the percentiles of the plotted samples (`samples: p50 · p95 · peak`), so the two p95 values can differ. Power and memory are sums over all GPUs, or over the observed GPUs when the allocation was only partly observed, and phase energy carries the same scope (`≥102 Wh` for a phase with gaps, `102 Wh observed GPUs`). The state track turns to "above idle" only where GPU utilization was read; GPUs that reported only power or memory are drawn as observed. A run without GPU telemetry shows CPU tiles and the CPU chart only.

Under `--window` every time stays in the clock of the whole run: the header reads the job's own span followed by the window (`… · 5m · window +00:50–+02:40 (1m 50s)`), the verdict gives the job's wall time and then "in the window …", and a service that became ready before the window is marked "(before window)".

- **Zoom and shortcuts:** drag across a chart to select a time window and press `z` (or **Zoom to selection**) to zoom in; `0`, Esc, or a double-click on a chart shows the whole run again. `←`/`→` step the cursor, `[`/`]` jump between phases, `g` jumps to the next telemetry gap, and `?` shows or hides the list of shortcuts.
- **Selected window:** the numbers in the drawer for a selected window are the ones `stats --window <start_unix>..<end_unix>` prints for the same window. A window inside a telemetry gap has no statistics: the drawer reads "No telemetry during these 45s" and gives the first reading after it, and `stats --window` reports no GPU utilization for it. "Node-time covered" weights the window by the share of nodes that reported.
- **Events:** the event track always marks failures, watchdog events, phase overruns and the last event; other events share a counted marker where they crowd. The events table can be narrowed to failures, one service or one phase, and a long list shows its first and last 100 events. A `log_offset` with an excerpt in the bundle opens it.
- **Live and archived pages:** a report rendered from a running or just-finished job (`stats --html` without `--archive-root`) is built from a redacted export like `jobs export` makes, so real node names do not appear in it. It includes the logs, but does not list artifacts; it reads "Artifacts are not listed in a live report" and gives the `hpc-compose artifacts --job-id <id>` command instead. Its commands are run from the project directory the job was submitted from. An archive exported without logs offers no "View logs" command and says the logs were left out. Neither kind of page records a temporary or machine path.
- **Annotations** (`--include-annotations`) sit below the recorded measurements under "Annotations · not measurements", grouped as lab notes and generated interpretation with author and UTC time. A value whose source cannot be verified is hidden, and the note says how many.
- **Commands on the page:** a relative `--archive-root` is shown as typed, so the commands run as copied from the directory the report was rendered in; an absolute one is shown as `<archive-root>`, with the note "`<archive-root>` in these commands stands for the directory of this archive."
- **Log excerpts** are read only from files inside the bundle: a service log must lie in the run's log directory and the batch log in the directory its record names, so a crafted bundle cannot make the report quote a file outside it.
- **Paper figure** (`--svg`): a summary sentence, phase bands with their durations (`train · 38m · 1.39 kWh`), panels for services, GPU %, VRAM GiB (with the capacity as a dashed line), power, CPU %, and state, and a caption with the date, the sampling interval, and the telemetry uptime, for example `2026-12-10 · 01:50:18–02:45:27 UTC · 55m 09s · GPU energy and idle GPU time: lower bounds` and `Telemetry uptime 97.0% of node-time · largest gap 1m 30s · 2/2 nodes observed`.

**Comparison report** (`diff --jobs … --html/--svg`). The header names the workload, the UTC date range, every job ID, and `archive sha256` with the first 12 hex digits of the digest of the whole source archive (its tooltip gives the full digest); the `✓ Default set cross-checked` pill says that the page's own recomputation of the runs counted by default equals what `hpc-compose diff` computed. The run matrix shows only the settings that differ, next to the outcome metrics, and scrolls inside its card with the setting names and job IDs kept in view.

- **Which runs count:** by default a run is left out only when its telemetry uptime is below 95 % or unknown, when telemetry observed only part of its nodes, or when the job did not complete, and the page gives the reason per run (`telemetry uptime 83.0 % is below the 95 % needed`). A run with gaps in which every node was observed counts, and its totals are marked `≥` as lower bounds; where such a total is compared, the tiles and the figure call it observed, and the tiles say how much of the run was not observed, so a lower total is not read as a saving.
- **Reference level:** every difference is stated against the lowest factor level with a counted run (by value when every level is a number, otherwise by text), whatever the order of the jobs, so leaving a run out never swaps the two sides. With three or more levels the tiles compare one level, chosen above them, against the reference, and a table lists every level against it.
- **Verdict:** one sentence names what changed, by how much, and either the 95 % confidence interval of the difference (Welch's t-interval, at least 3 counted runs per level) or, with 2 runs, the observed range, plus the number of runs. Percentages are relative to the reference level's mean: percentage-change 95 % CIs scale the Welch absolute-difference bounds by the observed reference mean, ignoring denominator variance of the reference mean (native-unit bounds carry the exact Welch t-interval; metrics that are already percentages report percentage points). An uncontrolled difference between the groups, such as a different GPU model, driver, kernel, Slurm, or runtime version, is named when one exists: the sentence names at most two, hardware and resources first, and counts the rest (`but the GPU model, the GPU count and 54 other recorded fields also differ`), and the page lists them all, grouped by kind, below it. The page also says how many runs to add for an interval (`Too few runs for a 95 % CI: add …`). A `--factor` that cannot split the runs is named with the reason, for example `--factor services.inference.environment.TP_SIZE is not set in job 76014 and has one value in the other runs`. Two verdicts rendered from the example sweep:

  ```text
  TP_SIZE=2 lowers wall time by 25.9 % compared with TP_SIZE=1 (95 % CI −28.1 … −23.7 %; 3 runs per level).
  Wall time is 27.2 % lower with TP_SIZE=2 than with TP_SIZE=1 in these runs (range −31.2 … −24.4 %; 2 vs 3 runs), but the GPU driver also differs between the two groups, so the difference cannot be attributed to TP_SIZE alone.
  ```

- **Measurement quality** counts as an uncontrolled difference only beyond these tolerances: an unobserved tail of at most two sampling intervals or 1 % of the wall time, whichever is larger; telemetry uptimes within 5 percentage points of each other; at most 0.1 % skipped JSONL lines; and at most 5 % of the wall time degraded. An unknown value stays an uncontrolled difference; an unknown tail is never taken as zero.
- **Exploring:** unticking a run recomputes the verdict, the tiles, the per-run panels and the telemetry chart for the remaining runs in the browser, with the same algorithm as `hpc-compose diff` (a test holds the two equal), and marks the page `◐ exploratory selection` with a **Reset to default set** button; choosing another `t = 0 at` alignment for the telemetry chart marks it `◐ exploratory alignment`, which does not change the verdict. Each run's trace ends where the run ended, and a level mean is drawn only where every counted run of the level has a sample. The paper figure always shows the default set: on a page that shows another selection, alignment or metric, the printout leaves the figure out with a note, and **Reproduce** gives the `--jobs` command that recreates the selection (the telemetry view has no command-line option).
- **Paper figure** (`--svg`): the GPU % traces of all runs plus panels for wall time, GPU energy, and GPU utilization, with capped bars for the 95 % interval or dotted bars for an observed range, and the caption "Value axes start at zero only where 0 is marked." The figure is 720 units wide and sized to print 178 mm wide, the text width of a two-column ACM page, where its text is 7.0 to 9.8 pt. The page also carries a one-column figure, 85 mm wide with text of 7.1 to 9.9 pt, which leaves out the telemetry traces; choose the width under the figure in **Print Preview**, then print or use **Export default figure**; both are in the **Print & export** menu.
- **Reproduce:** the commands for this report and the paper figure, the run matrix as JSON (`--format json`: runs, differing fields and phases, without the analysis), and a download of the analysis the page shows. A printout carries every table of **Table View**, with the matrix of every recorded field in blocks of five jobs.

### Offline Archive Replay (`--archive-root`)

Pass `--archive-root <DIR>` to `status`, `ps`, `stats`, `logs`, `events`, `debug`, `watch`, or `diff` (add `--offline` to forbid scheduler contact) to inspect exported bundles read-only on any machine:

```bash
hpc-compose --offline stats --summary --archive-root ./archive --job-id 12345
hpc-compose --offline diff --jobs 12345,12346 --archive-root ./archive --format csv
```

Replay uses the recorded job finish time. If the run had not finished when it was archived, the latest service, state, event or sampler timestamp supplies the observation time. With no such evidence, replay falls back to submission time. This keeps restart windows, watchdog grace periods, status ages and `logs --since` stable when you inspect the same archive on a later date. The log filter compares the archived file's modification time with that observation time.

If one service has finished while another is still running, the report extends the open service and phase to the observation time. Any stretch since the last sample counts as unobserved. The final length of the job's teardown remains unknown. Reports resolve recorded paths under the archive root and skip links that point outside it.

The next command in an archived `debug` summary keeps `--archive-root` and points to recorded logs, metrics or events. If the requested job is missing, it suggests checking the archive's default record with `status --verify`.

### Pre-Submit: What Changed Since a Run

`hpc-compose diff --against-spec [--job-id <ID>]` compares the current effective config (interpolated, profile-merged, secrets `<redacted>`) against a tracked run's config snapshot. It reads only and changes nothing:

```bash
hpc-compose diff --against-spec --job-id 12345 -f compose.yaml
```

Add `--fail-on-change` to exit with a nonzero status on any drift. In
[CI](ci-integration.md), keep submission in a separate, approved step.
An unchanged spec alone doesn’t establish that a job should run again.

## Live Slurm Control & Interactive Inspection

Running allocations poll `<runtime-root>/<job-id>/control/` on shared storage (no daemon or extra port):

- **In-place restart (`restart <service>... | --all` or `watch` `r`):** writes `<job-root>/control/restart/`; supervisor terminates (`SIGTERM` → `teardown_grace_seconds` → `SIGKILL`), relaunches inside the same allocation, and writes `ack-<request-id>` for `restart --wait`.
- **Graceful stop (`cancel --graceful` / `down --graceful`, optional `--timeout <DURATION>`):** writes `<job-root>/control/stop.request`; supervisor runs bounded teardown, flushes final metrics, collects artifacts, and writes `control/stopped`. `cancel --graceful` keeps metadata; `down --graceful` exports artifacts and reaps metadata.
- **Interactive sibling shell (`hpc-compose shell --service <name> [--remote]`):** opens a fresh interactive `srun --jobid=<id> --overlap --pty --nodes=1 --ntasks=1` step targeting the service's node, image, active attempt directory mount (`/hpc-compose/job`), mounts, environment, and working directory, guarding against local spec drift (`--allow-drift` overrides). With `--remote`, it allocates an interactive PTY (`ssh -t`, `RemoteCommand=none`) over the active ControlMaster socket. Because it is a sibling Slurm step rather than `docker exec`, it prints an explicit notice to stderr and does not attach to the running service's process namespace.

## Lifecycle Events, Attention & Zero-Packet 2FA Polling

- **Append-only `events.jsonl` (`hpc-compose events [--since <SEQ>] [--format json]`):** Only the in-allocation supervisor process appends to `<job-root>/events.jsonl` (symlinked to `attempts/<n>/events.jsonl` on resume-enabled jobs). Every line carries a monotonic `seq`, `ts_unix`, `attempt`, `kind` across three canonical namespaces — `job.*` (`job.started`, `job.requeued`, `job.graceful_stop_requested`, `job.complete_on_triggered`, `job.signal_forwarded`, `job.signal_received`, `job.stage_out_failed`, `job.finished`), `service.*` (`service.started`, `service.ready`, `service.readiness_failed`, `service.restart_requested`, `service.backoff`, `service.restarted`, `service.exited`), and `phase.*` (`phase.entered`, `phase.exited`, `phase.overrun`, `phase.too_short`) — plus `log_offset` byte cursors into the service's log file without storing raw log text. `jobs export` pseudonymizes node names, scrubs string fields, and seals `events_sha256` into `bundle-receipt.json` (and excludes non-authoritative local `annotations.jsonl` by default).
- **Orthogonal `attention` and `freshness` contracts:** `status --format json` and `jobs list --with-status --format json` emit two independent summaries under `schema_version: 1`: `attention` (`ok` | `running` | `completed` | `degraded` | `action_required` | `failed`, with priority-sorted `reasons` and chronological `first_failure`) reflects observed job facts only, while `freshness` (`live` | `stale` | `auth_required` | `offline`, with `observed_at_unix`, `state_age_seconds`, and `cursor`) reflects observer transport state only. Expired 2FA or stale transport never upgrades job attention to `failed`, and terminal jobs never go `stale`. A running job with at least 90 % of its walltime used gets a `walltime_imminent` reason that reads `walltime 92% elapsed (5m remaining)` (never 100 % while time remains), `walltime limit of 2h reached`, or, past the limit, `walltime limit of 2h reached 2m ago`; elapsed time counts from `job_started_at_unix`, the scheduler start, else the start the supervisor recorded, never the submission.
- **First service failure.** `status`, `stats`, pairwise `diff` and `diff --jobs` use the earliest recorded service failure in the selected attempt. A successful retry keeps its earlier failure in `first_failure` and can still end the job successfully. For older records without an explicit first failure, a nonzero exit counts unless the supervisor deliberately stopped that service. Its finish time supplies the timestamp. Known timestamps come before missing ones, with ties resolved by service name. The `status` diagnosis and `debug` summary direct you to that service if it is still failing. If it recovered, they select a service that is still failing by its recorded finish time.
- **`jobs list --with-status` briefs:** each entry carries a compact `telemetry` brief and per-service `services` briefs, read from the end of local metrics files. Each poll reads up to 4 MiB per file, including the samples used by the watchdog. A finished job stops reading once it has the newest complete tick and retains earlier samples already in the same read. The telemetry brief holds the latest values (`gpu_util_pct`, `cpu_util_pct`, `power_w`, `vram_used_mib`, `observed_nodes` of `expected_nodes`, `telemetry_uptime_pct` over the ticks read), `gpu_count` (distinct physical GPUs; a MIG-enabled board counts once), `gpu_util_history` and `cpu_util_history` (up to 30 slots, oldest first, each `history_interval_seconds` wide and the newest ending at `history_end_unix`; a `null` slot has no reading and must not be drawn as 0 %), and, for running jobs, up to six `pattern_findings` (`id`, `severity` `info`/`warn`/`critical`, `title`, a `short_summary` of at most 40 characters, `summary`) found in the last `pattern_window_seconds`. A service brief adds `gpu_util_pct` and `gpu_count` only when the sampler measured them for that service, and `waiting_on` for a service of a running job that is not launched yet. All of these fields are additive, so older clients ignore them.
- **Fail-closed 2FA/OTP polling (`remote status|login|logout` & `jobs list --all-profiles --with-status --mux-only`):** `remote status` and `--mux-only` (or `HPC_COMPOSE_REMOTE_MUX_ONLY=1`) run local `ssh -O check` first and inject `-o BatchMode=yes -o ControlMaster=no -o ProxyCommand=false -o ConnectTimeout=5` so expired sessions return structured `reason_kind: "auth_required"` with **zero network packets** to `sshd`.

## Related Docs

- [Watch services and logs](watch.md)
- [Compare runs](compare-runs.md)
- [Export results](export-results.md)
- [Troubleshoot a run](troubleshooting.md)
- [Manage the Cache and Clean Up](cache-management.md)
- [Artifacts and Resume](artifacts-and-resume.md)
