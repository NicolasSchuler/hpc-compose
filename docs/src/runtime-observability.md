# Monitoring and reports

For a quick introduction to watching a running job, start with [Watch services and logs](watch.md). To compare two jobs step by step, start with [Compare runs](compare-runs.md). This reference covers all monitoring screens, keyboard shortcuts, logs, metrics, and offline reports.

> **Looking for statistical formulas, cgroup GPU attribution, or sampler internals?** See [Telemetry methodology](telemetry-methodology.md). For `events.jsonl` and `attention`/`freshness` JSON schemas, see [JSON output](json-output-stability.md#lifecycle-events-attention-and-2fa-polling).

## Common commands

Run these commands from the project folder where you submitted the job. Tracked jobs are recorded in `.hpc-compose/jobs/<job-id>.json`, and logs/state live in `<runtime-root>/<job-id>/` (default `<submit-dir>/.hpc-compose`, configurable via `slurm.runtime_root`).

| What you need | Command | Useful options |
| --- | --- | --- |
| Scheduler state, paths, and failure policy | `hpc-compose status -f compose.yaml` | [`--verify`](#status-verification) checks for conflicting records. |
| Per-service readiness, exit codes, and restarts | `hpc-compose ps -f compose.yaml` | `--job-id 12345` targets a specific job. |
| [Live terminal view](#watch-ui) | `hpc-compose watch -f compose.yaml` | `--hold-on-exit always` keeps the final screen open; `--watch-mode line` prints plain text. |
| [Service logs](#logs) | `hpc-compose logs -f compose.yaml` | `--follow` streams new lines; `--grep 'error\|oom' --since 30m` filters output. |
| [Metrics](#metrics) and step statistics | `hpc-compose stats -f compose.yaml` | `-v` adds the host, collectors, samples, and Slurm steps; `--by-phase` breaks down phases; `--accounting` adds `sacct` data. |
| [Compare runs](#diffing-runs) | `hpc-compose diff 12345 12346 -f compose.yaml` | `--jobs a,b,c` builds a matrix; `--html report.html` saves an interactive report. |
| Structured lifecycle events | `hpc-compose events -f compose.yaml` | `--since`, `--service`, `--kind`, `--attempt`, `--limit`. |

For scripts and automation, pass `--format json` on non-streaming commands (`stats` also supports `--format csv` and `--format jsonl`).

## Status verification

`hpc-compose status --verify` adds a read-only consistency check to `status`. It cross-checks the tracked job record, Slurm scheduler status, runtime `state.json`, checkpoint history, logs, and artifact manifest to flag contradictions — for example, Slurm reporting `FAILED` while local state still shows `RUNNING`, or a finished job missing its expected artifact manifest.

Verification never modifies or deletes files; it prints explicit suggested next commands (`debug`, `logs`, `artifacts`, `down`, `clean`) so you decide what to run.

<a name="watch-ui"></a>

## Watch screen and controls

Press `q` to detach from `watch` — your Slurm job keeps running. *(In `dev --tui`, check the footer: `q` stops the local dev job unless `--keep-running` was passed.)*

### View modes

- **Interactive TUI (default on a terminal):** Used by `watch` and `up`. (`run` defaults to line mode so short output stays in scrollback; pass `--watch-mode tui` to override.)
- **Plain line mode (`--watch-mode line`):** Best for CI logs, screen readers, slow terminals, or recording output without alternate-screen redraws.
- **Read-only & ASCII:** Pass `--readonly` to disable restart/cancel shortcuts, and `--glyphs ascii` on terminals without Unicode box-drawing support.
- **Over SSH (`--remote`):** `watch --remote` defaults to line mode; pass `--watch-mode tui` to open the full TUI over an SSH terminal (`ssh -t`).
- **Offline replay:** Pass `--offline --archive-root <DIR>` to inspect an exported run bundle without Slurm (add `--replay` for DVR-style playback, or `--export-cast <FILE.cast>` to export an asciinema screencast).

### Freshness badges

| Badge (ASCII) | Meaning |
| --- | --- |
| `● LIVE` (`*`) | State is current. If metrics are older than two intervals, gauges show the age of the last reading. |
| `○ DELAYED` (`o`) | A scheduler or file read failed; shows the last known state, its age, and the error. |
| `■ FINAL` (`#`) | The job finished; header gauges switch from live `now` values to whole-run means and peaks. |
| `▶ ARCHIVE` (`>`) | Replaying an exported archive offline. |

### Services table & telemetry panel

While a job is `PENDING`, the header shows how long it has waited, the queue reason and the estimated start time (when Slurm supplies one), and the log pane lists the resources the job asked for. A service that becomes ready lights up for two seconds (not with `NO_COLOR`). Once `RUNNING`, the services table shows state, dependencies (`db ═▶` under **NEEDS**), readiness (`-` if no check is configured), compute node, uptime, restarts, and exit code. After a failure, services that never launched are marked `NOTRUN`.

The header says what state the job is in and which stage it has reached (`queue ▸ start ▸ run ▸ stop`, or the [phases](spec-reference.md#slurmphases) you declared). After a failure it adds the likely **Cause** and the **Fix**.

At `100×30` or larger, `watch` also displays live GPU/CPU/VRAM/power charts (smaller terminals show at most one extra line so logs stay readable; narrow panes stack vertically). Press `v` for the **quality overlay** (telemetry uptime, largest gap, collector status, and pattern findings). Stretches with missing samples are hatched (`╱ not observed`, `▒ partial`) so gaps are never mistaken for idle GPUs.

On a finished or archived job, `watch` reads the exact same summary as `stats --summary` and the HTML report:

```text
WALL limit 2h │ GPU ████░░░░ mean 52% · peak 95% │ CPU mean 36% · peak 53% │ ENERGY ≥1.52 kWh │ IDLE ≥2.5 GPU-h
✓ COMPLETED · 55m 09s · telemetry uptime 97% · largest gap 1m 30s · 1m 53s unobserved · nodes 2/2
PHASE ▲ stage_weights 16m 49s / 5m (warn after 15m) ▸ ✓ train 38m / 40m
```

### Keyboard shortcuts

Press `?` inside `watch` to list only the shortcuts active in the current mode.

| Key | Action |
| --- | --- |
| `Tab` | Switch focus between the services table and the log pane. |
| `j` / `Down`, `k` / `Up` | Move between services, or scroll the focused log one line. |
| `1`–`9` | Jump directly to visible service 1–9. |
| `g` / `G` | Jump to the first/last service, or oldest/newest log line. |
| `Enter` | Open or close the detail panel for the selected service (placement, nodelist, restart policy, assertions). |
| `/` | Filter services by name (or search logs when the log pane is focused). |
| `f` | Search within log lines as you type; jumps to the newest match. |
| `n` / `N` | Jump to the previous (older) or next (newer) search match. |
| `e` / `E` | Jump to the previous or next error line (`error`, `fatal`, `panic`, `traceback`). |
| `Space` | Pause or resume live log following (shows `+N new` while paused). |
| `PgUp` / `PgDn` | Scroll the log pane by one page. |
| `Home` / `End` | Jump to the oldest buffered line, or back to live follow. |
| `a` | Toggle between the selected service log and all service logs merged (arrival order, labeled per service). |
| `w` | Toggle wrapping of long log lines. |
| `z` | Zoom the focused pane to full screen (hides severity markers for clean copying). |
| `o` | Toggle service sorting between spec order and triage order (failures first). |
| `P` | Cycle the phase strip and telemetry charts (`auto` / `on` / `off`). |
| `t` | Cycle chart window: whole run, last 15 minutes, or last 5 minutes. |
| `v` | Toggle the telemetry quality overlay (uptime, gaps, collector health, pattern findings). |
| `D` / `F` | Toggle the service dependency graph or the files drawer (logs, artifacts, telemetry, script). |
| `<` / `>` / `J` | Switch to the previous/next tracked job, or open the recent-jobs picker. |
| `r` | Prompt (`y` only) to restart the selected service once the job runs (disabled under `--readonly` / `--archive-root`). |
| `c` | Prompt (`y` only) to stop a running job gracefully while keeping logs and records, or to withdraw a queued job with `scancel --state=PENDING` (disabled under `--readonly` / `--archive-root`). |
| `y` | Open the copy menu: one more key copies the exact `logs`, `artifacts`, `pull`, `stats`, `debug`, `shell` or `jobs export` command, or the current log line. |
| `d` | Copy the `debug` command (after a failure). |
| `L` | Open the full selected service log in `$PAGER` (default `less -R +G`). |
| `m` | Toggle mouse-wheel scrolling (off by default so native terminal text selection works). |
| `Ctrl-L` | Refresh the job state now and redraw the screen. |
| `?` / `Esc` | Open help / close overlays, clear active filters, or exit zoom. |
| `q` / `Ctrl-C` | Detach from `watch` (the Slurm job keeps running). |

Use `--hold-on-exit never|failure|always` on `up` or `watch` to decide whether the TUI stays open after the job finishes (default keeps it open on failure). When `watch` exits, it prints the last 20 log lines of the selected/failing service to your terminal so you do not lose them.

### Refresh intervals and settings

By default, logs refresh every 250 ms, runtime state every 1 s, and Slurm status every 5 s while running (15 s–30 s while pending). Override refresh timing or display defaults in `.hpc-compose/settings.toml` (or via environment variables `HPC_COMPOSE_WATCH_REFRESH_MS`, `HPC_COMPOSE_WATCH_METRICS_REFRESH_MS`, `HPC_COMPOSE_WATCH_MOUSE`, `HPC_COMPOSE_DISABLE_WATCH_UI`):

```toml
[watch]
sort = "triage"           # spec | triage
wrap = true
refresh_ms = 500          # 100–60000; omit for adaptive cadence
metrics_refresh_ms = 2000 # 500–600000
mouse = false
```

Use `hpc-compose up --watch-queue` to print queue status updates before the TUI opens (with `--queue-warn-after <DURATION>` to warn if pending longer than expected).

## Logs

Each service writes its own log at `<runtime-root>/<job-id>/logs/<service>.log`, bracketed by `[hpc-compose] <ts> service <name>: ...` start and exit markers so container launch time is clearly separated from application output. Slurm's batch-level log defaults to `<runtime-root>/logs/hpc-compose-<job-id>.out` — check it first if a job failed before any service log appeared.

- **Filter and search:** `--lines <N>`, `--follow`, `--grep <pattern>`, and `--since <duration>` (filters by log file modification time).
- **Multi-pane tmux view:** `hpc-compose logs --tmux -f compose.yaml` opens a labeled `tmux` dashboard (up to 6 panes per window; add `--no-attach` to print attach/detach/kill commands without attaching).
- **Event hooks:** Per-service `slurm.hooks` (`on: restart` or `on: window_exhausted`) append their output to the service log; see [`services.<name>.slurm.hooks`](spec-reference.md#servicesnameslurmhooks).

## Metrics

Every run automatically records a redaction-safe hardware snapshot in `<runtime-root>/<job-id>/host.json` (CPU, memory, GPU model/driver/VRAM, Slurm version). When `slurm.metrics` is enabled, periodic samplers also write [JSONL](glossary.md#jsonl) files under `<runtime-root>/<job-id>/metrics/` (`gpu.jsonl`, `cpu.jsonl`, `coverage.jsonl`, `slurm.jsonl`, `steps.jsonl`).

Run `hpc-compose stats -f compose.yaml` for a whole-run rollup. A finished job shows its summary and requested vs used resources; add `-v` for the host, the collectors, the last samples, and the Slurm steps:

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
  idle gpu:          ≥ 2.5 GPU-h (lower bound, telemetry uptime 97.0%; ...)
  gpu energy:        ≥ 5483713.75 J (lower bound, telemetry uptime 97.0%; 1523.2538 Wh, mean 214.9 W)
```

- **Reading `≥` (lower bounds):** When every node was observed for the whole run (`complete`), totals are exact. If the sampler had any gap (`lower_bound`), GPU energy and idle GPU time are prefixed with `≥` because `hpc-compose` never invents values across missing stretches. If telemetry never covered the whole allocation (`partial_node_scope`), totals are withheld (`not stated`).
- **Slurm accounting (`--accounting`):** Adds `sacct` rollups (allocated CPU-hours, total CPU-hours when reported, allocated GPU-hours, and max RSS).
- **Receipts & badges:** Pass `--receipt` / `--receipt-svg <FILE>` for a run receipt that answers three questions in order: `WHAT RAN` (each service and how long it ran), `WHAT IT COST` (wall time, GPU energy, GPU idle time, and an opt-in `--co2-g-per-kwh <G>` estimate), and `HOW MUCH WAS MEASURED` (telemetry uptime). When telemetry had gaps the receipt says so in words under the uptime, for example `29s not observed · totals are lower bounds`, and the affected totals carry `≥`; when the run declared `expect_idle` phases, GPU idle reads as the total plus the expected part, for example `45s · 37s expected`. `--receipt-layout full` (the default) adds a `DETAILS` group (sampling interval, utilization, peak VRAM, peak power) and app metrics; `--receipt-layout summary` keeps the three groups and sets the SVG card in larger type for small placements. `--receipt-backdrop transparent` drops the tinted panel behind the SVG card. Under `WHAT RAN`, `✓` is a service that exited successfully, `✗` one that failed, `■ … stopped` one that was stopped on purpose (for example by `complete_on`), and `○ … not started` one that never ran; past eight services the failed ones come first and the rest are counted. With more than one GPU, GPU idle is stated in GPU time (`3 GPU-min`). The status reads `▲` exactly when a line under the telemetry uptime explains it: lower-bound or partly observed totals, or uptime below 95%. An attached `up` or `watch` prints the summary receipt after its final summary once the job has completed or failed (`--no-receipt` or `--quiet` leaves it out), in ASCII when the terminal or locale cannot show UTF-8 glyphs. It prints no receipt for a job whose tracked state never recorded how it ended, names the `stats --receipt` command instead when the run's logs and metric samples exceed 16 MiB, and leaves the receipt out with one explanatory line when the tracked state and the scheduler's final state disagree. Pass `--badge <FILE>` for an offline SVG badge.
- **Full methodology:** For `/proc/stat` CPU sampling, Linux cgroup per-service GPU attribution, NVIDIA MIG / AMD ROCm handling, and energy integration rules, see [Telemetry methodology](telemetry-methodology.md).

### Idle resource watchdog

`slurm.watchdog` turns sampler history into **advisory warnings** (it never cancels a job). Warnings appear in `status`, `stats`, and the `watch` header when sustained utilization stays below threshold after the grace period:

- **GPU:** `idle` (low compute + low VRAM) or `resident_idle` (low compute + high VRAM — for example, a loaded model waiting on CPU data loading).
- **CPU:** `wrapper_stuck` (low CPU + low RAM) or `io_wait_like` (low CPU + high RAM).

If telemetry has a gap during the watchdog window, it reports `unavailable` rather than firing a false alarm.

### Semantic phases (`stats --by-phase`)

Break down time, telemetry uptime, idle GPU time, and energy by named stage (`slurm.phases`, or the automatic default stages `queue`, `boot_to_ready`, `active_run`, and `teardown`):

```bash
hpc-compose stats --by-phase --job-id 12345
```

```bash
hpc-compose diff --jobs 12345,12346 --by-phase --format csv
```

Test phase log regexes offline against a saved log file before submitting:

```bash
hpc-compose doctor phases --log-file ./client.log
```

Phases marked `expect_idle: [gpu]` separate expected idle time (such as loading weights) from unexpected idle time (`IDLE (DECL/UNDECL)`), and phases exceeding `warn_after` are flagged `overrun`.

### Application Metrics (`slurm.extract` & `$HPC_COMPOSE_APP_METRICS_FILE`)

Plot training loss, throughput, or accuracy alongside hardware telemetry in offline HTML reports (tagged `A · app-reported` so they stay distinct from hardware measurements). Declare log extractors under `slurm.extract` or write JSONL lines to `$HPC_COMPOSE_APP_METRICS_FILE`:

```yaml
slurm:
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

Timestamped rows align on the shared hardware timeline in `stats --html`; untimestamped rows plot cleanly by step in a dedicated **Application Metrics** chart. `jobs export` includes extracted numbers in `app_metrics.jsonl` without requiring `--include-logs`, and `diff --html` shows final values in the Runs table.

## Diffing runs

Use `hpc-compose diff <job-id-1> <job-id-2>` to compare two runs (see [Compare runs](compare-runs.md)), or `hpc-compose jobs trends` for a local chronological ledger with sparklines and config deltas across recent runs.

<a name="n-way-comparison-matrix--offline-htmlsvg-reports"></a>

### Offline HTML and SVG reports

`stats` and `diff --jobs` generate self-contained offline HTML reports (interactive charts, zero network requests) and vector SVG figures from the exact same data model. Pass `--open` to open the HTML report directly in your browser.

**Single-run report and figure:**

```bash
hpc-compose stats --job-id 12345 --html run.html --svg run.svg
```

**Multi-run comparison report** (use `--factor <path>` to name the variable you are sweeping):

```bash
hpc-compose diff --jobs 12345,12346,12347 --html comparison.html --svg comparison.svg
```

**Export a publish-safe bundle with report and RO-Crate metadata:**

```bash
hpc-compose jobs export --jobs 12345,12346 --out ./bundle --report --ro-crate
```

- **Interactive charts:** Drag across a chart to select a window and press `z` to zoom (`0`, `Esc`, or double-click resets); `←`/`→` step the cursor, `[`/`]` jump phases, `g` jumps to the next telemetry gap, and `?` lists shortcuts.
- **Honest verdicts & confounders:** Comparison reports automatically exclude incomplete/low-coverage runs (`< 95%` telemetry uptime by default), flag hardware or driver confounders across groups, and report either a 95% confidence interval (≥ 3 counted runs per level) or the observed range (2 runs).
- **Details:** See [Telemetry methodology](telemetry-methodology.md) for the exact statistical methods, cross-check verification pill, windowing rules, and publication figure sizing.

<a name="offline-archive-replay---archive-root"></a>

### Offline archive replay (`--archive-root`)

Pass `--archive-root <DIR>` (with `--offline`) to `status`, `ps`, `stats`, `logs`, `events`, `debug`, `watch`, `diff`, or `jobs trends` to inspect an exported run bundle on any machine with no Slurm installation:

```bash
hpc-compose --offline stats --summary --archive-root ./archive --job-id 12345
hpc-compose --offline diff --jobs 12345,12346 --archive-root ./archive --format csv
```

Replay anchors all durations, restart windows, and `logs --since` filters to the archive's recorded end/observation timestamp, so results remain deterministic whenever you inspect the archive later.

<a name="pre-submit-what-changed-since-a-run"></a>

### Pre-submit: what changed since a run

Compare your current `compose.yaml` (interpolated and profile-merged, with secrets redacted) against a past tracked run before submitting again:

```bash
hpc-compose diff --against-spec --job-id 12345 -f compose.yaml
```

Add `--fail-on-change` to exit `1` on any difference (useful as a CI guard before a separate submission step).

<a name="live-slurm-control--interactive-inspection"></a>

## Live Slurm control and interactive inspection

Running allocations poll `<runtime-root>/<job-id>/control/` on shared storage (no daemon or extra ports needed):

- **Restart a service in place (`hpc-compose restart <service>` or `r` in `watch`):** Stops (`SIGTERM` → `teardown_grace` → `SIGKILL`) and relaunches the service inside the same Slurm allocation. Pass `--wait` to wait for acknowledgement.
- **Graceful stop (`cancel --graceful` / `down --graceful`):** Writes `control/stop.request` so the supervisor flushes final metrics and collects artifacts before exiting.
- **Sibling shell (`hpc-compose shell --service <name> [--remote]`):** Opens an interactive `srun --overlap --pty` step on the service's compute node with the same image, mounts, and environment (note: it runs alongside the service rather than attaching to its process namespace).

## Related Docs

- [Telemetry methodology](telemetry-methodology.md)
- [JSON output and lifecycle events](json-output-stability.md#lifecycle-events-attention-and-2fa-polling)
- [Watch services and logs](watch.md)
- [Compare runs](compare-runs.md)
- [Export results](export-results.md)
- [Save and resume](artifacts-and-resume.md)
- [Troubleshoot a run](troubleshooting.md)
