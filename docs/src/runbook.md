# Submit a job

After [your first cluster job](quickstart.md), use this guide for day-to-day job submissions on a Linux login node. If you are submitting from a laptop, start with [Submit remotely](remote-submission.md).

<a name="before-each-meaningful-run"></a>

## Before each run

| What changed? | What to check |
| --- | --- |
| YAML or variables | `validate --strict-env`, `lint`, then `plan --tree` |
| Services, placement, commands, or mounts | `inspect` for normalized service details, and `explain` to trace script lines |
| Base image or `prepare.commands` | [Prepare separately](#isolate-preparation-or-rendering) to isolate build errors |
| Backend, environment modules, account, [partition](glossary.md#partition), GPU request, or shared path | `preflight --strict` on the login node |
| Checkpoints or settings before resuming | [Review resume changes](#resume-and-recover-artifacts) |
| Long, multi-node, or publication run | [Production checklist](production-readiness.md) |

`preflight` may query Slurm, create the cache directory, and write a temporary test file, without submitting a job. The optional [compute-node filesystem probe](production-readiness.md#shared-storage) (`--fs-probes`) submits a tiny test job and uses compute quota.

Keep `plan --verbose`, `plan --show-script`, rendered scripts, and `--show-values` output private — they can contain credentials. Use the default redacted output and `explain` when sharing diagnostics.

## Check your active settings

Confirm which compose file, profile, cache directory, and remote host `hpc-compose` will use:

```bash
hpc-compose context
```

*(Add `--format json` if you are scripting checks.)*

`hpc-compose` searches upward for `.hpc-compose/settings.toml`. Select a different file with `--settings-file` or switch profiles with `--profile production`. CLI flags override the selected profile, which overrides shared defaults.

> **Three kinds of "profile":** A [settings profile](glossary.md#profile) (`--profile` in `settings.toml`) selects CLI defaults like login host and cache path; a [resource profile](glossary.md#resource-profile) (`slurm.resources`) supplies reusable Slurm resource presets; a [cluster profile](glossary.md#cluster-profile) (`.hpc-compose/cluster.toml`) is an advisory record of your site's partitions, runtimes, and policies.

<a name="normal-run-use-up"></a>

## Submit on a login node

**This submits to Slurm and can consume compute quota.** Confirm the account, partition, time limit, and resource request first. The first run may take a few minutes to download and prepare container images into your shared cache.

```bash
hpc-compose up -f compose.yaml
```

`up` runs preflight checks, prepares missing images, writes the batch script, submits it via `sbatch`, tracks the job ID, and streams service status and logs. A lock file prevents two simultaneous `up` commands on the same spec from racing.

| To do this | Add this option to `up` |
| --- | --- |
| Submit and return immediately | `--detach` (add `--format json` for machine-readable output) |
| Preview allocation and script without submitting | `--dry-run` (writes a local script; never contacts Slurm) |
| Save the rendered batch script to a specific path | `--script-out <path>` (use a private directory) |
| Rebuild cached container images | `--force-rebuild` |
| Reuse an existing prepared cache without checking | `--skip-prepare` (requires an already-populated cache) |
| Skip host/cluster checks (static checks still run) | `--no-preflight` |
| Watch queue wait before the TUI opens | `--watch-queue` (optional `--queue-warn-after 15m`) |
| Use plain scrolling output (CI or screen readers) | `--watch-mode line` |
| Keep or close the TUI after the job finishes | `--hold-on-exit never`, `failure`, or `always` |

**Job arrays and dependencies:** For a parameter sweep (`slurm.array`), submit with `--detach` and include Slurm's `%A_%a` (job ID and task ID) in custom output names so tasks do not overwrite each other. Use `slurm.dependency` to wait for another job ID (for example `afterok:12345`) or `singleton` so only one job with the same name runs at a time.

<a name="5b-submit-from-your-laptop-with-up---remote"></a>

## Submit from a laptop

Use `up --remote` to sync your project over SSH and submit on your cluster login node. Follow [Submit remotely](remote-submission.md) for the full setup, `.hpcignore` rules, single-OTP [ControlMaster](glossary.md#controlmaster) login, and deletion previews.

Quick destination reference:

| Option | Login node selected |
| --- | --- |
| `--remote` | `login_host` from your active settings profile |
| `--remote=login01` | SSH host or `~/.ssh/config` alias (user from `HPC_COMPOSE_REMOTE_USER`, `login_user`, or SSH config) |
| `--remote=alice@login01` | Explicit user and host |

Follow-up commands (`status`, `ps`, `logs`, `stats`, `pull`, `reach`, `restart`, `shell --service`, `cancel`, `down`) accept the same `--remote` option and reuse your active SSH connection.

## Monitor and reconnect

Check the latest tracked job for this compose file (or find older job IDs with `hpc-compose jobs list` and pass `--job-id`):

```bash
hpc-compose status -f compose.yaml
```

If the job is `PENDING`, Slurm is waiting for free resources. Once it starts, [watch services and logs](watch.md) interactively (or use `watch --watch-mode line` for plain text). For point-in-time snapshots, run `ps` (service states), `logs --lines 100` (recent output), or `stats --summary` (CPU/GPU usage).

If `watch` or `stats` shows `TELEMETRY DEGRADED` (some nodes or samples are currently missing) or `TELEMETRY GAPS` (the metrics sampler recovered after an interruption), treat reported GPU energy and idle GPU time as lower bounds (`≥`). See [Monitoring and reports](runtime-observability.md) for details.

## Restart a service or open a shell

While a job is running, `hpc-compose restart <service>` restarts one service inside the allocation without ending the job, and `hpc-compose shell --service <service>` opens an interactive shell beside it on the compute node. To hold an interactive allocation before writing a batch job, use `alloc` and `run`. See [Work interactively](interactive.md).

## Isolate preparation or rendering

**Prepare images without submitting:** Downloads and builds cached images on the login node (add `--force-rebuild` only when refreshing base images or dependencies):

```bash
hpc-compose prepare -f compose.yaml
```

**Trace a YAML field to the batch script:**

```bash
hpc-compose --offline explain --field slurm.time -f compose.yaml
```

**Write an annotated preview script** (in a private folder — rendered scripts can contain resolved secrets):

```bash
hpc-compose --offline render --annotate \
  --output job.preview.sbatch -f compose.yaml
```

## Diagnose a failed tracked run

Cross-check Slurm state, runtime records, logs, and artifact manifests:

```bash
hpc-compose status --verify -f compose.yaml
```

For a single joined failure report with a likely cause and suggested next command, run `hpc-compose debug -f compose.yaml`. Then follow [Troubleshoot a run](troubleshooting.md) or [Walkthrough: debug a failed job](failure-recovery.md).

## Resume and recover artifacts

Keep live training checkpoints in `slurm.resume.path`, and [export finished results](export-results.md) separately. Before resuming a job after editing `compose.yaml`, check whether resume-sensitive settings changed (this does not submit a job):

```bash
hpc-compose up --resume-diff-only -f compose.yaml
```

Review every difference before passing `--allow-resume-changes` (see [Save and resume](artifacts-and-resume.md#useful-commands)). To test [preemption](glossary.md#preemption) warning signals, checkpoint saving, and automatic Slurm requeue end to end, run `hpc-compose test --preemption` (uses a separate short allocation).

<a name="cancel-or-down"></a>

## Stop a job: `cancel` or `down`

Both commands stop a running job, but they differ in what they keep:

| Behavior | `cancel` | `down` |
| --- | --- | --- |
| Stops the job | Yes | Yes |
| Keeps logs and job records | Yes | No, deletes them |
| Exports results to `export_dir` | No | Yes, first (skip with `--no-export`) |
| `logs`, `status`, and `debug` still work afterward | Yes | No |
| Use it when | You may inspect or debug the run later | You are completely done with the run |

When unsure, use `cancel` — you can always run `down` or `clean` later.

- **Stop gently (`--graceful`):** Gives services up to 30 seconds (change with `--timeout`) to flush metrics, save checkpoints, and collect artifacts before exiting.
- **Select the job explicitly:** Without `--job-id`, both commands target the newest tracked job (including notebooks and one-off runs) and prompt before acting. Pass `--job-id <job-id>` to be explicit.

Stop the job and keep all logs and records:

```bash
hpc-compose cancel --graceful -f compose.yaml
```

Stop the job, export declared artifacts, and delete tracked records:

```bash
hpc-compose down --graceful -f compose.yaml
```

## Clean up deliberately

Stopping a job, deleting old records (`clean`), pruning cached images (`cache prune`), and releasing a cluster workspace (`workspace release`) are separate actions. Verify your exported results and checkpoints first, then follow [Manage storage](cache-management.md).

## Related Docs

- [Submit remotely](remote-submission.md)
- [Production checklist](production-readiness.md)
- [Work interactively](interactive.md)
- [Watch services and logs](watch.md)
- [Save and resume](artifacts-and-resume.md)
- [Manage storage](cache-management.md)
