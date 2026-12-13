# Submit and manage a job

After [your first cluster job](quickstart.md), use this guide to choose
checks for a new workload, submit it once and return to it later. If
you’re working from a laptop, start with [Submit remotely](remote-submission.md).

<a name="before-each-meaningful-run"></a>

## Before each run

| What changed? | What to check |
| --- | --- |
| YAML or variables | `validate --strict-env`, `lint`, then `plan --format json` |
| Services, placement, commands or mounts | `inspect --format json` for service details and `explain` for script lines |
| Base image or preparation commands | [Prepare separately](#isolate-preparation-or-rendering) to isolate import or build errors |
| Backend, modules, account, partition, GPU request or shared path | `preflight --strict` on the login node |
| Checkpoint or settings for a restart | [Review resume changes](#resume-and-recover-artifacts) |
| Longer or more expensive job | [Production checklist](production-readiness.md) |

Preflight can query Slurm, create the cache directory and write a temporary
test file. The optional [compute-node probe](production-readiness.md#shared-storage)
uses an allocation and needs separate approval.

Keep `plan --verbose`, `plan --show-script`, rendered scripts and output from
`--show-values` private. They can contain credentials. Prefer the default
redacted output and `explain` when diagnosing a field.

## Resolve the active context

Check which file, profile, cache and remote destination the CLI will use.

```bash
hpc-compose context --format json
```

hpc-compose searches upward for `.hpc-compose/settings.toml`. Override the
file with `--settings-file` or select a profile with `--profile production`.
Use the same settings for later commands. CLI flags take precedence over
the selected profile, then shared defaults, then built-in defaults.

The profiles referenced by `x-slurm.resources` supply Slurm requests.
[Cluster profiles](cluster-profiles.md) describe site capabilities. They
are advisory and cannot allocate an account, provision storage, load a module
or silently change the spec.

<a name="normal-run-use-up"></a>

## Submit on a login node

**This submits to Slurm and can use compute quota.** Confirm the account,
partition, time limit and resource request. The first run may download
images and write to the shared cache.

```bash
hpc-compose up -f compose.yaml
```

`up` runs preflight, prepares missing images, renders one script and submits
it through `sbatch`. Save the job ID as soon as it appears. The CLI records
the job and follows its state and logs. A lock on the spec prevents two
launches of that file from preparing and submitting concurrently.

| To do this | Add this option to `up` |
| --- | --- |
| Submit and return | `--detach`, optionally with `--format json` for one result object |
| Write a static preview without submitting | `--dry-run` writes a local script without probing the host or preparing images |
| Choose the script path | `--script-out <path>` in a private directory |
| Refresh imported or prepared images | `--force-rebuild` can download and rebuild large images |
| Reuse an existing prepared image | `--skip-prepare` requires a populated cache |
| Skip host and cluster checks | `--no-preflight` keeps static checks only. Record why the host checks can be skipped. |
| See queue progress | `--watch-queue` with optional `--queue-warn-after 15m` |
| Use plain text for CI or a screen reader | `--watch-mode line` |
| Keep or close the final interactive display | `--hold-on-exit never`, `failure` or `always` |

For arrays, use `--detach` and include `%A_%a` or equivalent task identifiers
in output names. `x-slurm.after_job` and `x-slurm.dependency` express
dependencies between Slurm jobs. Arrays and scheduler dependencies require
a Slurm submission.

<a name="5b-submit-from-your-laptop-with-up---remote"></a>

## Submit from a laptop

Follow [Submit remotely](remote-submission.md) to check the project,
review what can be overwritten and submit once. These are alternative
ways to select the destination for that command.

| Destination option | How the login node is selected |
| --- | --- |
| `--remote` | `login_host` from the active settings |
| `--remote=login01` | SSH alias or host, with the user from `HPC_COMPOSE_REMOTE_USER`, `login_user` or SSH config, in that order |
| `--remote=alice@login01` | Explicit user and host |

### Remote setup and staging boundary

Keep `.hpc-compose/settings.toml` at the project root. That makes the
[remote copy](files-and-directories.md#repo-staging-vs-cluster-workspace-provisioning)
include the whole project, settings and cluster profile while excluding
tracked job state. Review `.hpcignore` before syncing.

Remote staging uses `rsync` and can delete remote-only files. In the
development build, a preview lists proposed deletions and asks for
confirmation. A non-interactive deletion needs `--yes`. The CLI protects a
relative `x-slurm.artifacts.export_dir` inside the project from deletion.
**0.2.4 lacks both protections.** Keep permanent data elsewhere.

Arrange site permissions and [workspace storage](workspaces.md) first.
Check that paths needed for preparation and preflight are already usable.
`x-slurm.setup` runs inside the allocation, after those checks.

### Remote binary and connection

`HPC_COMPOSE_REMOTE_INSTALL` overrides `--remote-install`. The CLI checks
the login node for hpc-compose before transferring the project.

| Mode | Effect on the login node |
| --- | --- |
| `never` | Stop if the CLI is missing or too old. Use this on restricted hosts. |
| `auto` (default) | Install into `~/.local/bin` if missing or too old |
| `force` | Reinstall even when a compatible version is present |

Automatic installation contacts the release source. The development CLI
requests its matching release tag unless built with uncommitted changes,
in which case it requests the latest release. The 0.2.4 installer path
requests the latest release. For an unpublished build, install a matching
Linux binary manually and choose `never`.

Put ports, identities and jump hosts in `~/.ssh/config`. The CLI reuses an
SSH ControlMaster for [OTP logins](notebook.md#login-nodes-that-require-an-otp--2fa).
`HPC_COMPOSE_REMOTE_SSH_OPTS` supplies temporary SSH options. The development
build also supports per-profile `remote_dir`, `ssh_opts` and `cluster_profile`
alongside `login_host`. Use `jobs list --all-profiles` to query configured
clusters.

Without `--detach`, remote submission streams text. See the
[option constraints](cli-reference.md#up-options).

### Reconnect from the laptop

[Check remote status and logs](remote-submission.md#3-reconnect-over-ssh)
using the same project, profile and destination. Follow-up commands use the
existing remote copy. Add the same `--remote=login01` option to `stats` or
`pull` to inspect measurements or print a transfer command. In the
development build, the service actions below also support this option.

## Monitor and reconnect

Check the latest tracked job for this file. To inspect an earlier one, find
the ID with `hpc-compose jobs list` and add `--job-id` to the command.

```bash
hpc-compose status --format json -f compose.yaml
```

A job can be pending while the scheduler waits for capacity. Once it
starts, [watch services and logs](watch.md). Use `watch --watch-mode line`
for continuous plain text. For one snapshot, use `ps` for services,
`logs --lines 100` for recent output or `stats --format json` for metrics.

In the development build, `TELEMETRY DEGRADED` means some nodes or samples
are missing now. `TELEMETRY GAPS` means the collector has recovered after an
interruption. Treat energy and idle GPU time after gaps as lower bounds.
If the whole allocation was never observed, the summary leaves those
values unstated. Check [coverage](compare-runs.md) before resizing a job.

<details>
<summary>Restart a service or open a shell in the development build</summary>

Check the job ID and service name first. Replace the sample values.
Each command changes a running allocation.

**Stop and restart a service.** Wait for the supervisor to acknowledge
the request.

```bash
hpc-compose restart worker --wait \
  --job-id 12345 -f compose.yaml
```

**Open a shell on a compute node.** This starts a sibling Slurm step
alongside the running service.

```bash
hpc-compose shell --service api \
  --job-id 12345 -f compose.yaml
```

</details>

## Isolate preparation or rendering

**Prepare images.** This can contact registries and write cache files
without submitting a job. Add `--force-rebuild` only to refresh the images.

```bash
hpc-compose prepare -f compose.yaml
```

**Trace a field.** See where the time limit appears in the batch script.

```bash
hpc-compose --offline explain --field x-slurm.time -f compose.yaml
```

**Write an annotated script.** Choose a private output path. The file may
contain resolved secrets. Its comments explain the YAML behind each section.

```bash
hpc-compose --offline render --annotate \
  --output job.preview.sbatch -f compose.yaml
```

## Diagnose a failed tracked run

Compare scheduler state with runtime records, logs and artifact collection.

```bash
hpc-compose status --verify --format json -f compose.yaml
```

Read any warnings in `verification.checks`. Follow the
[symptom guide](troubleshooting.md) or work through a
[failure from validation to recovery](failure-recovery.md).

## Resume and recover artifacts

Keep the live checkpoint in `x-slurm.resume.path`. [Export results](export-results.md)
separately. Before restarting, compare settings with the last attempt.
This command submits nothing.

```bash
hpc-compose up --resume-diff-only -f compose.yaml
```

Review each difference before [allowing resume changes](artifacts-and-resume.md#useful-commands).
A preemption drill (`test --preemption`) uses a separate allocation to check
signals, checkpointing, requeue and the next attempt.

## Clean up deliberately

[Preview cleanup](cache-management.md#clean-up-old-tracked-runs) and verify
the backups of your results and checkpoints. Stopping a job, deleting its
records, pruning the cache and releasing a workspace are separate decisions.

**Check your version first.** On 0.2.4, both `cancel` and `down` remove
tracked state. The following examples require the development build.
Without a job ID they prompt for the newest tracked job, which can include
a notebook or one-off run. Check its identity before confirming.

Choose one action. `--graceful` requests bounded shutdown via
`<job>/control/stop.request` so the supervisor can flush metrics and
collect artifacts before exiting.

**Stop and keep the records.** Preserve logs and runtime files for diagnosis.

```bash
hpc-compose cancel --graceful -f compose.yaml
```

**Stop and remove the records.** This deletes job metadata, logs and runtime
files. It exports configured artifacts first if a manifest exists.

```bash
hpc-compose down --graceful -f compose.yaml
```

## Related Docs

- [Production checklist](production-readiness.md)
- [Command families](command-families.md)
- [Runtime and metrics reference](runtime-observability.md)
- [Save checkpoints and resume](artifacts-and-resume.md)
