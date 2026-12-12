# Operate a Real Cluster Run

This runbook starts **after** the canonical [Quickstart](quickstart.md) has
succeeded on the target cluster. It owns repeat launches, remote delegation,
monitoring, change handling, and recovery. It does not repeat the first-run
checklist or the example catalog.

Commands assume `hpc-compose` is on `PATH`. Global `--profile <NAME>` selects a
settings profile; `--settings-file <PATH>` bypasses upward settings discovery.

## Before Each Meaningful Run

Use the cheapest evidence that matches what changed:

| Change since the last successful run | Check before launch |
| --- | --- |
| YAML or interpolation values | `validate --strict-env`, `lint`, then `plan --format json` |
| Service topology, placement, commands, or mounts | `inspect --format json` and `explain` |
| Base image or prepare commands | `prepare` separately when diagnosis is useful; otherwise normal `up` |
| Backend, modules, account, partition, GRES, or shared path | `preflight --strict`; use an explicitly authorized active probe when needed |
| Resume-coupled values | `up --resume-diff-only`, then decide whether changes are intentional |
| Long/costly production configuration | [Production Readiness](production-readiness.md) |

`plan --verbose`, `plan --show-script`, rendered scripts, and `--show-values` can
contain sensitive values. Prefer redacted JSON and `explain`; keep an explicitly
requested script owner-only.

## Resolve the Active Context

Project settings live in `.hpc-compose/settings.toml` and are discovered by
walking upward. Check the effective context before operating the wrong spec,
profile, cache, or remote host:

```bash
hpc-compose context --format json
hpc-compose --profile production context --format json
```

Resolution remains CLI flags, selected profile, shared defaults, then built-in
defaults. Resource profiles referenced by `x-slurm.resources` are Slurm request
defaults; they are not the same as global `--profile`.

Cluster capability profiles in `.hpc-compose/cluster.toml` are advisory. They
do not allocate accounts or workspaces, create directories, load modules, or
silently alter the spec. Use [Cluster Profiles](cluster-profiles.md) and the
applicable generated site guide when policy changes.

## Normal Run: Use `up`

```bash
hpc-compose up -f compose.yaml
```

`up` runs preflight, prepares missing runtime artifacts, renders one script,
submits through `sbatch`, writes tracked metadata, and watches state/logs. It
uses a spec-scoped lock so concurrent launches of the same file do not race
through prepare and submission.

Operational options:

| Need | Option | Boundary |
| --- | --- | --- |
| Submit and return | `--detach` | Still prepares and submits; use `--format json` for one stable result object. |
| Preview the full runtime path | `--dry-run` | No real submission; does not authorize a later real run. |
| Keep a script file | `--script-out <PATH>` | File may contain secrets; choose an owner-only location. |
| Refresh imported/prepared artifacts | `--force-rebuild` | May download and rebuild large images before submission. |
| Reuse existing prepared artifacts | `--skip-prepare` | Only safe when the required cache entries already exist. |
| Skip readiness checks on the host | `--no-preflight` | Avoid for production; record why the check is intentionally bypassed. |
| Wait visibly in the queue | `--watch-queue` and `--queue-warn-after <DURATION>` | Polls scheduler state; does not improve priority. |
| Force stable text output | `--watch-mode line` | Useful for CI, remote streams, and assistive tools. |
| Keep or close final TUI | `--hold-on-exit never\|failure\|always` | Presentation only. |
| Review resume-sensitive drift | `--resume-diff-only` | Static comparison; does not launch. |
| Accept reviewed resume drift | `--allow-resume-changes` | Real launch still requires normal quota authorization. |

Array jobs should normally use `up --detach`; task-specific outputs need `%A_%a`
or equivalent identifiers. Scheduler dependencies in `x-slurm.after_job` or
`x-slurm.dependency` remain submit-time Slurm dependencies. Arrays and
scheduler dependencies are not supported by `up --local`.

## Submit From Your Laptop With `up --remote` {#5b-submit-from-your-laptop-with-up---remote}

Remote mode lets the laptop stage a project and delegate the same Linux/Slurm
operation to a login node:

```bash
# Uses login_host/login_user from the selected settings profile.
hpc-compose up --remote -f compose.yaml

# Explicit SSH alias, host, or user@host.
hpc-compose up --remote=login01 -f compose.yaml
hpc-compose up --remote=alice@login01 -f compose.yaml
```

### Remote setup and staging boundary

Keep `.hpc-compose/settings.toml` at the repository root. That directory becomes
the staging base; placing settings only beside a nested compose file can stage
only that subtree and hide the rest of the source tree. Remote staging includes
project settings and the cluster profile while excluding tracked job/runtime
state.

The stage mirrors your local tree with `rsync --delete`. Before syncing,
`up --remote` runs an rsync dry run; if files on the login node would be
deleted because they no longer exist locally, it lists them and asks for
confirmation (pass `-y`/`--yes` to accept, which is required in non-interactive
shells). A relative `x-slurm.artifacts.export_dir` inside the project is
protected from deletion so exported results survive re-staging.

`up --remote` stages the repository. It deliberately does **not**:

- provision a site account, partition, reservation, or QOS;
- allocate/extend a workspace or create cache, dataset, resume, and artifact directories;
- copy durable results out of expiring storage;
- turn laptop environment values into remote secrets unless they are part of an explicitly configured source.

Use the shipped `workspace` commands or site tools before delegation, then
create the host directories referenced by the staged spec. Commands in
`x-slurm.setup` run later, inside the allocation; they cannot repair missing
submission-host paths.

### Remote binary and connection

Remote mode probes the login node for `hpc-compose`. `--remote-install
auto|never|force` controls whether a missing/older binary is installed into
`~/.local/bin`; choose `never` on locked-down or air-gapped hosts. Auto/force
installs the same version as your local `hpc-compose` (`v<local>`, or latest for
dirty dev builds) from the release source before staging; if your local version
has no published release yet, copy a matching Linux binary to `~/.local/bin` on
the login node and pass `--remote-install never`.

For multi-cluster workflows from one repository, configure named profiles in
`.hpc-compose/settings.toml` with per-profile `login_host`, `remote_dir`,
`ssh_opts`, and `cluster_profile`, then pass `--profile <name>` (or use
`hpc-compose jobs list --all-profiles` to inspect jobs across all configured
clusters).

Put ports, identities, and jump hosts in `~/.ssh/config`. Remote commands reuse
an SSH ControlMaster so an OTP/2FA login can be authenticated once during the
session. `HPC_COMPOSE_REMOTE_SSH_OPTS` exists for explicit ad-hoc SSH flags, but
stable host configuration belongs in SSH config.

Without `--detach`, remote output uses the line-oriented watch path. The exact
supported/forwarded flags and incompatible TUI combinations are specified in
the [CLI Reference](cli-reference.md#up-options).

### Reconnect from the laptop

After a prior remote stage exists, follow-up commands delegate without
re-staging the project. These read status, logs, metrics, and the artifact copy
command; they change nothing on the cluster:

```bash
hpc-compose status --remote=alice@login01 --format json -f compose.yaml
hpc-compose logs --remote=alice@login01 --lines 100 -f compose.yaml
hpc-compose stats --remote=alice@login01 --format json -f compose.yaml
hpc-compose pull --remote=alice@login01 --format json -f compose.yaml
```

**Restarts a running service.** Stop and relaunch the `worker` service inside
the job's allocation, then wait for the supervisor to acknowledge:

```bash
hpc-compose restart worker --wait \
  --remote=alice@login01 \
  -f compose.yaml
```

**Opens an interactive shell on a compute node.** Start a sibling Slurm step
next to the `api` service in the running job:

```bash
hpc-compose shell --service api \
  --remote=alice@login01 \
  -f compose.yaml
```

Use the same destination/settings context as the original remote launch. A
missing remote stage is not fixed by guessing its internal path, and
`up --remote --dry-run` remains local rather than creating one. Review the
settings and perform an explicitly authorized remote stage/submission flow.

## Monitor and Reconnect

Prefer bounded, machine-readable snapshots before interactive views. These
commands only read tracked state, logs, and metrics:

```bash
hpc-compose jobs list --lineage --format json
hpc-compose status --format json -f compose.yaml
hpc-compose ps -f compose.yaml
hpc-compose logs --lines 100 -f compose.yaml
hpc-compose stats --summary --format json -f compose.yaml
```

**Restarts a running service.** When a snapshot shows a stuck service, stop and
relaunch it inside the same allocation and wait for the acknowledgement:

```bash
hpc-compose restart worker --wait \
  -f compose.yaml
```

**Opens an interactive shell on a compute node** as a sibling Slurm step next to
the running `api` service:

```bash
hpc-compose shell --service api \
  -f compose.yaml
```

Use `watch --watch-mode line` for an ongoing text stream or ordinary `watch` for
the TUI. A pending reason is scheduler evidence; it is not proof that the spec
is invalid. For moved or published archives on a machine without Slurm, pass
`--offline --archive-root <DIR>` to `status`, `ps`, `stats`, `logs`, `events`,
`debug`, `watch`, or `diff`.

Telemetry warnings are part of the result. A batch-node-only or unknown
multi-node collector may display partial measurements, but it cannot support an
allocation-wide idle conclusion or GPU-reduction recommendation.
`TELEMETRY DEGRADED` means the collector misses part of the allocation now
(its latest samples are incomplete, it samples the batch node only, or not
every node reports); `TELEMETRY GAPS` means telemetry was interrupted earlier
and has recovered. After any gap, `stats --summary` states GPU energy and idle GPU time
as lower bounds (`≥ … (lower bound, telemetry uptime …)`), and as
`not stated` when telemetry never observed the whole allocation. Scheduler
times in JSON output are UTC and end in `Z`.

## Isolate Preparation or Rendering

Break the normal `up` spine apart only when the boundary itself needs evidence:

```bash
hpc-compose prepare -f compose.yaml
hpc-compose prepare --force-rebuild -f compose.yaml
hpc-compose render --annotate --output job.preview.sbatch -f compose.yaml
hpc-compose explain --field x-slurm.time -f compose.yaml
```

`prepare` can access registries and writes cache artifacts but does not call
`sbatch`. `render` writes a potentially sensitive script. An annotated preview
is never the submitted script; annotations exist to explain provenance.

## Diagnose a Failed Tracked Run

Work from evidence already associated with the job:

```bash
hpc-compose status --verify --format json -f compose.yaml
hpc-compose debug --preflight -f compose.yaml
hpc-compose logs --lines 200 -f compose.yaml
```

Interpret scheduler state, service state, readiness, logs,
artifacts, and telemetry as separate evidence sources. The worked sequence in
[Failure Recovery](failure-recovery.md) demonstrates the handoff between them;
[Troubleshooting](troubleshooting.md) remains the symptom index.

## Resume and Recover Artifacts

Keep the canonical resume directory in `x-slurm.resume.path`. Artifact bundles
are exported copies and must not become the implicit source of the next attempt.

Preview resume-sensitive changes; this submits nothing:

```bash
hpc-compose up --resume-diff-only -f compose.yaml
```

**Writes local files.** Export the artifacts and a publish bundle, then check the
bundle's integrity offline:

```bash
hpc-compose artifacts --tarball -f compose.yaml
hpc-compose jobs export --job-id <job-id> --out ./publish-bundle --ro-crate --tarball
hpc-compose jobs export --verify ./publish-bundle
```

Review resume-sensitive changes before using `--allow-resume-changes`. For
preemptible jobs, a separately authorized `test --preemption` drill is the
evidence that signal, checkpoint, requeue, and attempt-two assertions work
together.

## Clean Up Deliberately

Preview cache pruning and tracked-state cleanup first; these commands delete
nothing:

```bash
hpc-compose cache prune --dry-run \
  --age 14 \
  --cache-dir <shared-cache-dir>
hpc-compose clean --dry-run --deep \
  --age 14 --disk-usage \
  -f compose.yaml
```

Stopping a job is a separate decision from cleanup. Use `--graceful` when you
want the in-allocation supervisor to finish bounded teardown, flush final
metrics, and collect artifacts via `<job>/control/stop.request` before exiting
instead of calling `scancel` immediately. Without `--job-id`, both commands
name the latest tracked job and ask before acting.

**Stops the job and keeps its records.** Cancel the latest tracked job; logs,
metadata, and the runtime directory stay for `logs` and `debug`:

```bash
hpc-compose cancel --graceful \
  -f compose.yaml
```

**Stops the job and deletes its tracked state.** `down` exports configured
artifacts, then removes the job's record, logs, and runtime directory:

```bash
hpc-compose down --graceful \
  -f compose.yaml
```

Actual cache pruning, `clean`, `down`, cancellation, and
`workspace release` are destructive or externally mutating operations. Confirm
the exact scope separately, preserve canonical checkpoints and evidence, and do
not infer cleanup authorization from authorization to run a job.

## Related Docs

- [Quickstart](quickstart.md)
- [Command Families](command-families.md)
- [Production Readiness](production-readiness.md)
- [Runtime Observability](runtime-observability.md)
- [Troubleshooting](troubleshooting.md)
- [Artifacts and Resume](artifacts-and-resume.md)
