<a name="troubleshoot-a-failed-run"></a>

# Troubleshoot a run

Start with the symptom you can see. Keep the job ID, logs and working
directory until you know what happened. If the connection dropped during
submission, check the queue before retrying. The job may already be running.

<a name="common-symptoms"></a>

## Find your symptom

- [I can’t find my job or its logs](#first-triage)
- [The YAML or resource checks fail](#configuration)
- [The login node is missing a tool or can’t use the cache](#preflight)
- [Image preparation or a mount fails](#preparation)
- [SSH fails or my remote job can’t see the project](#remote-access)
- [My job stays pending or stops early](#scheduler)
- [My job ran out of memory](#the-job-ran-out-of-memory)
- [Services start out of order or never become ready](#readiness-issues)
- [My results are missing](#missing-results)
- [Local development or a smoke test fails](#development)

<a name="first-triage"></a>

## Find the job and its logs

On the login node, open the same folder and use the same profile as when
you submitted. If you launched from a laptop, use the
[remote status command](remote-submission.md#3-reconnect-over-ssh).

```bash
hpc-compose jobs list
```

If the job is missing, confirm the file and profile with
`hpc-compose context`. Check the scheduler directly if submission returned
`tracking_persisted: false`. For a tracked job, replace `12345` with its ID.
This reads scheduler state and log excerpts. Treat the output as private.

```bash
hpc-compose debug -f compose.yaml --job-id 12345
```

- **No service logs.** Check [the scheduler state](#scheduler) first.
  A pending job has no service output. For a failed job, look at the batch
  log tail for an error before a service started.
- **Service logs exist.** Look for a failed command, exit code or readiness
  timeout. Focus on the affected service by replacing `api` below.

```bash
hpc-compose logs -f compose.yaml \
  --job-id 12345 --service api --lines 100
```

<details>
<summary>The CLI itself fails</summary>

Use `hpc-compose --version` and the command’s `--help` to check for
[version differences](installation.md#match-the-manual-to-your-version).
For more diagnostics add global `-v` or `--debug`. An explicit filter such
as `RUST_LOG=hpc_compose=debug` takes precedence. With JSON output, inspect
stderr for notices and [exit codes](exit-codes.md). Review diagnostic text
for sensitive values before sharing.

</details>

<a name="configuration"></a>

## YAML or resource checks fail

Start with a local check for unsupported fields and missing variables.

```bash
hpc-compose --offline validate -f compose.yaml \
  --strict-env --quiet
```

Follow any `Did you mean` suggestion for a field or dependency condition.
Once you see `spec is valid`, preview lint fixes without changing files.

```bash
hpc-compose --offline lint --fix --dry-run -f compose.yaml
```

A warning can make lint exit with code 4. Use `lint --format json` to
see which checks ran. An unknown resource limit or unsupported request
can prevent a comparison even when there are no findings.

| Finding | What to check |
| --- | --- |
| `HPC010` or `HPC011` | Compare declared CPU or GPU requests from concurrent services with the job and per-node budgets. Check placement and completion dependencies. Use `stats` to see actual usage. |
| `HPC012` | Compare `OMP_NUM_THREADS` with the service’s `cpus_per_task`. Check overrides in commands and hooks. |
| `HPC013` | Replace a fixed delay with [a readiness signal](#readiness-issues). |
| `HPC014` during preflight or submission | Look for a resource override in `SBATCH_*` on the submission host. Remove unintended overrides, express the request in YAML and recheck. |

See the [lint rules](lint-rules.md) for examples and limits.

<a name="preflight"></a>

## A tool or the cache is unavailable

**On the login node**, repeat the host checks after reviewing the cache
path. This can query Slurm, create the cache directory and write a temporary
test file. It does not submit a job.

```bash
hpc-compose preflight -f compose.yaml --strict
```

- **`required binary … was not found`**. Check `PATH` and site modules.
  Use a tool override such as `--enroot-bin`, `--apptainer-bin`,
  `--singularity-bin`, `--srun-bin` or `--sbatch-bin` if needed.
- **`srun does not advertise --container-image`**. Check that the selected
  login node provides Pyxis and the required module is loaded. Otherwise
  [choose a supported runtime](runtime-backends.md).
- **Cache path warning**. Choose writable shared storage visible to the
  login and compute nodes. Set `x-slurm.cache_dir` or the profile’s
  [cache directory](files-and-directories.md#cache-directory). A login-node
  test alone cannot establish compute-node visibility.

With `--strict`, warnings stop the check too. `debug --preflight` can include
these checks in a job diagnosis and has the same cache write effects.
An active [filesystem probe](production-readiness.md#shared-storage)
uses a separate allocation.

<a name="preparation"></a>

## Image preparation or a mount fails

**Missing image in the cache.** `--skip-prepare` needs an existing image.
[Prepare the image](runbook.md#isolate-preparation-or-rendering) after a
first install or cache eviction.

**`manifest unknown`, `manifest not found` or `401 Unauthorized`.** Check
the image name and tag. If registry access is allowed, verify the reference
with `skopeo inspect` or `docker manifest inspect`. Check credentials and
anonymous pull limits. `HPC007` warns about mutable tags but cannot tell
you if the registry has that image.

**Enroot reports `Stale file handle` while creating a squashfs image.**
Extraction on NFS, Lustre or GPFS can fail. Point only the temporary
extraction directory at node-local storage with `x-slurm.enroot_temp_dir`,
`cache.enroot_temp_dir` or `HPC_COMPOSE_ENROOT_TEMP_DIR`. Keep the final
image in the [shared cache](files-and-directories.md#cache-directory).

**Missing mount or symlink target.** Resolve relative paths from the
compose file’s folder. A symlink pointing outside a mounted directory also
needs its target mounted. If `prepare.mounts` fails on network storage, try
preparing dependencies only and mounting source at runtime through
`volumes`. See [the development examples](examples.md).

<a name="remote-access"></a>

## Remote access fails

- **`Permission denied (publickey)`, host key mismatch, refused connection
  or timeout.** Verify the destination and test SSH separately. Check keys,
  ports and jump hosts in `~/.ssh/config`. Confirm unexpected host-key
  changes with your site before proceeding. See [exit code 3](exit-codes.md#code-3--preflight-and-environment).
- **Repeated or missing OTP prompt.** Check `ControlMaster`,
  `ControlPersist` and the configured socket. See
  [OTP and two-factor login](notebook.md#login-nodes-that-require-an-otp--2fa).
- **Remote CLI missing or older.** Check the login node’s `PATH` and
  `~/.local/bin`. Install a matching Linux build on restricted hosts or
  when the laptop build has no published release. Review
  [remote installation options](runbook.md#remote-binary-and-connection).
- **Part of the source tree is missing.** Check `.hpcignore`. A message
  about staging only one folder often means the compose file is nested.
  Put `.hpc-compose/settings.toml` at the project root and review
  [what will be synced](remote-submission.md) before the next submission.

<a name="scheduler"></a>

## A job stays pending or stops early

Read the scheduler reason in `status` or `debug` alongside the batch and
service logs. A service exit code alone rarely explains the cause.

| Slurm state or reason | First response |
| --- | --- |
| `PENDING` with `Priority` or `Resources` | Wait for capacity. Avoid duplicate submissions. |
| `PartitionTimeLimit`, `BadConstraints` or `DependencyNeverSatisfied` | Check the partition limit, node constraints or upstream job. [Review the pending job](failure-recovery.md#stage-3-the-job-is-pending) before deciding whether to replace it. |
| `QOSMaxJobsPerUserLimit` | Check the site’s concurrent-job limit and other jobs under your account. |
| `OUT_OF_MEMORY` | [Check peak memory and step limits](#the-job-ran-out-of-memory) before resizing the job. |
| `TIMEOUT` | Compare elapsed time with `x-slurm.time`. For companion servers, check `x-slurm.complete_on` so they stop with the driver. |
| `NODE_FAIL` or `PREEMPTED` | Check for a requeue and a usable checkpoint before restarting. Review [resume settings](artifacts-and-resume.md#resume-aware-runs). |

**Exit 127** usually means an executable was missing inside the container
or on the host. **137** indicates `SIGKILL` in the usual shell convention.
Check memory and shutdown grace periods. **143** indicates `SIGTERM`.
Look for cancellation, a time limit or normal `complete_on` teardown.

### The job ran out of memory

When Slurm reports `OUT_OF_MEMORY`, check its accounting records. Replace
`12345` with the affected job ID. This queries Slurm without running the
job again.

```bash
hpc-compose stats -f compose.yaml --job-id 12345 --accounting
```

Look for `max rss`, the highest reported resident memory value across the
accounting rows. This is a peak for one row, so several processes together
can exceed the job’s memory limit even if this number looks small. A dash
means the value is unavailable.

Check `x-slurm.mem` or `mem_per_gpu` and any limits on the failing step.
Consider a smaller batch or a larger memory request for the next run.

<a name="readiness-issues"></a>

## Services never become ready

Inspect the configured probe for the affected service. Replace `api` with
its name. This prints the target without running the probe.

```bash
hpc-compose doctor readiness -f compose.yaml --service api
```

Compare the target with the service log. Check the host, port, log
pattern and timeout. If services start too soon, check `depends_on`.

- A plain list means `service_started`. It only waits for startup.
- Use `service_healthy` with an observed readiness signal. If the port opens
  too early, try an HTTP response or a log message. A fixed sleep only
  measures elapsed time.
- Use `service_completed_successfully` for a one-time step that must exit
  successfully before the next service starts.

<details>
<summary>Run the probe from this machine</summary>

Only run an active check against an approved target reachable from the
current host. This may contact the service. It does not start the service,
prepare images or submit a job.

```bash
hpc-compose doctor readiness -f compose.yaml \
  --service api --run
```

For a log probe, point at the actual file from the tracked job. Replace
the example path with the one from `status`.

```bash
hpc-compose doctor readiness -f compose.yaml \
  --service api --run --log-file ./api.log
```

</details>

<a name="missing-results"></a>

## My results are missing

A completed job can leave `export_dir` empty. Check the
[artifact manifest](export-results.md#1-check-what-the-job-collected),
collection policy and source paths. Use `artifacts` to copy collected files.
`pull` only prints a transfer command.

If a previously working path has disappeared, check
`hpc-compose workspace status` for expiry. Follow the site’s
[workspace policy](workspaces.md) and move recovered results to durable
storage.

<a name="development"></a>

## Local development or a smoke test fails

- **Local mode is unsupported.** Use Linux with Pyxis/Enroot or Apptainer.
  On macOS, preview the job locally and use a
  [development cluster](local-slurm-dev-cluster.md) from a source checkout
  or [submit remotely](remote-submission.md).
- **`dev` finds no source folders.** Mount a host directory or use
  `--watch-paths ./src`. Files, missing paths, cache paths and
  container-only paths don’t provide watchable source directories.
- **`logs --tmux` fails.** Check the `tmux` installation and
  `--tmux-bin`. In a non-interactive shell, `--no-attach` creates a
  session without attaching to it.
- **The smoke test times out.** Check the failed phase and service reason
  in JSON output. Use a finite command with bounded readiness timeouts.
  Every service with readiness must become healthy and complete
  successfully, including ignored sidecars. A new `test --submit` uses
  compute quota.

## Preview a run

Check your fix without downloading images, submitting a job or writing a
script.

```bash
hpc-compose --offline plan -f compose.yaml --tree --quiet
```

For a full script, the following preview writes or replaces an owner-only
`hpc-compose.sbatch` beside the compose file. It can contain credentials.
This static check skips preflight and image preparation.

```bash
hpc-compose --offline up --dry-run -f compose.yaml
```

## Clean old tracked runs

[Review the cleanup preview](cache-management.md#clean-up-old-tracked-runs)
only after saving the logs, checkpoints and results you need.

## Related Docs

- [Recover a failed job step by step](failure-recovery.md)
- [Watch services and logs](watch.md)
- [Develop and test locally](development-workflow.md)
- [Slurm and container basics](slurm-container-basics.md)
- [HAICORE at KIT](haicore-guide.md)
