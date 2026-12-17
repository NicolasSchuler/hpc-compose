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
- [The first image download is slow or times out](#slow-image-pull)
- [Disk quota exceeded or no space left on device](#disk-full)
- [SSH fails or my remote job can’t see the project](#remote-access)
- [Slurm rejects the job as soon as I submit it](#sbatch-rejected)
- [My job stays pending or stops early](#scheduler)
- [The container can’t see the GPU](#gpu-not-visible)
- [I can’t open a service port from my laptop](#port-unreachable)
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
  login node provides [Pyxis](glossary.md#pyxis) and the required module is loaded. Otherwise
  [choose a supported runtime](runtime-backends.md).
- **Cache path warning**. Choose writable shared storage visible to the
  login and compute nodes. Set `slurm.cache_dir` or the profile’s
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

**Enroot reports `Stale file handle` while creating a [squashfs](glossary.md#squashfs) image.**
Extraction on NFS, Lustre or GPFS can fail. Point only the temporary
extraction directory at node-local storage with `slurm.enroot_temp_dir`,
`cache.enroot_temp_dir` or `HPC_COMPOSE_ENROOT_TEMP_DIR`. Keep the final
image in the [shared cache](files-and-directories.md#cache-directory).

**Missing mount or symlink target.** Resolve relative paths from the
compose file’s folder. A symlink pointing outside a mounted directory also
needs its target mounted. If `prepare.mounts` fails on network storage, try
preparing dependencies only and mounting source at runtime through
`volumes`. See [the development examples](examples.md).

<a name="slow-image-pull"></a>

## The first image download is slow or times out

**Cause.** The first run downloads each image from the registry and
converts it to a single image file in the
[cache directory](glossary.md#cache-directory). Large images (for example
CUDA or PyTorch) can take many minutes. Later runs reuse the cached file.

**Fix.** Download and build the images ahead of time on the login node.
This contacts the registry and writes to the cache. It submits no job.

```bash
hpc-compose prepare -f compose.yaml
```

- Run it inside `tmux` or `screen` so a dropped SSH connection doesn’t
  stop it.
- Add `--prepare-verbose` to `up` to see the raw download output.
- Put `slurm.cache_dir` on shared storage so every job and teammate on the
  project reuses the same images instead of downloading them again.
- When `prepare` finishes, `up` finds the images in the cache and skips the
  download.

<a name="disk-full"></a>

## Disk quota exceeded or no space left on device

**Cause.** Image files are large. By default the cache lives in
`$HOME/.cache/hpc-compose/`, and home directories often have small quotas.
Old images, logs and run folders also add up over time.

**Fix.** First see how much the cache holds.

```bash
hpc-compose cache list
```

Preview which images older than 14 days would be removed. Nothing is
deleted.

```bash
hpc-compose cache prune --age 14 --dry-run
```

If the list looks right, run the same command with `--yes` in place of
`--dry-run`. A pruned image is downloaded again the next time a job needs it.

- **Home is full.** Move the cache off your home directory. Set
  `slurm.cache_dir` to project or scratch storage that the login and compute
  nodes can both see. Never use `/tmp`, because compute nodes can’t see it.
- **Scratch or project space is full.** If your site uses
  [workspaces](workspaces.md), `hpc-compose workspace status` shows the
  workspace path and expiry date. Check its usage with your site’s quota
  tool, and move finished results to long-term storage.
- **Old run folders take space.** [Clean up old tracked runs](cache-management.md#clean-up-old-tracked-runs)
  after saving the logs and results you need.

<a name="remote-access"></a>

## Remote access fails

- **`Permission denied (publickey)`, host key mismatch, refused connection
  or timeout.** Verify the destination and test SSH separately. Check keys,
  ports and jump hosts in `~/.ssh/config`. Confirm unexpected host-key
  changes with your site before proceeding. See [exit code 3](exit-codes.md#code-3--preflight-and-environment).
- **Repeated or missing OTP prompt.** Check
  [`ControlMaster`](glossary.md#controlmaster), `ControlPersist` and the
  configured socket. See
  [If your login node asks for a one-time password](remote-submission.md#one-time-password).
- **Remote CLI missing or older.** Check the login node’s `PATH` and
  `~/.local/bin`. Install a matching Linux build on restricted hosts or
  when the laptop build has no published release. Review
  [remote installation options](remote-submission.md#choose-how-the-cli-gets-onto-the-login-node).
- **Part of the source tree is missing.** Check `.hpcignore`. A message
  about staging only one folder often means the compose file is nested.
  Put `.hpc-compose/settings.toml` at the project root and review
  [what will be synced](remote-submission.md) before the next submission.

<a name="sbatch-rejected"></a>

## Slurm rejects the job as soon as I submit it

**Symptom.** `up` stops at submission with a message like one of these:

```text
sbatch: error: Batch job submission failed: Invalid account or account/partition combination specified
sbatch: error: Batch job submission failed: Invalid partition name specified
sbatch: error: Batch job submission failed: Invalid qos specification
```

**Cause.** The account (the project your compute time is billed to),
[partition](glossary.md#partition) or [QOS](glossary.md#qos) in your
spec isn’t one you may use on this cluster, or the combination isn’t
allowed. Often it’s a typo or a value copied from another site. No job was
created, so nothing needs cancelling.

**Fix.** List the combinations you’re allowed to use. hpc-compose prints
these commands under the error as a hint.

```bash
sacctmgr -nP show assoc user=$USER format=Account,Partition,QOS
```

`sinfo -s` lists the partitions. Then set valid values in the `slurm`
section of your spec and submit again.

```yaml
slurm:
  account: my-project
  partition: gpu
  qos: normal
```

Leave out `partition` or `qos` to use the site’s default. You can try
these errors safely on the
[local Slurm cluster](local-slurm-dev-cluster.md#a-short-tour).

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
| `TIMEOUT` | Compare elapsed time with `slurm.time`. For companion servers, check `slurm.complete_on` so they stop with the driver. |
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

Check `slurm.mem` or `mem_per_gpu` and any limits on the failing step.
Consider a smaller batch or a larger memory request for the next run.

<a name="gpu-not-visible"></a>

## The container can’t see the GPU

**Symptom.** `nvidia-smi` fails inside the service, or your framework
reports no CUDA device.

**Cause.** A GPU is only visible when the job asks Slurm for one. Without a
GPU request, Slurm hides the devices even on a GPU node. With Apptainer or
Singularity, the container also needs GPU support turned on.

**Fix.**

1. Request GPUs in the `slurm` section, for the whole job or per service.
   Use `gpus`, `gpus_per_node`, `gpus_per_task` or your site’s `gres`
   string. See [`gres` and `gpus`](spec-reference.md#gres-and-gpus).
2. Use a partition that has GPU nodes.
3. For Apptainer or Singularity, keep `runtime.gpu: auto` (the default). It
   turns on GPU support when the job requests GPUs. Set
   `runtime.gpu: nvidia` to force it. `none` turns it off.

```yaml
runtime:
  backend: apptainer
  gpu: auto
slurm:
  partition: gpu
  gpus: 1
```

Check the request before submitting. The output should show a line such
as `#SBATCH --gpus=1`. An error saying no rendered lines map to the field
means the job asks for no GPU this way. If you use `gres` or a per-service
request, use that field name instead.

```bash
hpc-compose --offline explain --field slurm.gpus -f compose.yaml
```

Inside a running job, compare with what Slurm granted. Replace `api` and
`12345` with your service and job ID.

```bash
hpc-compose shell --service api --job-id 12345 -- nvidia-smi
```

<a name="port-unreachable"></a>

## I can’t open a service port from my laptop

**Symptom.** A web UI or API runs on a compute node, but your browser on
the laptop can’t connect.

**Cause.** Compute nodes usually can’t be reached directly from outside the
cluster. You need an SSH tunnel through the login node. Also, a server that
listens only on `127.0.0.1` accepts connections from its own node only. The
tunnel arrives from the login node, so it is refused.

**Fix.**

1. Make the service listen on all interfaces, `0.0.0.0`. For example,
   `--host 0.0.0.0` or `--ip=0.0.0.0`, depending on the program. The same
   applies when a service on another node of the job must reach it.
2. Ask hpc-compose for the tunnel command. Replace `api` with your service.

```bash
hpc-compose reach api -f compose.yaml
```

`reach` finds the compute node from the tracked job and the port from the
service’s TCP or HTTP readiness check. It prints an `ssh -L` command to run
on your laptop, and a local URL to open. It changes nothing.

- **No readiness port.** Add `--port 8888` with the port your service uses.
- **The local port is taken.** Add `--local-port 18080` and open that port.
- **Open the tunnel directly.** From the laptop project you
  [submitted remotely](remote-submission.md), add `--remote --open`.
  Press Ctrl-C to close the tunnel. The job keeps running.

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

- [Recover a failed job](failure-recovery.md)
- [Watch services and logs](watch.md)
- [Develop locally](development-workflow.md)
- [Work interactively](interactive.md)
- [Slurm and container basics](slurm-container-basics.md)
- [HAICORE at KIT](haicore-guide.md)
