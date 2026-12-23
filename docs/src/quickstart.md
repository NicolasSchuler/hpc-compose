# Your first cluster job

Submit one small CPU job to check your [Slurm](glossary.md#slurm) setup.
When it finishes, look for `[app] Hello from Slurm!` in the log.

> **New to Slurm?** · Read [Slurm and container basics](slurm-container-basics.md),
> a 5-minute introduction.
>
> Steps 1 and 2 work offline, for example on a laptop. Step 3 needs a Linux
> [login node](glossary.md#login-node). Step 4 submits a job and can use
> [compute quota](glossary.md#quota). Step 5 checks the result.

## 1. Check the CLI version

```bash
hpc-compose --version
```

This guide needs version 0.5.0 or later. If your CLI is older or the
command is missing, [check the installation guide](installation.md).

## 2. Preview the job offline

Download the example as `compose.yaml` into a **new folder**, separate from
the Redis preview:

```bash
mkdir hello-slurm && cd hello-slurm
curl -fsSLo compose.yaml https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/v0.5.3/examples/minimal-batch.yaml
```

The file defines one service named `app` and sets a ten-minute
[time limit](glossary.md#time-limit).

<details>
<summary>View the complete YAML</summary>

```yaml
name: minimal-batch

slurm:
  job_name: minimal-batch
  time: "00:10:00"
  mem: 4G
  cpus_per_task: 2

services:
  app:
    image: python:3.11-slim
    command: python -c "print('Hello from Slurm!')"
```

</details>

In that folder, check the file for syntax errors or missing variables (`--strict-env`), review lint advice (`--allow-warnings` lets warning-only results pass), and preview the job (`--quiet` hides extra tips):

```bash
hpc-compose --offline validate -f compose.yaml --strict-env --quiet
hpc-compose --offline lint -f compose.yaml --allow-warnings --quiet
hpc-compose --offline plan -f compose.yaml --quiet
```

`lint` should report:

```text
spec passed lint
```

With `--verbose`, and in some releases also without it, `lint` adds a
`Limitations:` line. The `Limitations:` line is normal for a short example: it
means some resource checks need more fields than this file sets.

Look for `spec is valid` and fix any errors. Check that the plan shows
`minimal-batch`, one node, the `app` service and the default `pyxis`
runtime. If your cluster uses Apptainer, Singularity or software installed
on the cluster, [choose the matching runtime](runtime-backends.md) and check
the plan again. For the [host runtime](runtime-backends.md#host-runtime-notes),
remove `image` and make sure the command can run on a
[compute node](glossary.md#compute-node).

<details>
<summary>What if lint reports limitations?</summary>

A limitation means the CLI couldn’t check a comparison, for example because
the file omits a resource request. It isn’t an error. Run
`hpc-compose --offline lint -f compose.yaml --verbose` to see every finding and
limitation in plain text. Fix errors before continuing. If validation
reports a missing variable, set it in your shell and repeat the checks.
The unmodified example needs no variables.

</details>

<details>
<summary>Prefer to watch it first?</summary>

This short terminal recording shows the plan and the first lines of the batch
script. Play it with [asciinema](https://asciinema.org/):

```bash
curl -fsSLO https://nicolasschuler.github.io/hpc-compose/quickstart-demo.cast
asciinema play quickstart-demo.cast
```

</details>

If you don’t have cluster access yet, stop here. Try
[coordinating two services offline](offline-preview.md) or explore the
[local Slurm cluster](local-slurm-dev-cluster.md) from a source checkout.

## 3. Check the cluster

**On the Linux login node**, open the project folder containing `compose.yaml`.
If you started on a laptop, copy the file to a new folder there and check
the CLI version again.

### Choose shared storage

hpc-compose stores prepared container images in a
[cache directory](glossary.md#cache-directory). The login node fills it and
the compute nodes read it, so it must be on storage that both can see.

By default the cache is under your home directory. `hpc-compose preflight`
warns `cache directory defaults under HOME`, and `plan --explain` warns that
the cache directory `appears to be under HOME`. Lint reports
[`HPC004`](lint-rules.md) only when the cache is on a node-local path such as `/tmp`.

Ask your site for a writable shared directory and add it under `slurm:` as
`cache_dir` (see the complete file below). Avoid node-local paths such as
`/tmp`, `/dev/shm` and `$TMPDIR`. If you already use a
[settings profile](files-and-directories.md#cache-directory), you can set
the cache there instead. An explicit `slurm.cache_dir` takes precedence.

### Set account and partition

Many clusters require an [account](glossary.md#account) (who pays for the
compute time) and a [partition](glossary.md#partition) (which group of
nodes runs the job). Ask your site which values to use. Omit both lines if
your cluster has defaults.

After these changes, your `compose.yaml` looks like this. Replace the
example values with your own.

```yaml
name: minimal-batch

slurm:
  job_name: minimal-batch
  time: "00:10:00"
  mem: 4G
  cpus_per_task: 2
  account: my-project   # ask your site; omit if your cluster has a default
  partition: cpu        # ask your site; omit if your cluster has a default
  cache_dir: /cluster/shared/your-project/hpc-compose-cache

services:
  app:
    image: python:3.11-slim
    command: python -c "print('Hello from Slurm!')"
```

### Run preflight

Preflight checks that the tools, runtime and cache work on this login node.
It may ask Slurm about your setup, create the cache directory and write a
temporary test file. It won’t submit a job.

```bash
hpc-compose preflight -f compose.yaml --strict
```

With `--strict`, warnings also stop the check. If it fails, fix the first
reported problem and repeat the check. See
[troubleshooting](troubleshooting.md) for missing tools, runtime support
and storage errors.

## 4. Submit one job

First preview the submission. This doesn’t contact Slurm or use quota.

```bash
hpc-compose up --dry-run -f compose.yaml
```

Check the partition, time limit, memory, cache and runtime in the summary.
The preview also writes the batch script to `hpc-compose.sbatch`. Open it to
see the `#SBATCH` lines, including your account.

About the first ten lines are the `#SBATCH` header Slurm reads. The rest (more
than 2,000 lines) is generated runtime code: start order, readiness checks,
clean-up, logging and telemetry. To find the lines for one setting without
reading the whole file, run
`hpc-compose --offline explain -f compose.yaml --field slurm.time`, or
`hpc-compose render -f compose.yaml --annotate` to see every section labelled.

**The next step can use compute quota.** Submit the job:

```bash
hpc-compose up -f compose.yaml
```

`up` prepares the image, submits the job, then watches it and streams the
service logs to your terminal. The first run may spend several minutes
downloading and preparing the Python image before submission. Note the
Slurm [job ID](glossary.md#job) that `up` prints.

Press `q` (or `Ctrl-C` in line mode) to stop watching. The job keeps
running, and you can come back to it later from this folder.

If you watch until the job ends, `up` prints a short
[run receipt](run-receipt.md). Without metrics, it says
`no telemetry recorded for this run`.

<details>
<summary>Prefer to submit and return right away?</summary>

Add `--detach`. `up` submits the job, prints the job ID and returns
without watching.

```bash
hpc-compose up --detach -f compose.yaml
```

If Slurm accepted the job but the CLI reports that it couldn’t save its
tracking files, check the job ID with `squeue --me` before submitting again.
The job can still run.

</details>

If Slurm rejects the request, check the account and partition in its error
message. For a preparation error, recheck the runtime and cache in step 3.

## 5. Check status and logs

From the same project folder, check the job and service status.

```bash
hpc-compose status -f compose.yaml
hpc-compose ps -f compose.yaml
```

If the job is `PENDING`, it is waiting in the queue. `status` shows the
reason, so wait rather than submitting again. A `RUNNING` job may still be
starting the service.

Once the job finishes, read the last lines of the service log.

```bash
hpc-compose logs -f compose.yaml --service app --lines 100
```

**Success means** Slurm reports `COMPLETED`, `app` exited successfully and
the log contains this line.

```text
[app] Hello from Slurm!
```

The log is stored in `.hpc-compose/<job-id>/logs/app.log`. If the job or
log is missing, check `hpc-compose jobs list` for the expected job ID and
follow [the recovery guide](failure-recovery.md). Review logs for sensitive
values before sharing them.

## Stop a job

This example stops on its own. For a job that keeps running, such as the
Redis worker, you have two choices.

To stop the job but keep its logs and state, use `cancel`. Afterwards,
`logs`, `status` and `debug` still work.

```bash
hpc-compose cancel -f compose.yaml
```

To stop the job and clean up, use `down`. It exports any declared
artifacts, then **deletes** the job’s logs and tracked state.

```bash
hpc-compose down -f compose.yaml
```

Both commands ask for confirmation before stopping the latest job.

## Read Next

- [Choose an example](examples.md)
- [Watch services and logs](watch.md)
- [Submit a job](runbook.md)
- [Production checklist](production-readiness.md)
