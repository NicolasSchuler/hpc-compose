# Your first cluster job

Submit one small CPU job to check your Slurm setup. When it finishes, look
for `[app] Hello from Slurm!` in the log.

> Steps 1 and 2 work offline. Step 3 needs a Linux login node. Step 4
> submits a job and can use compute quota.

## 1. Check the CLI version

```bash
hpc-compose --version
```

This guide uses `--offline`, available from version 0.2.1. If your CLI is
older or the command is missing, [check the installation guide](installation.md).

## 2. Preview the job offline

Save [minimal-batch.yaml](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/examples/minimal-batch.yaml)
as `compose.yaml` in a **new folder**, separate from the Redis preview.
The file defines one service named `app` and sets a ten-minute time limit.

<details>
<summary>View the complete YAML</summary>

```yaml
name: minimal-batch

x-slurm:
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

In that folder, check for missing variables, review resource warnings and
preview the job. The `-f compose.yaml` flag selects this file even if you
have set `HPC_COMPOSE_FILE` for another project.

```bash
hpc-compose --offline validate -f compose.yaml --strict-env --quiet
hpc-compose --offline lint -f compose.yaml --allow-warnings --quiet
hpc-compose --offline plan -f compose.yaml --quiet
```

Look for `spec is valid` and resolve any errors. On older versions, skip
any **Next** suggestions. Check that the plan shows `minimal-batch`, one
node, the `app` service and the default `pyxis` runtime.
If your cluster uses Apptainer, Singularity or host software,
[choose the matching runtime](runtime-backends.md) and check the plan again.
For the [host runtime](runtime-backends.md#host-runtime-notes), remove
`image` and make sure the command can run on a compute node.

<details>
<summary>What if lint reports limitations?</summary>

A limitation means the CLI couldn’t check a comparison, for example because
the file omits a resource request. Run
`hpc-compose --offline lint -f compose.yaml --format json` to see the
`findings` and, on releases that provide them, `limitations`. Resolve errors
before continuing. If validation reports a missing variable, set it in your
shell and repeat the checks. The unmodified example needs no variables.

</details>

If you don’t have cluster access yet, stop here. Try
[coordinating two services offline](offline-preview.md) or explore the
[local Slurm cluster](local-slurm-dev-cluster.md) from a source checkout.

## 3. Check the cluster

**On the Linux login node**, open the project folder containing `compose.yaml`.
If you started on a laptop, copy the file to a new folder there and check
the CLI version again. Keep the project and cache on storage that the login
and compute nodes can both access.

### Choose shared storage

Ask your site for a writable cache directory. Insert this line under
`x-slurm`, aligned with `cpus_per_task`. Replace the example path with
your directory. This is also where you resolve a cache warning (`HPC004`)
from the offline check.

```yaml
  cache_dir: /cluster/shared/your-project/hpc-compose-cache
```

Use a directory your account can write to. Avoid node-local paths such as
`/tmp`, `/dev/shm` and `$TMPDIR`. If you already use a
[settings profile](files-and-directories.md#cache-directory), you can set
the cache there instead. An explicit `x-slurm.cache_dir` takes precedence.

Set your site’s account and partition if required. Check the final settings
before contacting Slurm.

```bash
hpc-compose --offline plan -f compose.yaml --format json
```

In `runtime_plan`, check that `name` is `minimal-batch`, `cache_dir` is the
shared path and `runtime.backend` is the runtime you chose. Under `slurm`,
verify the account, partition, time limit, memory and CPU request. An
unspecified account or partition can use a site default.

### Run preflight

Preflight checks local prerequisites and may query Slurm. It can create
the cache directory and write a temporary test file. It won’t submit a job.

```bash
hpc-compose preflight -f compose.yaml --strict
```

With `--strict`, warnings also stop the check. If it fails, resolve
the first reported problem and repeat the check.
See [troubleshooting](troubleshooting.md) for missing tools, runtime support
and storage errors.

A login-node check alone cannot establish that compute nodes see the same
files. The optional [compute-node storage probe](production-readiness.md#shared-storage)
uses a separate allocation. Leave it out of this first run.

## 4. Submit one job

**This step can use compute quota.** Confirm the account, partition, time
limit and CPU request. The first run may spend several minutes downloading
and preparing the Python image before submission.

```bash
hpc-compose up -f compose.yaml --detach --format json
```

Save the Slurm job ID. You can close the terminal after submission and
return to this folder later. If Slurm accepted the job but the CLI reports
`tracking_persisted: false`, check the job ID with the scheduler before
trying again. The job can still run even if local tracking failed.

If Slurm rejects the request, check the account and partition in its error
message. For a preparation error, recheck the runtime and cache in step 3.

## 5. Check status and logs

From the same project folder, check the job and service status.

```bash
hpc-compose status -f compose.yaml
hpc-compose ps -f compose.yaml
```

If the job is `PENDING`, check the queue reason and wait. A `RUNNING` job
may still be starting the service. Neither state calls for a second submission.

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

## Read Next

- [Choose an example for your workload](examples.md)
- [Watch services and logs](watch.md)
- [Submit and monitor subsequent jobs](runbook.md)
- [Prepare for longer or more expensive jobs](production-readiness.md)
