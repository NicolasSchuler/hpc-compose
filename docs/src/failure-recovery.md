<a name="worked-failure-recovery"></a>

# Recover a failed job

A Python service starts, but its readiness check times out. Follow one job
from validation to recovery and see how a single port number explains the
failure. For a different symptom, [start with troubleshooting](troubleshooting.md).

> **Before you start** · This is a worked example. You can read it without
> cluster access. The YAML below includes the fixes. You can validate it
> offline without reproducing the failures or submitting a job.

## Starting point

Save this as `compose.yaml` in a new folder. Set `CACHE_DIR` to an approved
shared directory for your project. The service writes a diagnostic file,
listens on the local interface for 45 seconds, then exits. A failed job
should collect the file during shutdown.

```yaml
name: recovery-demo

runtime:
  backend: pyxis

x-slurm:
  time: "00:05:00"
  cpus_per_task: 2
  mem: 2G
  cache_dir: ${CACHE_DIR}
  artifacts:
    collect: on_failure
    export_dir: ./recovered/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/diagnostics/**

services:
  api:
    image: python:3.12-slim
    command:
      - python
      - -u
      - -c
      - |
        import os
        import platform
        from http.server import HTTPServer, SimpleHTTPRequestHandler
        from pathlib import Path
        from threading import Timer

        folder = Path("/hpc-compose/job/diagnostics")
        folder.mkdir(parents=True, exist_ok=True)
        os.chdir(folder)
        Path("python.txt").write_text(platform.python_version())
        with HTTPServer(("127.0.0.1", 8000), SimpleHTTPRequestHandler) as server:
            print("Listening on", server.server_port)
            Timer(45, server.shutdown).start()
            server.serve_forever()
    readiness:
      type: tcp
      port: 8000
      timeout_seconds: 30
```

<a name="stage-1-invalid-field"></a>

## Validation rejects a field

The first draft used Docker Compose’s `ports` field. Validation stopped
at `services.api.ports`. Services here share the host network, so the
server chooses its own port. The corrected file keeps `readiness.port`
and removes `ports`.

```bash
hpc-compose --offline validate -f compose.yaml \
  --strict-env --quiet
```

Expect `spec is valid`. If a variable is missing, check `CACHE_DIR` in
your shell. To access a supported service from another machine, review
[SSH tunneling](notebook.md) and its network requirements.

<a name="stage-2-preflight-finds-node-local-storage"></a>

## Preflight flags the cache location

An earlier attempt used a cache under `/tmp`. The login node could write
there, but compute nodes need to read the same prepared image. The
corrected path is on shared storage.

**On the login node**, preflight may query Slurm, create the cache
directory and write a temporary test file. It does not submit a job.

```bash
hpc-compose preflight --strict --format json -f compose.yaml
```

Resolve any warnings, including storage warnings, before continuing.
A [compute-node filesystem probe](production-readiness.md#shared-storage)
needs a separate allocation. Its default client deadline is 120 seconds
(`HPC_COMPOSE_FS_PROBE_TIMEOUT_MS` overrides it). On timeout the CLI
attempts to cancel the probe job and reports the retained probe directory.

<a name="stage-3-the-job-is-pending"></a>

## The job stays pending

**Only submit if you intend to use compute quota.** Check the account,
partition, runtime and time limit. If a job ID already exists, skip this
command and inspect that job.

```bash
hpc-compose up --detach --format json -f compose.yaml
```

Save the returned `job_id`. In this example it is `12345`. Substitute your
own ID in all remaining commands.

```bash
hpc-compose status --format json -f compose.yaml --job-id 12345
```

The example shows `PENDING` with reason `Resources`. Slurm accepted the job
and is waiting for capacity. Wait for the same ID to reach `RUNNING`
before looking for service logs.

If the reason is `PartitionTimeLimit`, `BadConstraints` or
`DependencyNeverSatisfied`, check the limit, constraints or prerequisite.
Review [the effect of cancellation](runbook.md#clean-up-deliberately)
before replacing the job. A second submission could leave two jobs queued.

<a name="stage-4-runtime-and-readiness-disagree"></a>

## The service starts but readiness fails

The failed job reached `RUNNING`, then stopped after the 30-second readiness
timeout. Inspect the batch and service logs. This can query Slurm and show
sensitive output.

```bash
hpc-compose debug -f compose.yaml --job-id 12345
```

The failed run logged `Listening on 8001`. Inspect the probe in the file
that was submitted. This command explains the probe without running it.

```bash
hpc-compose doctor readiness -f compose.yaml --service api
```

The probe targets port `8000`. It waited on a different port from the
server. The corrected YAML uses `8000` in both places. On a successful run,
the probe passes, the timer stops the server and the job can reach
`COMPLETED`.

<a name="stage-5-recover-on-failure-artifacts"></a>

## Recover the diagnostic file

Use the ID of the **failed** attempt. The corrected example’s successful
run skips collection because `collect` is set to `on_failure`.

```bash
hpc-compose status -f compose.yaml \
  --job-id 12345 --verify --format json
```

If `artifacts-manifest` passed, export the files. This writes to the
configured destination and can replace a previous export for that job.

```bash
hpc-compose artifacts -f compose.yaml --job-id 12345 --tarball
```

Check for `recovered/12345/diagnostics/python.txt` and `default.tar.gz`.
The file records the Python version used in the failed run. If it’s
missing, check [the collection policy and logs](troubleshooting.md#missing-results).
Keep the job directory and any live checkpoint until you have verified
your copy.

## What the sequence established

Validation caught an unsupported field. Preflight found the storage problem.
The queue reason explained the wait. Only the service log and the probe
together revealed the port mismatch. The diagnostic file survived the failed
allocation because collection was configured before submission.

## Related Docs

- [Troubleshoot another symptom](troubleshooting.md)
- [Export results](export-results.md)
- [Read service logs](watch.md)
- [Prepare for an expensive run](production-readiness.md)
