<a name="worked-failure-recovery"></a>

# Walkthrough: debug a failed job

This walkthrough traces a realistic failure from start to finish: a Python HTTP service starts cleanly, but its readiness check times out and the job fails. You will see how each command narrows down the cause and how to recover diagnostic files from the failed run.

> **Troubleshooting a real failure right now?** Jump straight to the symptom table in [Troubleshoot a run](troubleshooting.md).

## The scenario

Imagine you wrote a small Python service that writes a diagnostic file to `/hpc-compose/job/diagnostics/python.txt` (the per-job shared directory mounted into every container at `/hpc-compose/job`), listens on HTTP for 45 seconds, and exits. Your first draft had three classic mistakes:

```yaml
# Three common mistakes in the initial draft (fixed in the full file below):
slurm:
  cache_dir: /tmp/hpc-compose-cache   # 1. Node-local! Compute nodes cannot read /tmp on login node.
services:
  api:
    ports: ["8000:8000"]              # 2. Unsupported Docker Compose key.
    # Server binds port 8001, while readiness checks port 8000!  # 3. Port mismatch.
```

Below is the **corrected** `compose.yaml` with all three issues fixed. Save it in an empty folder if you want to test the offline commands yourself (set `CACHE_DIR` to a shared cluster directory before running on a login node):

```yaml
name: recovery-demo

runtime:
  backend: pyxis

slurm:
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
      timeout: 30
```

<a name="stage-1-invalid-field"></a>

## 1. Validation catches an unsupported Compose field

On the initial draft, `validate` rejected `services.api.ports`. Because services in one Slurm node share the compute node's network directly, there is no Docker port-publishing table: the server simply binds its own port. Removing `ports:` while keeping `readiness.port: 8000` fixes validation:

```bash
hpc-compose --offline validate -f compose.yaml --strict-env --quiet
```

Look for `spec is valid`. If it reports a missing variable, export `CACHE_DIR` in your shell and re-run. (To access a running service from your laptop browser later, use `hpc-compose reach` — see [Start a notebook or IDE](notebook.md).)

<a name="stage-2-preflight-finds-node-local-storage"></a>

## 2. Preflight flags node-local cache storage

Next, `preflight` flagged `cache_dir: /tmp/hpc-compose-cache`. The login node can write to `/tmp`, but compute nodes have their own separate `/tmp` and cannot see prepared images stored there. Pointing `CACHE_DIR` at a shared filesystem resolves the warning:

```bash
hpc-compose preflight --strict -f compose.yaml
```

Preflight may query Slurm, create the cache directory, and write a temporary test file, without submitting a job. If you want to verify visibility from an actual compute node as well, add `--fs-probes` (this submits a short probe job; its default 120-second timeout can be adjusted with `HPC_COMPOSE_FS_PROBE_TIMEOUT_MS`).

<a name="stage-3-the-job-is-pending"></a>

## 3. The job stays `PENDING` in the queue

**Only submit when you intend to spend compute quota.** Submit the job and note the returned job ID (we use `12345` below — substitute your own ID):

```bash
hpc-compose up --detach -f compose.yaml
```

Check its status:

```bash
hpc-compose status -f compose.yaml --job-id 12345
```

If status shows `PENDING` with reason `Resources` or `Priority`, Slurm accepted the job and is waiting for free nodes — wait instead of submitting a duplicate job. If the reason is a configuration problem (`PartitionTimeLimit`, `BadConstraints`, or `DependencyNeverSatisfied`), check [`cancel` vs `down`](runbook.md#cancel-or-down), cancel the stuck job, fix the spec, and resubmit.

<a name="stage-4-runtime-and-readiness-disagree"></a>

## 4. The service starts, but readiness times out

In our scenario, the job reached `RUNNING`, then failed after 30 seconds because the readiness probe timed out. Run `debug` to see Slurm state, batch output, and service logs together:

```bash
hpc-compose debug -f compose.yaml --job-id 12345
```

The service log printed `Listening on 8001`. Now inspect what the readiness probe was actually checking (this command is local and does not submit anything):

```bash
hpc-compose doctor readiness -f compose.yaml --service api
```

It reports that the TCP probe waited on port `8000`, while the server listened on `8001`. Matching both to `8000` (as in the corrected YAML above) lets the readiness probe pass so the job finishes with `COMPLETED`.

<a name="stage-5-recover-on-failure-artifacts"></a>

## 5. Recover diagnostic files from the failed attempt

Because `slurm.artifacts.collect` was set to `on_failure`, the supervisor collected `/hpc-compose/job/diagnostics/python.txt` automatically during failure teardown. Check that the artifact manifest exists for the **failed** job ID:

```bash
hpc-compose status -f compose.yaml --job-id 12345 --verify
```

Once verification confirms the artifact manifest is present, export the files to your local `export_dir`:

```bash
hpc-compose artifacts -f compose.yaml --job-id 12345 --tarball
```

Inspect `recovered/12345/diagnostics/python.txt` and `recovered/12345/default.tar.gz`. If expected files are missing, see [Missing results](troubleshooting.md#missing-results). Keep the job directory and any live checkpoints until you confirm your exported copy is complete.

## What each step taught us

- **`validate`** caught the unsupported `ports:` field offline before touching the cluster.
- **`preflight`** caught the node-local `/tmp` cache path before wasting a job submission.
- **`status`** distinguished normal queue wait (`Resources`) from misconfigured resource requests.
- **`debug` + `doctor readiness`** pinpointed the port mismatch between the server log and the readiness probe.
- **`artifacts`** recovered diagnostic files from the failed job because `slurm.artifacts` was configured ahead of time.

## Related Docs

- [Troubleshoot a run](troubleshooting.md)
- [Export results](export-results.md)
- [Watch services and logs](watch.md)
- [Production checklist](production-readiness.md)
