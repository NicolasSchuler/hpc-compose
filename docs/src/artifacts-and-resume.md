# Save and resume

Long jobs can hit their time limit or be [preempted](glossary.md#preemption) by higher-priority work. This guide explains how to save checkpoints across restarts, how teardown artifact collection works, and how to package run records for offline analysis.

- Want to copy finished outputs out of a job? Start with [Export results](export-results.md).
- Want to continue work across restarts or preemptions? Start with [Resume-aware runs](#resume-aware-runs) below.
- Want to share or replay telemetry offline? Jump to [Provenance and offline run bundles](#provenance-lineage-and-publish-safe-run-bundles).
- Do you use Weights & Biases or MLflow? See [Experiment trackers](#experiment-trackers-weights--biases-and-mlflow).

## Resume-aware runs

Configure a shared directory in `slurm.resume.path`, enable Slurm requeue if your site allows it, and ask Slurm to send a warning [signal](glossary.md#signal) before the time limit so your code has time to save a checkpoint:

```yaml
slurm:
  time: "04:00:00"
  requeue: true
  signal: "USR1@90s"                         # warn 90 seconds before time limit
  resume:
    path: /cluster/shared/runs/my-training   # shared storage visible to every attempt

services:
  trainer:
    image: pytorch/pytorch:2.12.1-cuda13.2-cudnn9-runtime
    command: python train.py --checkpoint-dir /hpc-compose/resume
```

Your application code is responsible for handling `USR1` (saving model, optimizer state, and step count cleanly) and reloading from `/hpc-compose/resume` when it starts again.

<a name="requeue-and-the-resume-attempt-counter"></a>

### Environment variables inside your service

| Variable | Value |
| --- | --- |
| `HPC_COMPOSE_RESUME_DIR` | Path to the shared resume directory (`/hpc-compose/resume` inside containers). |
| `HPC_COMPOSE_IS_RESUME` | `1` when Slurm requeued the job or `_hpc-compose/latest.json` already exists in the resume directory; `0` on a fresh start. Still verify your checkpoint file is complete before loading it. |
| `HPC_COMPOSE_ATTEMPT` | Attempt counter starting at `0` (tracks Slurm's `SLURM_RESTART_COUNT` across requeues). |

Each attempt writes its own runtime state under `<runtime-root>/<job-id>/attempts/<attempt>/`, and relative symlinks at `<runtime-root>/<job-id>/` always point to the latest attempt's logs, metrics, and artifacts. (In-job restarts under `failure_policy` stay inside the same allocation and instead increment `HPC_COMPOSE_RESTART_COUNT`.)

<a name="artifacts-collection-vs-export"></a>

## Artifact collection and export

<a name="1-collection--automatic-at-teardown-compute-node"></a>

### Collection on the compute node

When [`slurm.artifacts`](spec-reference.md#slurmartifacts) is configured, the in-job supervisor copies matching files during shutdown into `<runtime-root>/<job-id>/artifacts/` (or `attempts/<attempt>/artifacts/` for resume-aware runs) along with a `manifest.json` listing copied paths and any warnings. An abrupt `SIGKILL` can interrupt collection, so leave enough teardown time (`slurm.teardown_grace`).

<a name="2-export--manual-on-demand-login-node"></a>

### Export on the login node

Run [Export results](export-results.md) (`hpc-compose artifacts`) to copy collected files into `export_dir`:

| Under `export_dir` | Contents |
| --- | --- |
| Root directory | Files from top-level `slurm.artifacts.paths` (the `default` bundle) |
| `bundles/<bundle>/` | Files from a named bundle |
| `_hpc-compose/bundles/<bundle>.json` | Job ID, collection details, file paths, and digests |
| `_hpc-compose/bundles/<bundle>.sha256` | Standard `sha256sum -c` checksum list |
| `<bundle>.tar.gz` | Optional compressed archive created with `--tarball` |

If `slurm.artifacts.digests: true` was enabled, `artifacts` verifies compute-node SHA-256 digests before publishing. Remember that `down` exports collected files automatically before deleting job records, whereas `cancel` keeps the records and leaves export to you (see [`cancel` or `down`](runbook.md#cancel-or-down)).

<a name="provenance-lineage-and-publish-safe-run-bundles"></a>

## Provenance and offline run bundles

Use `hpc-compose jobs export` to package a job's metadata, metrics, and events for offline replay or publication (use `hpc-compose artifacts` for application output files).

### Automatic provenance tracking

- Every tracked `up`, `run`, or `notebook` saves an immutable copy of the submitted batch script at `.hpc-compose/jobs/<job-id>.sbatch` (the [sealed script](glossary.md#sealed-script)) and records its SHA-256 hash (`script_sha256`).
- Image builds record container hashes (`artifact_sha256` and `registry_digest`) in the submission record.
- Resumed runs automatically link to their predecessor job on the same resume path. Inspect the chain with `hpc-compose jobs list --lineage`.

### Create and verify a publish-safe bundle

Replace `12345` with your job ID and choose a new output directory. This writes a local directory with [RO-Crate](glossary.md#ro-crate) metadata, a tarball, and checksums (it does not upload anything):

```bash
hpc-compose --offline jobs export -f compose.yaml \
  --job-id 12345 --out ./publish-bundle --ro-crate --tarball
```

Pass `--jobs 12345,12346` to bundle multiple runs with consistent anonymized host/user aliases, and add `--report` to include an offline HTML report.

Verify the bundle offline before sharing:

```bash
hpc-compose --offline jobs export --verify ./publish-bundle
```

Look for `Bundle integrity verified` and the expected job IDs.

<details>
<summary>What is anonymized or omitted in exported bundles?</summary>

- Identifying names are replaced with consistent aliases (`node-01`, `gpu-01`, `mig-01`, `user-01`, `account-01`) without colliding with existing names.
- Private launcher scripts, `.env`, `metrics/diagnostics/`, `gpu_processes.jsonl`, `phases/`, and `control/` are excluded automatically.
- Application logs, artifacts, and annotations are omitted unless you opt in with `--include-logs`, `--include-artifacts`, or `--include-annotations` (notebook logs are always omitted).
- Always review `redaction-report.json` and any opt-in files before publishing — automatic [redaction](secrets.md#redaction) cannot catch arbitrary secrets printed by user code.

</details>

## Experiment trackers (Weights & Biases and MLflow)

Compute nodes often have no internet access, so a tracker that uploads during
the job can fail or hang. Let the tracker write to files instead, and upload or
view them from the login node afterwards. `hpc-compose` itself never contacts a
tracker.

In both recipes, `train.py` also prints lines such as `step=100 loss=1.42`.
[`slurm.extract`](spec-reference.md#slurmextract) reads the loss from them, so
`stats --html`, `diff --html` and `jobs trends` can show it next to the GPU
measurements.

### Weights & Biases: record offline, sync later

```yaml
name: wandb-offline
version: "2"

slurm:
  time: "04:00:00"
  gpus: 1
  cache_dir: /cluster/shared/hpc-compose-cache
  artifacts:
    collect: always                          # keep the run even if training fails
    export_dir: ./results/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/wandb/offline-run-*
  extract:
    - name: train_loss
      service: trainer
      pattern: 'step=(?P<step>[0-9]+) loss=(?P<value>[0-9.eE+-]+)'
      direction: lower_is_better

services:
  trainer:
    image: pytorch/pytorch:2.12.1-cuda13.2-cudnn9-runtime
    prepare:
      commands:
        - pip install --no-cache-dir wandb
    environment:
      WANDB_MODE: offline
      WANDB_DIR: /hpc-compose/job            # wandb adds its own wandb/ folder here
    volumes:
      - ./:/workspace
    working_dir: /workspace
    script: |
      export WANDB_RUN_ID="job-$SLURM_JOB_ID"
      python train.py
```

`WANDB_RUN_ID` names the W&B run after the Slurm job, so you can find one from
the other. The job needs no W&B API key.

After the job ends, export the collected files on the login node:

```bash
hpc-compose artifacts -f compose.yaml --job-id 12345
```

Then upload them from the login node, or from a laptop that has a copy. This
needs `wandb` installed there and a one-time `wandb login`, and it sends the run
to the W&B server:

```bash
wandb sync ./results/12345/wandb/offline-run-*
```

### MLflow: write to shared storage

Create `/cluster/shared/mlruns` once, using your own shared path. The job mounts
it at the same path, because MLflow stores absolute paths to its artifacts:

```yaml
name: mlflow-shared
version: "2"

slurm:
  time: "04:00:00"
  gpus: 1
  cache_dir: /cluster/shared/hpc-compose-cache
  extract:
    - name: train_loss
      service: trainer
      pattern: 'step=(?P<step>[0-9]+) loss=(?P<value>[0-9.eE+-]+)'
      direction: lower_is_better

services:
  trainer:
    image: pytorch/pytorch:2.12.1-cuda13.2-cudnn9-runtime
    prepare:
      commands:
        - pip install --no-cache-dir mlflow
    environment:
      MLFLOW_TRACKING_URI: file:///cluster/shared/mlruns
    volumes:
      - ./:/workspace
      - /cluster/shared/mlruns:/cluster/shared/mlruns
    working_dir: /workspace
    command: python train.py
```

In `train.py`, name the run after the job:

```python
with mlflow.start_run(run_name=f"job-{os.environ['SLURM_JOB_ID']}"):
    ...
```

Browse the runs on a machine that sees the shared storage:

```bash
mlflow ui --backend-store-uri file:///cluster/shared/mlruns
```

The MLflow page has no login by default, and other users of a login node may be
able to open it. Stop it when you are done.

- **No shared path?** Set `MLFLOW_TRACKING_URI: file:///hpc-compose/job/mlruns`
  and collect `/hpc-compose/job/mlruns` with `slurm.artifacts.paths`, as in the
  W&B recipe. Metrics open from the exported copy, but links to MLflow artifacts
  still point to the path inside the job.
- **MLflow warns about the file store?** Newer releases favor a database. Check
  the documentation of your MLflow version before you start a long project.

`slurm.extract` and `$HPC_COMPOSE_APP_METRICS_FILE` accept numbers only, so they
cannot store a tracker's run ID. Use the job ID in the run name, as above, to
connect the two.

## Useful commands

**Replay a verified bundle on any machine (no Slurm required):**

```bash
hpc-compose --offline stats --summary \
  --job-id 12345 --archive-root ./publish-bundle
```

**Check whether your edited spec changed resume-sensitive settings** (does not prepare or submit):

```bash
hpc-compose up --resume-diff-only -f compose.yaml
```

**Submit after confirming config changes are safe for your saved checkpoint** (uses compute quota):

```bash
hpc-compose up -f compose.yaml --allow-resume-changes
```

**Link a manual rerun to an earlier job** (`--relation` accepts `rerun`, `resume`, or `derived`; uses compute quota):

```bash
hpc-compose up -f compose.yaml --parent-job 12345 --relation rerun
```

## Related Docs

- [Export results](export-results.md)
- [Compare runs](compare-runs.md)
- [Walkthrough: debug a failed job](failure-recovery.md)
- [YAML fields: `slurm.artifacts`](spec-reference.md#slurmartifacts)
- [Choose an example](examples.md)
