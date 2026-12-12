# Artifacts and Resume

Artifacts are collected after a run for export and provenance. Resume state is the canonical live checkpoint a later attempt loads on restart. Keep those roles separate: exported checkpoints are retrieval output, while the shared resume path is what a restarted run reads first.

## Artifacts: Collection vs. Export

Artifact handling has **two stages**, and only the first is automatic.

### 1. Collection — automatic, at teardown (compute node)

When `x-slurm.artifacts` is enabled, the in-job teardown collects the declared paths into the tracked runtime directory:

```text
<runtime-root>/<job-id>/artifacts/
  manifest.json
  payload/...
```

For resume-aware runs, the active attempt writes first under `<runtime-root>/<job-id>/attempts/<attempt>/artifacts/`; the top-level `artifacts` path is kept as the latest view.

This stage **only fills the runtime payload — it never writes to `export_dir`.**

### 2. Export — manual, on demand (login node)

Copying the collected payload into the configured `export_dir` is a separate, explicit step. Run it after the job finishes:

```bash
hpc-compose artifacts -f compose.yaml
hpc-compose artifacts -f compose.yaml --bundle checkpoints --tarball
```

> **When `export_dir` is populated:** Run `hpc-compose artifacts` explicitly after a job finishes to copy collected bundles (and optionally build `.tar.gz` archives) into `export_dir`. As a safety net against losing results before metadata removal, `hpc-compose down` automatically exports collected artifacts into `export_dir` if teardown already wrote an artifact manifest — pass `--no-export` to opt out (while `cancel` keeps the runtime root and does not export). `pull` is read-only and print-only: it emits an `rsync` command and never copies files or mutates `export_dir`. When an `export_dir` is configured, `hpc-compose` surfaces the `artifacts` step in the "Next:" hints after `up` and `status`.

`export_dir` is resolved relative to the compose file and expands `${SLURM_JOB_ID}` from tracked metadata. Named bundles are written under `<export_dir>/bundles/<bundle>/`, provenance JSON is written under `<export_dir>/_hpc-compose/bundles/<bundle>.json`, and a standard `sha256sum -c` sidecar is written under `<export_dir>/_hpc-compose/bundles/<bundle>.sha256` (covering regular files and any optional `<bundle>.tar.gz` relative to `<export_dir>`). When `x-slurm.artifacts.digests: true` is configured, teardown records compute-node SHA-256 digests in `manifest.json`, which `hpc-compose artifacts` cross-verifies before publishing.

The bundle name `default` is reserved for top-level `x-slurm.artifacts.paths`.

## Resume-Aware Runs

When `x-slurm.resume` is enabled, `hpc-compose`:

- mounts the shared resume path into every service at `/hpc-compose/resume`
- injects `HPC_COMPOSE_RESUME_DIR`, `HPC_COMPOSE_ATTEMPT`, and `HPC_COMPOSE_IS_RESUME`
- writes attempt-specific runtime outputs under `<runtime-root>/<job-id>/attempts/<attempt>/`
- keeps `<runtime-root>/<job-id>/{logs,metrics,artifacts,allocation,state.json,host.json}` pointed at the latest attempt via relative symlinks for compatibility

Use the shared resume directory for the canonical checkpoint a restarted run should load next. Treat exported artifacts as retrieval and provenance output after the attempt finishes, not as the primary live resume source.

## Requeue and the Resume Attempt Counter

When `x-slurm.resume` is configured, `HPC_COMPOSE_ATTEMPT` tracks the attempt number derived from Slurm's `SLURM_RESTART_COUNT` (scheduler requeues, **not** in-allocation per-service `failure_policy` restarts, which increment `HPC_COMPOSE_RESTART_COUNT` instead), and `HPC_COMPOSE_IS_RESUME` is set to `1` whenever a prior attempt or `_hpc-compose/latest.json` resume state already exists. That means [`x-slurm.requeue`](spec-reference.md#x-slurmrequeue) and [`x-slurm.signal`](spec-reference.md#x-slurmsignal) compose with resume with **zero** code changes:

- Enable `x-slurm.requeue: true` so Slurm re-queues the whole job after a node failure or preemption instead of killing it.
- Add `x-slurm.signal` (for example `name: USR1`, `at_seconds: 60`) so the job receives an early-warning signal before its time limit and can checkpoint into the shared resume path.
- On the requeued attempt, `SLURM_RESTART_COUNT` is one higher, `HPC_COMPOSE_IS_RESUME` is `1`, and the service reloads the latest checkpoint.

Pair `requeue` with `resume` (and usually `signal`) whenever a run may be preempted; requeue alone re-runs the batch script but a run without a resume path starts from scratch each time.

## Provenance, Lineage, and Publish-Safe Run Bundles

Every tracked submission seals additional provenance metadata so results can be audited, linked across reruns, and shared safely:

- **Sealed submitted scripts:** every tracked submission (`up`, `run`, and `notebook`) copies the exact submitted batch script to `.hpc-compose/jobs/<job-id>.sbatch` and records its lowercase SHA-256 digest (`script_sha256`) on the `SubmissionRecord`, preserving the exact scheduler-consumed bytes even when later runs overwrite the working `.sbatch` file.
- **Container image digests:** `prepare` and `up` record content-addressed SHA-256 digests (`content_digest`, plus `registry_digest` when reported) on `.sqsh`/`.sif` cache manifests, and snapshot them onto `SubmissionRecord.provenance.image_digests` as `artifact_sha256` and `registry_digest`.
- **Parent-child job lineage:** resume-aware runs automatically link to the predecessor job sharing the same `x-slurm.resume` directory (`relation: resume`), and `up --parent-job <job-id> --relation resume|rerun|derived` (default `rerun`) records explicit edges. Inspect lineage chains with `hpc-compose jobs list --lineage`.
- **Publish-safe run-bundle export (`hpc-compose jobs export`):** packages one or more tracked jobs into an `--archive-root`-replayable directory with deterministic pseudonymization (`node-01`, `gpu-01`/`mig-01`, `user-01`, `account-01`), strict allowlist exclusions (never copying `metrics/diagnostics/**`, `gpu_processes.jsonl`, `phases/`, `control/`, or `.env`, and leaving out `annotations.jsonl` unless `--include-annotations` is passed), secret redaction (credential-named keys by name; declared `secrets:` values at any length and values of credential-named variables of at least 8 characters by value, see [Use Secrets](secrets.md#redaction)), a sealed `bundle-receipt.json`, a `redaction-report.json`, and a standard `SHA256SUMS` manifest. Pass `--ro-crate` for Workflow Run RO-Crate 0.5 JSON-LD (`ro-crate-metadata.json`), `--tarball` for a deterministic `.tar.gz` + `.tar.gz.sha256`, or `--verify <DIR>` for standalone offline verification. Pseudonyms never equal a host, GPU, account, or partition name present in the input, so exporting a site whose real hostnames look like `node-01`, or re-exporting a sealed bundle via `--archive-root`, keeps every host and device distinct. `--verify` checks integrity (digests, receipt bindings, schemas, safe paths, event order); it does not prove the bundle's numbers equal the original run's.

## Useful Commands

Review resume drift, lineage, and archived results. These read only; `pull`
prints an `rsync` command without copying anything:

```bash
hpc-compose up --resume-diff-only -f compose.yaml
hpc-compose jobs list --lineage
hpc-compose --offline stats --summary --archive-root ./publish-bundle
hpc-compose pull --exported --remote -f compose.yaml
```

**Writes export bundles.** Export tracked artifacts or a publish-safe run
bundle, then verify the bundle offline:

```bash
hpc-compose artifacts -f compose.yaml --tarball
hpc-compose jobs export --job-id <job-id> --out ./publish-bundle --ro-crate --tarball
hpc-compose jobs export --verify ./publish-bundle
```

**Submits a Slurm job.** Launch despite reviewed resume drift, or record an
explicit lineage edge to an earlier job:

```bash
hpc-compose up -f compose.yaml \
  --allow-resume-changes
hpc-compose up --parent-job <job-id> \
  --relation rerun -f compose.yaml
```

## Related Docs

- [Runtime Observability](runtime-observability.md)
- [Spec Reference](spec-reference.md#x-slurmartifacts)
- [Examples](examples.md)
