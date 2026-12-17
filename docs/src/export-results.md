# Export results

Result export happens in two stages:

1. **On the compute node (automatic at shutdown):** When `slurm.artifacts` is set in `compose.yaml`, the job copies matching files from `/hpc-compose/job/...` into its tracked run directory before the Slurm allocation ends.
2. **On the login node (on demand):** `hpc-compose artifacts` copies those collected files into your `export_dir` (optionally packed as `.tar.gz` archives with SHA-256 checksums) so they survive after you clean up the job.

> **Sharing metrics or replaying a run offline?** Use `hpc-compose jobs export` instead — see [Offline run bundles](artifacts-and-resume.md#provenance-lineage-and-publish-safe-run-bundles).

## Configure `slurm.artifacts` in `compose.yaml`

Before submitting, declare which files inside `/hpc-compose/job` should be collected and where `hpc-compose artifacts` should copy them:

```yaml
slurm:
  artifacts:
    collect: always                         # always | on_success | on_failure
    export_dir: ./results/${SLURM_JOB_ID}   # destination on the login node
    paths:                                  # default bundle
      - /hpc-compose/job/metrics.json
    bundles:                                # optional named bundles
      checkpoints:
        - /hpc-compose/job/checkpoints/**
```

Make sure your service writes outputs under `/hpc-compose/job/` (for example `/hpc-compose/job/metrics.json`). See [`slurm.artifacts`](spec-reference.md#slurmartifacts) for every option.

## 1. Check what the job collected

Run this from your project folder on the login node (replace `12345` with your job ID, or list recent IDs with `hpc-compose jobs list`):

```bash
hpc-compose status -f compose.yaml --job-id 12345 --verify
```

*(Add `--format json` if you want to parse `verification.checks` in a script.)*

Look for `artifacts-manifest` passing in the verification output. That confirms the compute node wrote the list of collected files.

<details>
<summary>What if the manifest is missing or skipped?</summary>

- If the job is still running, wait for it to finish.
- If `slurm.artifacts` was not set when the job was submitted, check the output paths your application wrote directly (editing `compose.yaml` only affects future submissions).
- If the job finished, check the batch log for an abrupt kill, and check whether `collect` matched the outcome (for example, `on_failure` skips successful runs). See [Missing results](troubleshooting.md#missing-results).

</details>

## 2. Export the files to `export_dir`

Check that `export_dir` has free space (using `${SLURM_JOB_ID}` in `export_dir` gives each run its own folder so exports do not overwrite each other):

```bash
hpc-compose artifacts -f compose.yaml --job-id 12345 --tarball
```

This writes files to `results/12345/` (using the example above):

- Top-level `paths` go directly into `results/12345/` (and `default.tar.gz` with `--tarball`).
- Named bundles go into `results/12345/bundles/<name>/` (and `<name>.tar.gz`).
- Provenance and SHA-256 checksums go into `results/12345/_hpc-compose/bundles/`.

Omit `--tarball` to save disk space, or pass `--bundle checkpoints` to export just one named bundle.

## 3. Verify your copy

Open a key output file (such as `metrics.json`) and optionally verify the generated SHA-256 checksums from inside your `export_dir`:

```bash
sha256sum -c _hpc-compose/bundles/*.sha256
```

Move or copy important exports onto durable storage before releasing a temporary cluster workspace or running `down` / `clean`.

## 4. Copy exports to your laptop

`hpc-compose pull` prints a ready-to-run `rsync` command (it never copies files automatically). Run it on the login node — or directly from your laptop with `--remote`:

```bash
hpc-compose pull -f compose.yaml --job-id 12345 --exported --into ./results-12345
```

From a laptop configured for [remote submission](remote-submission.md), add `--remote` so the printed `rsync` command reuses your active SSH ControlMaster connection:

```bash
hpc-compose pull --remote -f compose.yaml --job-id 12345 --exported --into ./results-12345
```

Review the printed command, adjust the local destination if needed, and run it on your laptop. Omit `--exported` to pull raw collected files without tarballs or export metadata.

> **Note:** For resumable training jobs, keep your live checkpoints in [`slurm.resume.path`](artifacts-and-resume.md#resume-aware-runs). Exported copies in `export_dir` are not loaded automatically by later attempts.

## Read Next

- [Save and resume](artifacts-and-resume.md)
- [Walkthrough: debug a failed job](failure-recovery.md#stage-5-recover-on-failure-artifacts)
- [Manage storage](cache-management.md#clean-up-old-tracked-runs)
