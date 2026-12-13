# Export results

Save the files your job collected at shutdown. For an offline report or
a replay of the run itself, use
[run bundles](artifacts-and-resume.md#provenance-lineage-and-publish-safe-run-bundles).

> **Before you start** · Use the login node and project folder that hold the
> job record. The submitted YAML needs
> [`x-slurm.artifacts`](spec-reference.md#x-slurmartifacts). Step 1 may
> query Slurm. Step 2 writes files without submitting another job.

## 1. Check what the job collected

Replace `12345` with the job ID from submission. If you have lost it, use
`hpc-compose jobs list` in the same project.

```bash
hpc-compose status -f compose.yaml \
  --job-id 12345 --verify --format json
```

In `verification.checks`, look for `artifacts-manifest`. A `passed` result
means the list of collected files exists. You still need to check which
files it contains.

<details>
<summary>What if the check was skipped or the manifest is missing?</summary>

- If the job is still running, wait for it to finish.
- If export was disabled, look for output in the application’s own storage.
  Adding artifact settings now only affects future jobs.
- If the job finished, check its batch log for an interrupted shutdown.
  Compare the outcome with the collection policy. For example,
  `on_failure` skips successful runs. Keep the working directory while
  you [investigate missing files](troubleshooting.md#missing-results).

</details>

## 2. Export the files

The job collected files in its working directory. Export copies them to
the `export_dir` from the submitted YAML. Check that destination for free
space and any files you need to keep. Export can replace existing files.
A path such as `./results/${SLURM_JOB_ID}` gives each job its own folder.

```bash
hpc-compose artifacts -f compose.yaml \
  --job-id 12345 --tarball
```

Check `export dir`, `exported paths` and any warnings. With the destination
above, look in `results/12345/` next to the compose file. You should find
the exported files and one `.tar.gz` archive per selected bundle. For
top-level `paths`, the archive is `default.tar.gz`.

Omit `--tarball` to save space or add `--bundle checkpoints` to export
only a named bundle called `checkpoints`.

## 3. Check your copy

Open a result you recognize, such as the final metrics file. In
`_hpc-compose/bundles/default.json` or the record for your named bundle,
check `job_id`, `copied_relative_paths` and any warnings. The development
build also provides [checksums](artifacts-and-resume.md#2-export--manual-on-demand-login-node).
Save the export on durable storage before releasing a workspace.

<details>
<summary>How do I copy the export to my laptop?</summary>

In the development build, run this on the login node to **print** a
transfer command for the whole export directory.

```bash
hpc-compose pull -f compose.yaml --job-id 12345 \
  --exported --into ./results-12345
```

Review the printed `rsync` command, replace `<login-node>` with your SSH
alias if needed and choose an empty local destination. Run that command
on the laptop to transfer the files. Check the copy before cleanup.

On 0.2.4, use your site’s file transfer tools with the `export dir`
from step 2. Plain `pull` points at the raw collected files and leaves
out the archives and export records.

</details>

For a job that may restart, keep the live checkpoint in
[`x-slurm.resume.path`](artifacts-and-resume.md#resume-aware-runs).
An exported copy won’t automatically be loaded on the next attempt.

## Read Next

- [Recover diagnostics after a failure](failure-recovery.md#stage-5-recover-on-failure-artifacts)
- [Package run records for offline analysis](artifacts-and-resume.md#provenance-lineage-and-publish-safe-run-bundles)
- [Clean up old tracked runs](cache-management.md#clean-up-old-tracked-runs)
