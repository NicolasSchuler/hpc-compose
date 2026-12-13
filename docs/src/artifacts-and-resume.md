# Artifacts and resume

[Export results](export-results.md) to keep files from a finished job. To
continue work after an interruption, give the application a shared
[resume directory](#resume-aware-runs). To inspect a job on another machine,
[package its run records](#provenance-lineage-and-publish-safe-run-bundles).

<a name="artifacts-collection-vs-export"></a>

## Artifact collection and export

<a name="1-collection--automatic-at-teardown-compute-node"></a>

### Collection on the compute node

When [`x-slurm.artifacts`](spec-reference.md#x-slurmartifacts) is configured,
the job tries to collect the declared files during shutdown. The
`collect` policy selects all runs, successful runs or failed runs. An
abrupt stop can interrupt collection.

```text
<runtime-root>/<job-id>/artifacts/
  manifest.json
  payload/...
```

The manifest lists matches, copied paths and warnings. For a job with
resume enabled, each attempt has its own `attempts/<attempt>/artifacts/`.
The top-level path points to the latest attempt.

<a name="2-export--manual-on-demand-login-node"></a>

### Export on the login node

Run [the export steps](export-results.md) to populate `export_dir`.
Relative destinations start at the compose file’s directory.
`${SLURM_JOB_ID}` expands to the tracked job ID.

| Under `export_dir` | Contents |
| --- | --- |
| Root of the directory | Files from top-level `paths`, the reserved `default` bundle |
| `bundles/<bundle>/` | Files from a named bundle |
| `_hpc-compose/bundles/<bundle>.json` | Job ID, collection details, file paths and digests |
| `<bundle>.tar.gz` | Optional archive requested with `--tarball` |

The development build also writes `_hpc-compose/bundles/<bundle>.sha256`.
From the export directory, check the regular files and optional archives
using the recorded relative paths.

```bash
sha256sum -c _hpc-compose/bundles/*.sha256
```

If `x-slurm.artifacts.digests` was enabled, export checks available
compute-node digests before writing the final files. Review warnings for
any files that could not be hashed during shutdown.

**Before cleanup**, verify the files yourself. With an existing manifest
and configured destination, `down` attempts an export before removing the
job record and runtime files. `--no-export` skips this safeguard.
The development build keeps records on `cancel` and leaves export to you.
On 0.2.4, `cancel` also removes records.

## Resume-aware runs

Configure [`x-slurm.resume.path`](spec-reference.md#x-slurmresume) on
storage visible to every attempt. Your application must save and reload
its own checkpoint. For example, a training loop can save the model,
optimizer state and current step together, then restore them on restart.

- Container services see the shared directory at `/hpc-compose/resume`.
  Use `HPC_COMPOSE_RESUME_DIR` to locate it from the service.
- Each attempt writes runtime files under
  `<runtime-root>/<job-id>/attempts/<attempt>/`. Relative symlinks keep
  the job’s logs, metrics, artifacts, allocation, `state.json` and
  `host.json` pointed at the latest attempt when available.
- `HPC_COMPOSE_IS_RESUME` is `1` on a requeue or when the resume directory
  already has `_hpc-compose/latest.json`. Check that your checkpoint is
  complete before loading it.

## Requeue and the resume attempt counter

A scheduler requeue reruns the batch script. With resume enabled,
`HPC_COMPOSE_ATTEMPT` starts at zero and follows `SLURM_RESTART_COUNT`.
A service restart under `failure_policy` stays in the same allocation and
increments the service’s restart counter (`HPC_COMPOSE_RESTART_COUNT`
in hooks).

If site policy permits, enable [`x-slurm.requeue`](spec-reference.md#x-slurmrequeue)
to make the job eligible for requeue. Use
[`x-slurm.signal`](spec-reference.md#x-slurmsignal) to request a warning,
for example `USR1` roughly 60 seconds before the time limit. Have the
application handle that signal and save its checkpoint. Allow enough time
to finish writing before the allocation ends.

<a name="provenance-lineage-and-publish-safe-run-bundles"></a>

## Provenance and offline run bundles

**Development build.** Use `jobs export` to preserve evidence for offline
analysis. For the actual output of your application, use
[`artifacts`](export-results.md).

### What the job record keeps

- A tracked `up`, `run` or `notebook` saves the submitted script in
  `.hpc-compose/jobs/<job-id>.sbatch` and its SHA-256 digest in
  `script_sha256`. Keep that private copy secure.
- `prepare` and `up` record image hashes in the `.sqsh` or `.sif` cache
  manifest. Job records capture them as `artifact_sha256` and, when
  available, `registry_digest` under `provenance.image_digests`.
- A resumed job links to its predecessor when one can be found for the
  same resume path. Inspect the chain with `hpc-compose jobs list --lineage`.

### Package and verify a run

Replace `12345` with the tracked job ID and choose a new output directory.
This writes a directory, Workflow Run RO-Crate metadata, a compressed
archive and its checksum. It does not publish anything.

```bash
hpc-compose --offline jobs export -f compose.yaml \
  --job-id 12345 --out ./publish-bundle --ro-crate --tarball
```

Use `--jobs 12345,12346` in place of `--job-id` to keep pseudonyms
consistent across a comparison. Add `--report` for an offline HTML report.

Verify the unpacked directory before sharing or analyzing it.

```bash
hpc-compose --offline jobs export --verify ./publish-bundle
```

Look for `Bundle integrity verified` and the expected IDs. Verification
checks digests, receipt bindings, schemas, safe paths, event order and
offline replay. It cannot establish that the measured values match the
original experiment.

<details>
<summary>Which private details are omitted?</summary>

The export replaces identifying values with consistent aliases such as
`node-01`, `gpu-01`, `mig-01`, `user-01` and `account-01`. It avoids
collisions with input names, including on re-export from `--archive-root`.

The bundle excludes private launchers, `.env`, `metrics/diagnostics/`,
`gpu_processes.jsonl`, `phases/` and `control/`. Application artifacts,
logs and annotations are omitted unless explicitly requested via
`--include-artifacts`, `--include-logs` or `--include-annotations`.
Notebook logs stay private.

Review `bundle-receipt.json`, `redaction-report.json`, `SHA256SUMS` and
the actual files. [Secret redaction](secrets.md#redaction) cannot identify
every sensitive detail in application data.

</details>

## Useful commands

**Read the verified run locally.** This uses the exported directory, even
on a machine without Slurm. Replace the ID with one in the bundle.

```bash
hpc-compose --offline stats --summary \
  --job-id 12345 --archive-root ./publish-bundle
```

**Check restart settings.** Compare against the previous attempt without
preparing images or submitting.

```bash
hpc-compose up --resume-diff-only -f compose.yaml
```

**Submit with reviewed changes.** Only proceed if the saved checkpoint
works with the new configuration and you intend to use compute quota.

```bash
hpc-compose up -f compose.yaml --allow-resume-changes
```

**Submit a separate rerun.** This is an alternative launch in the
development build. It consumes quota and records a link to the specified
parent job. The default relation is `rerun`. Other choices are `resume`
and `derived`.

```bash
hpc-compose up -f compose.yaml \
  --parent-job 12345 --relation rerun
```

## Related Docs

- [Compare runs](compare-runs.md)
- [Recover a failed job](failure-recovery.md)
- [Configure artifacts](spec-reference.md#x-slurmartifacts)
- [Choose an example](examples.md)
