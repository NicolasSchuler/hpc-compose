# Manage the Cache and Clean Up

The resolved cache directory stores imported and prepared runtime artifacts. It comes from explicit `x-slurm.cache_dir`, then profile/default settings, then `$HOME/.cache/hpc-compose`. For real cluster runs, it must be visible from both the submission host and compute nodes; see [Execution Model](execution-model.md) for why prepared artifacts must live on shared storage.

## Choose A Cache Path

Use a project scratch, work, or shared filesystem path:

```bash
export CACHE_DIR=/cluster/shared/hpc-compose-cache
mkdir -p "$CACHE_DIR"
test -w "$CACHE_DIR"
```

You can record that path in `.hpc-compose/settings.toml` instead of every compose file:

```toml
default_profile = "dev"

[profiles.dev.cache]
dir = "<shared-cache-dir>"
```

Do not use `/tmp`, `/var/tmp`, `/private/tmp`, or `/dev/shm`. Validation may accept those strings, but `preflight` reports them as unsafe because compute nodes must reuse artifacts prepared before submission.

## Inspect Cache State

```bash
hpc-compose cache list
hpc-compose cache inspect -f compose.yaml
hpc-compose cache inspect -f compose.yaml --service app
```

Use `cache inspect` to answer:

- which artifact is being reused
- whether a prepared image came from a cached manifest
- whether a service rebuilds on every prepare because prepare mounts are present

## Staged-Input Cache (Datasets, Models, and Source Snapshots)

Staged datasets, models, and source snapshots live in content-addressed stores under the same shared cache root: `cache_dir/datasets/<key>`, `cache_dir/models/<key>`, and `cache_dir/source/<key>`. The key is derived from the input spec (its source URI and pinned revision, or working-tree content hash for source snapshots), so identical inputs are materialized once and reused on later runs. Each staged directory carries a sidecar manifest (`<key>.dataset.json`, `<key>.model.json`, or `<key>.source.json`) so `cache list` and `cache prune` cover staged inputs alongside image artifacts.

`cache`, `plan`, and `prepare` never download `hf://` inputs on the login node: `x-slurm.stage_in` entries with `hf:` sources are fetched and cached inside the Slurm job at runtime (reusing the cached directory on subsequent runs). Source snapshots are captured into `cache_dir/source/` on submission when configured.

For Apptainer/Singularity backends, cached container layers also use `<cache_dir>/apptainer-cache` (with temporary extraction controlled by `x-slurm.enroot_temp_dir`, which sets `APPTAINER_TMPDIR` and `SINGULARITY_TMPDIR` alongside `ENROOT_TEMP_PATH`).

## Prune Cache Entries

Prune old entries by age:

```bash
hpc-compose --profile dev cache prune --age 14 --yes
```

Prune artifacts not referenced by the current plan:

```bash
hpc-compose cache prune --all-unused -f compose.yaml --yes
```

Prune one cache directory directly:

```bash
hpc-compose cache prune --age 7 --cache-dir '<shared-cache-dir>' --yes
```

`--age` and `--all-unused` are mutually exclusive.

Preview the exact entries, their count, and total size without deleting anything:

```bash
hpc-compose cache prune --age 7 --cache-dir '<shared-cache-dir>' --dry-run
```

Without `--yes`, `cache prune` shows the same preview before asking for
confirmation. In a non-interactive shell (stdin or stderr not a terminal) it
refuses with exit code 2 instead of prompting.

## Clean Up Old Tracked Runs

Tracked job metadata and logs accumulate in `.hpc-compose/`. Preview disk usage and cleanup before deleting:

```bash
hpc-compose jobs list --disk-usage
hpc-compose clean -f compose.yaml --age 7 --dry-run
hpc-compose clean -f compose.yaml --age 7
```

For long-lived project directories, use deep cleanup to audit the residue that is
not covered by ordinary tracked-job selection alone:

```bash
hpc-compose clean -f compose.yaml --age 7 --deep --dry-run --disk-usage
hpc-compose clean -f compose.yaml --age 7 --deep --yes
```

`--deep` keeps the same tracked-job selection (`--age DAYS` or `--all`), and
adds unreferenced per-job enroot runtime dirs under `cache_dir/runtime/<job-id>`.
It does not prune content-addressed cache artifacts; use `cache prune` for `base/`, `prepared/`, dataset, and model cache entries.

## After Upgrading

Cache keys include the tool version, so upgrading `hpc-compose` invalidates existing cached artifacts. Expect a full rebuild on the next `prepare` or `up`. Afterward, preview unused entries against your current spec before deleting them:

```bash
hpc-compose cache prune --all-unused -f compose.yaml --dry-run
hpc-compose cache prune --all-unused -f compose.yaml
```

If multiple projects share the same cache directory, prefer `--age <days-since-upgrade> --dry-run` instead of `--all-unused` so you do not remove artifacts still referenced by another project's spec.

> **Warning:** Avoid `cache prune --age 0 --yes`. An age cutoff of `0` matches **every** cache entry (including freshly rebuilt artifacts and other projects' entries in a shared cache) and deletes them immediately without confirmation.

## Related Docs

- [Operate a Real Cluster Run](runbook.md)
- [Monitor a Run](runtime-observability.md)
- [Troubleshoot a Failed Run](troubleshooting.md)
- [Execution Model](execution-model.md)
- [CLI Reference](cli-reference.md#cache-maintenance)
