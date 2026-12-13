# Manage the Cache and Clean Up

The resolved cache directory stores imported and prepared runtime artifacts. It comes from explicit `x-slurm.cache_dir`, then profile/default settings, then `$HOME/.cache/hpc-compose`. For real cluster runs, it must be visible from both the submission host and compute nodes; see [Execution Model](execution-model.md) for why prepared artifacts must live on shared storage.

## Choose A Cache Path

Set `CACHE_DIR` to an approved path on shared storage. On the login node,
create the directory and check that you can write there.

```bash
mkdir -p "${CACHE_DIR:?Set CACHE_DIR to your shared cache}" &&
  test -w "$CACHE_DIR"
```

Export `CACHE_DIR` if your spec uses `x-slurm.cache_dir: ${CACHE_DIR}`.
Otherwise, set `x-slurm.cache_dir` directly or replace `<shared-cache-dir>`
below with the absolute path in `.hpc-compose/settings.toml`.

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
- whether a service rebuilds because its preparation inputs cannot be fingerprinted

For imported and prepared images, `present` describes the file on disk. A
`cache hit` also requires a regular sidecar manifest matching the image path,
kind and complete cache key. A failed rebuild can leave the old file without
that commit marker. In that case run `hpc-compose prepare` before using
`--skip-prepare`. Direct local image inputs do not require a sidecar.

Prepared-image keys distinguish commands, environment assignments, mount
paths and fingerprints. The first prepare after this change rebuilds prepared
images at new paths and leaves the previous files intact. A mounted symlink
tracks its target's contents. A directory containing unresolved symlinks or
links outside that directory triggers a rebuild on each prepare.

Cache manifests omit preparation command text, mount strings and environment
values. Inspection hides these fields in older manifests too. A manifest
refresh clears them on disk. Older files that have never been refreshed may
still contain those values, so keep the cache private.

## Staged-Input Cache (Datasets, Models, and Source Snapshots)

Staged datasets, models, and source snapshots live in content-addressed stores under the same shared cache root: `cache_dir/datasets/<key>`, `cache_dir/models/<key>`, and `cache_dir/source/<key>`. The key is derived from the input spec (its source URI and pinned revision, or working-tree content hash for source snapshots), so identical inputs are materialized once and reused on later runs. Each staged directory carries a sidecar manifest (`<key>.dataset.json`, `<key>.model.json`, or `<key>.source.json`) so `cache list` and `cache prune` cover staged inputs alongside image artifacts.

`cache`, `plan`, and `prepare` never download `hf://` inputs on the login node: `x-slurm.stage_in` entries with `hf:` sources are fetched and cached inside the Slurm job at runtime (reusing the cached directory on subsequent runs). Source snapshots are captured into `cache_dir/source/` on submission when configured.

Use dedicated directories for the cache and any custom `x-slurm.runtime_root`.
When they live inside the source tree, snapshots exclude those directories,
generated job state and the submitted launcher, including a custom
`--script-out` path. Authored settings in the default `.hpc-compose` directory
remain eligible for capture. If the cache or a custom runtime directory is the
source root itself, source capture reports the overlap and skips the snapshot.
List any other generated files or private inputs in `.hpcignore`.

For Apptainer/Singularity backends, cached container layers also use `<cache_dir>/apptainer-cache` (with temporary extraction controlled by `x-slurm.enroot_temp_dir`, which sets `APPTAINER_TMPDIR` and `SINGULARITY_TMPDIR` alongside `ENROOT_TEMP_PATH`).

Each prepare reserves a private Enroot extraction directory. If you redirect
scratch storage, the transient Enroot data directory or SIF sandbox also gets
its own directory per prepare. Overlapping preparations can share the same
scratch parent. The layer cache and final images stay on shared storage.

## Prune Cache Entries

> **Check your version before pruning.** The previews in this section and
> [After Upgrading](#after-upgrading) require `main`. Version 0.2.4 lacks
> `cache prune --dry-run`. If that flag is rejected, stop and use
> `hpc-compose cache list` to inspect the cache. Dropping the flag requests
> deletion.

Pruning deletes cached image artifacts and staged dataset and model entries.
Select entries either by age (`--age <days>`) or as everything the current plan
does not reference (`--all-unused`); the two are mutually exclusive.

Set `CACHE_DIR` to the absolute path of your shared cache. Preview the
selection first. This lists the exact entries, their count and total size
without deleting anything.

```bash
hpc-compose cache prune --dry-run \
  --age 7 \
  --cache-dir "${CACHE_DIR:?Set CACHE_DIR to your shared cache}"
```

**Deletes cache entries.** Prune entries older than 7 days from one cache
directory:

```bash
hpc-compose cache prune --age 7 \
  --cache-dir "${CACHE_DIR:?Set CACHE_DIR to your shared cache}"
```

**Deletes cache entries.** This alternative prunes entries older than 14
days from the `dev` profile's cache. Preview that specific selection first
with `hpc-compose --profile dev cache prune --age 14 --dry-run`.

```bash
hpc-compose --profile dev \
  cache prune --age 14
```

**Deletes cache entries that other projects may still use.** Prune everything
the current plan does not reference. In a cache shared between projects, prefer
an age cutoff (see [After Upgrading](#after-upgrading)):

```bash
hpc-compose cache prune \
  --all-unused -f compose.yaml
```

On `main` each prune shows the same preview as `--dry-run` and asks before deleting
anything. In a non-interactive shell (stdin or stderr not a terminal) it refuses
with exit code 2 instead of prompting; add `--yes` there only to a command whose
`--dry-run` output you reviewed.

## Clean Up Old Tracked Runs

Tracked job metadata and logs accumulate in `.hpc-compose/`. Check disk usage
and preview the cleanup first; neither command deletes anything:

```bash
hpc-compose jobs list --disk-usage
hpc-compose clean --dry-run --age 7 \
  -f compose.yaml
```

**Deletes tracked job state.** Remove the records, logs, and runtime
directories of tracked jobs older than 7 days. `clean` lists what it will delete
with its size and asks before deleting:

```bash
hpc-compose clean --age 7 \
  -f compose.yaml
```

For long-lived project directories, deep cleanup also audits residue that
ordinary tracked-job selection does not cover. Preview it; this deletes nothing:

```bash
hpc-compose clean --dry-run --deep \
  --age 7 --disk-usage \
  -f compose.yaml
```

**Deletes tracked job state and per-job runtime directories.** Run the deep
cleanup you previewed. It shows the same list and asks before deleting:

```bash
hpc-compose clean --deep --age 7 \
  -f compose.yaml
```

In a non-interactive shell `clean` refuses to delete without `--yes`; add it
only to a command whose `--dry-run` output you reviewed.

`--deep` keeps the same tracked-job selection (`--age DAYS` or `--all`), and
adds unreferenced per-job enroot runtime dirs under `cache_dir/runtime/<job-id>`.
It does not prune content-addressed cache artifacts; use `cache prune` for `base/`, `prepared/`, dataset, and model cache entries.

## After Upgrading

Cache keys include the tool version, so upgrading `hpc-compose` invalidates
existing cached artifacts. Expect a full rebuild on the next `prepare` or
`up`. On `main`, preview the entries your current spec no longer uses
without deleting anything. [Check your version first](#prune-cache-entries).

```bash
hpc-compose cache prune --dry-run \
  --all-unused -f compose.yaml
```

**Deletes cache entries.** Remove those unused entries after the same preview
and a confirmation prompt:

```bash
hpc-compose cache prune \
  --all-unused -f compose.yaml
```

If multiple projects share the same cache directory, prefer `--age <days-since-upgrade> --dry-run` instead of `--all-unused` so you do not remove artifacts still referenced by another project's spec.

> **Warning:** Avoid `cache prune --age 0 --yes`. An age cutoff of `0` matches **every** cache entry (including freshly rebuilt artifacts and other projects' entries in a shared cache) and deletes them immediately without confirmation.

## Related Docs

- [Operate a Real Cluster Run](runbook.md)
- [Monitor a Run](runtime-observability.md)
- [Troubleshoot a Failed Run](troubleshooting.md)
- [Execution Model](execution-model.md)
- [CLI Reference](cli-reference.md#cache-maintenance)
