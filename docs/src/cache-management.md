# Manage storage

Container images, tracked job logs, and exported results can fill a cluster home quota quickly. Use this guide to put each category on the right filesystem and clean up space safely.

## Where does disk space go?

| What | Typical location | Shared across nodes? | How to clean up |
| --- | --- | --- | --- |
| **Container image & staged-input cache** | `slurm.cache_dir` (or profile cache; defaults under `$HOME/.cache/hpc-compose`) | **Must be shared** | `hpc-compose cache prune` |
| **Tracked job metadata & logs** | `.hpc-compose/` next to `compose.yaml` | Usually shared (project dir) | `hpc-compose clean` or `down` |
| **Exported results** | `slurm.artifacts.export_dir` | Project/user storage | Managed by you |
| **Expiring site scratch** | Managed by `ws_allocate` (on sites like HAICORE/HoreKa) | Shared scratch with expiry | See [Cluster workspaces](workspaces.md) |

## Choose a shared cache path

Image preparation happens on the login node, while services run on compute nodes, so `slurm.cache_dir` must be visible from both. Avoid node-local paths (`/tmp`, `/var/tmp`, `/private/tmp`, `/dev/shm`) and small `$HOME` directories.

Create a shared cache folder on your login node and test write access:

```bash
export CACHE_DIR=/cluster/shared/your-project/hpc-compose-cache
mkdir -p "$CACHE_DIR" && test -w "$CACHE_DIR"
```

*(If your cluster uses `ws_allocate`, see [Cluster workspaces](workspaces.md) to allocate a workspace first and point `CACHE_DIR` there.)*

Then reference it in `compose.yaml` (`slurm.cache_dir: ${CACHE_DIR}`), or configure it once in `.hpc-compose/settings.toml`:

```toml
default_profile = "dev"

[profiles.dev.cache]
dir = "/cluster/shared/your-project/hpc-compose-cache"
```

## Inspect cache and job disk usage

Check what is currently cached and how much space tracked jobs use (both commands are read-only):

```bash
hpc-compose cache list
hpc-compose jobs list --disk-usage
```

To see whether your current `compose.yaml` will hit or miss the cache (and why), run:

```bash
hpc-compose cache inspect -f compose.yaml
```

## Prune old or unused cache entries

`cache prune` removes cached container images and staged dataset/model entries. Choose either `--age <days>` or `--all-unused` (they cannot be combined). **Always preview with `--dry-run` first:**

```bash
hpc-compose cache prune --dry-run --age 7 --cache-dir "$CACHE_DIR"
```

Once the preview looks right, delete those entries (it shows the same list and asks for confirmation):

```bash
hpc-compose cache prune --age 7 --cache-dir "$CACHE_DIR"
```

To prune using a settings profile's cache instead of `--cache-dir`, pass `--profile dev`:

```bash
hpc-compose --profile dev cache prune --age 14
```

To remove every cached entry not used by your current `compose.yaml` (safe when this project owns the cache; if multiple projects share one cache, prefer `--age`):

```bash
hpc-compose cache prune --all-unused -f compose.yaml
```

> **Warning:** Never run `cache prune --age 0 --yes`. An age cutoff of `0` matches **every** cache entry — including freshly built images and other projects' entries in a shared cache — and deletes them without prompting.

In non-interactive scripts, `cache prune` refuses with exit code `2` unless you pass `--yes` (only do so after reviewing the exact `--dry-run` output).

<a name="clean-up-old-tracked-runs"></a>

## Clean up old tracked runs

Tracked job records and logs accumulate in `.hpc-compose/`. Preview what is older than 7 days first:

```bash
hpc-compose clean --dry-run --age 7 -f compose.yaml
```

Then delete those finished job records and logs (`clean` asks for confirmation):

```bash
hpc-compose clean --age 7 -f compose.yaml
```

To also remove orphaned per-job Enroot runtime folders under `cache_dir/runtime/<job-id>`, add `--deep` (preview with `--dry-run --deep --disk-usage` first):

```bash
hpc-compose clean --dry-run --deep --age 7 --disk-usage -f compose.yaml
```

```bash
hpc-compose clean --deep --age 7 -f compose.yaml
```

`clean --deep` never deletes shared base/prepared images or staged datasets; use `cache prune` for those.

## After upgrading `hpc-compose`

Cache keys include the `hpc-compose` version, so upgrading triggers a rebuild on your next `prepare` or `up`. After your updated jobs succeed, preview and prune old entries:

```bash
hpc-compose cache prune --dry-run --all-unused -f compose.yaml
```

```bash
hpc-compose cache prune --all-unused -f compose.yaml
```

If multiple projects share the cache, use `--age <days-since-upgrade>` instead of `--all-unused`.

## How the cache works (advanced)

<details>
<summary>Cache hits, manifests, staged inputs, and scratch isolation</summary>

- **Cache hits vs. present files:** A `cache hit` requires both the image file on disk and its matching sidecar manifest. If a previous rebuild failed partway through, run `hpc-compose prepare` once before using `--skip-prepare`.
- **Fingerprinting:** Prepared-image keys hash your prepare commands, environment, mount paths, and mounted file contents. Unresolved symlinks or symlinks pointing outside a mounted directory force a rebuild on each `prepare`.
- **Manifest privacy:** New and refreshed cache manifests omit raw prepare command text, mount strings, and environment values. Keep older cache directories private.
- **Staged datasets, models, and source snapshots:** Stored under `cache_dir/datasets/<key>`, `cache_dir/models/<key>`, and `cache_dir/source/<key>` with sidecar manifests so `cache list` and `cache prune` manage them alongside images. `hf://` inputs in `slurm.stage_in` are fetched inside the Slurm job at runtime (never on the login node).
- **Source snapshots inside a project tree:** Keep `cache_dir` and any custom `slurm.runtime_root` in dedicated directories outside your source root (or list generated/private folders in `.hpcignore`).
- **Temporary extraction directories:** Apptainer/Singularity layer caches live under `<cache_dir>/apptainer-cache`. Redirect temporary extraction scratch on slow network filesystems with `slurm.enroot_temp_dir` (which sets `ENROOT_TEMP_PATH`, `APPTAINER_TMPDIR`, and `SINGULARITY_TMPDIR`) while keeping final images on shared storage.

</details>

## Related Docs

- [Cluster workspaces](workspaces.md)
- [Files and directories](files-and-directories.md)
- [Submit a job](runbook.md)
- [Troubleshoot a run](troubleshooting.md)
- [CLI commands: Cache maintenance](cli-reference.md#cache-maintenance)
