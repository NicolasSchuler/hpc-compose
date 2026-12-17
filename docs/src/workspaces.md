# Cluster workspaces

Many HPC sites (such as KIT's HoreKa and HAICORE) manage large shared scratch directories with the [hpc-workspace](https://github.com/holgerBerger/hpc-workspace) tools (`ws_allocate`, `ws_find`, `ws_extend`, `ws_release`, `ws_list`). Workspaces give you fast shared storage for container caches, datasets, and checkpoints, but they expire automatically if you forget to extend them.

Check whether your cluster provides `hpc-workspace` on the login node:

```bash
command -v ws_allocate ws_find ws_list
```

If those commands are installed, `hpc-compose workspace` lets you manage your project's workspace from the same CLI.

> **Current scope:** `hpc-compose workspace` runs the `ws_*` tools locally on your login node. Automatic expiry warnings during `up`/`preflight` and `--remote` support from a laptop are planned follow-ups; the commented `auto_*` and `warn_*` fields below are reserved for that phase.

## 1. Configure a workspace name

Add a `workspace` block to `.hpc-compose/settings.toml` under a profile (or under `[defaults.workspace]`):

```toml
version = 1
default_profile = "haicore"

[profiles.haicore.workspace]
name = "hpc-compose-cache"   # passed to ws_allocate / ws_find
duration_days = 30           # default lifetime for allocate / extend

# Reserved for future submit-time integration:
# auto_allocate = true
# auto_extend = true
# warn_days_left = 7
# queue_buffer_days = 2
```

Only `name` (and optionally `duration_days`) is used today. The resolved filesystem path is stored separately in `.hpc-compose/workspace-state.toml`, not in `settings.toml`.

<a name="the-four-commands"></a>

## 2. Allocate, check, extend, or release

| Command | What it does |
| --- | --- |
| `workspace status` | Read-only: finds the workspace, refreshes `.hpc-compose/workspace-state.toml`, and shows its path, remaining lifetime, and remaining extensions. |
| `workspace allocate [--duration-days <N>]` | Safe to re-run: if the workspace already exists, reports it unchanged; otherwise runs `ws_allocate` and records its path. |
| `workspace extend [--days <N>]` | Runs `ws_extend` and updates the recorded expiry date and remaining extensions. |
| `workspace release [--yes]` | Destructive: deletes the workspace after prompting (refuses while tracked jobs still reference cache or runtime state inside it). |

Check your workspace status first:

```bash
hpc-compose workspace status
```

Create the workspace if it does not exist yet:

```bash
hpc-compose workspace allocate
```

## 3. Point your cache at the workspace

After `workspace allocate` (or `workspace status`) prints the workspace path — for example `/hkfs/work/workspace/scratch/ab1234-hpc-compose-cache` — point your shared cache at a subfolder inside it:

- **In `compose.yaml`:** `slurm.cache_dir: /hkfs/work/workspace/scratch/ab1234-hpc-compose-cache/cache` (or `export CACHE_DIR=...` if your spec uses `${CACHE_DIR}`), **or**
- **In `.hpc-compose/settings.toml`:** set `dir = "..."` under `[profiles.haicore.cache]`.

See [Manage storage](cache-management.md) for how `cache_dir` is used and pruned.

## Extend or release a workspace

Renew the workspace before it expires (note that sites limit how many extensions you get):

```bash
hpc-compose workspace extend --days 30
```

**Deletes everything inside the workspace** (caches, datasets, and checkpoints). Confirm no needed files remain, clean up tracked jobs that reference it (`down` or `clean`), and release:

```bash
hpc-compose workspace release
```

In non-interactive scripts, `release` refuses without `--yes` (run `workspace status` first to verify the exact path).

All four commands accept `--profile <name>`, `--format json`, and `--ws-*-bin` executable overrides (for example `--ws-find-bin`).

## Notes on behavior and state

- **`allocate` never accidentally extends:** It checks `ws_find` first and only calls `ws_allocate` when missing.
- **Best-effort expiry display:** `status` reads `ws_list`'s remaining time directly and falls back to `"unknown"` if a site formats dates unexpectedly.
- **Safety check on `release`:** `release` refuses if any tracked job record for the active compose file still points its cache or runtime root into that workspace.
- **State file:** Resolved details are cached in `.hpc-compose/workspace-state.toml`:

```toml
version = 1

[profiles.haicore]
name = "hpc-compose-cache"
path = "/hkfs/work/workspace/scratch/ab1234-hpc-compose-cache"
expiry_epoch = 1785830400
extensions_remaining = 3
last_checked = 1783240000
```

This file is safe to delete — the next `hpc-compose workspace status` rebuilds it automatically.

## Related Docs

- [Manage storage](cache-management.md)
- [HAICORE at KIT](haicore-guide.md)
- [CLI commands](cli-reference.md#workspace-lifecycle)
