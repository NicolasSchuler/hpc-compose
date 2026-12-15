# Files and Directories

`hpc-compose` writes to three independent on-disk roots, and keeping them separate is deliberate. Compose-level **metadata** lives next to the compose file so tracked records travel with your project; **per-job runtime state** lives under a per-job runtime root resolved at submit time; and the **cache** is a content-addressed store shared across jobs and visible from both the login node and the compute nodes. `src/tracked_paths.rs` is the single source of truth for every leaf name documented here, so the layout below matches what tooling reads and writes exactly.

## The three roots at a glance

| Root | Default location | Set with | Scope | Holds |
| --- | --- | --- | --- | --- |
| Metadata directory | `<compose-file-dir>/.hpc-compose/` | (always next to the compose file) | Per compose-file directory | Tracked job records, locks, and latest pointers |
| Per-job runtime root | `<submit-dir>/.hpc-compose/<job-id>/` | `x-slurm.runtime_root` | Per job | Logs, metrics, artifacts, allocation files, state |
| Cache directory | `$HOME/.cache/hpc-compose/` | `x-slurm.cache_dir` | Shared across jobs | Content-addressed images, enroot caches |

The metadata directory and the *default* per-job runtime root share the same `.hpc-compose/` directory name, but they are addressed independently: the metadata root is anchored to the compose file's directory, while the runtime root is anchored to the submit directory (and is overridable). They coincide only when you submit from the directory that holds the compose file and leave `x-slurm.runtime_root` unset.

## Metadata directory

The metadata directory sits next to the compose file (`metadata_root_for` joins `.hpc-compose` onto the compose file's parent). It holds the compatible record of every submission and the latest-pointers that let follow-up commands reconnect without resubmitting.

```text
<compose-file-dir>/.hpc-compose/
├── latest.json              # most recent `up` (main) submission record
├── latest-run.json          # most recent `run` submission record
├── latest-notebook.json     # most recent `notebook` server record
├── latest*.json.lock        # persistent per-kind pointer coordination locks
├── locks/
│   └── *.up.lock            # spec-scoped invocation lock preventing concurrent `up` races
└── jobs/
    ├── <job-id>.json        # one tracked SubmissionRecord per submitted job
    ├── <job-id>.sbatch      # immutable sealed copy of exact submitted script bytes
    └── <job-id>.json.lock   # persistent per-record coordination lock
```

| Leaf | Kind | Contents |
| --- | --- | --- |
| `latest.json` | file | `SubmissionRecord` for the most recent `up` (main-kind) submission. |
| `latest-run.json` | file | `SubmissionRecord` for the most recent `run` submission. |
| `latest-notebook.json` | file | `SubmissionRecord` for the most recent tracked `notebook` submission. |
| `latest*.json.lock` | file | Persistent per-kind locks that serialize pointer publication, synchronization, repair, and removal. |
| `jobs/<job-id>.json` | file | The authoritative `SubmissionRecord` for one job, keyed by Slurm job id (persisting `overlay_files`, `script_sha256`, `lineage`, and `cluster_profile` when applicable). |
| `jobs/<job-id>.sbatch` | file | Immutable sealed copy of the exact rendered `#SBATCH` script bytes submitted for `<job-id>`, preserved across later runs. |
| `jobs/<job-id>.json.lock` | file | Persistent lock that serializes creation, validation, and destructive use of one canonical record. |

Sibling Compose files share this directory. The latest pointers describe the directory as a whole. A command scoped to a file checks the primary Compose path and submission kind against the records in `jobs/`. A newer submission from a sibling file cannot change the selection. Overlays belong to the primary file's history.

## Multi-file Compose overlays (`-f base.yaml -f site.yaml`)

Repeat `-f` / `--file` (or pass multiple paths in `HPC_COMPOSE_FILE`, or declare `compose_files = ["base.yaml", "overlays/site.yaml"]` in `.hpc-compose/settings.toml`) to layer site or experiment overrides left-to-right:

- **First-file anchoring:** the first `-f` file anchors `project_dir`, `.env`, relative `volumes`, `env_file`, `secrets.file`, default `.sbatch` path, and the `.hpc-compose/` metadata directory.
- **Field-aware merge:** mappings deep-merge; `environment` and `depends_on` normalize list and map forms and merge by key; `volumes` deduplicate/override by container target path; `command`, `entrypoint`, `x-slurm.complete_on`, and `x-slurm.metrics.collectors` replace the base list; `submit_args`, `extra_srun_args`, `x-runtime.prepare.commands`, `modules`, `env_file`, and `x-slurm.artifacts.paths` append.
- **YAML tags:** use `!reset` (delete a key from its parent mapping or reset a list via `!reset []`) and `!override` (replace a mapping or list unconditionally). Other custom YAML tags are rejected explicitly.
- **Provenance and remote staging:** `hpc-compose explain` attributes each rendered field to its winning overlay file (`source_file`); `SubmissionRecord.overlay_files` records the overlay stack so `shell --service`, `reach`, and `debug --preflight` reload the exact same layers; `lint --fix` refuses multi-file overlays so edits cannot land in the wrong file; and `--remote` requires all overlay files to live under the staged project root.

A `SubmissionRecord` carries the paths the runtime root resolves to, including `runtime_root` (the resolved `x-slurm.runtime_root` override, present only when set), `batch_log`, `batch_log_managed`, and `service_logs` (the authoritative service-name to log-path map; see [Log lifecycle](#log-lifecycle)). The current `SubmissionRecord` schema version is `3`. Records written by schema 3 persist the `runtime_root` override when one was set; older records that lack the field fall back to the default `<submit-dir>/.hpc-compose` layout when read.

## Per-job runtime root

Each job gets its own runtime root: `<runtime-root>/<job-id>/`, where `<runtime-root>` defaults to `<submit-dir>/.hpc-compose` (`runtime_root_for`) and is overridable with `x-slurm.runtime_root` (`resolve_runtime_root`). The renderer resolves this to an **absolute path at submit time and bakes it into the rendered `JOB_ROOT`**, so a running job never depends on `$SLURM_SUBMIT_DIR` being set or shared-visible at compute-node runtime. A relative `x-slurm.runtime_root` resolves against the submit directory; an absolute one is used as-is.

```text
<runtime-root>/
├── logs/
│   └── hpc-compose-%j.out        # default batch log (job-id, Slurm-expanded)
└── <job-id>/
    ├── state.json                # latest-view job state (symlink to attempts/<n>/state.json on resume runs)
    ├── host.json                 # always-on allowlisted hardware/GPU/node facts snapshot
    ├── events.jsonl              # append-only lifecycle events (symlink to attempts/<n>/events.jsonl on resume runs)
    ├── app_metrics.jsonl         # optional structured application metrics ($HPC_COMPOSE_APP_METRICS_FILE / materialized x-slurm.extract)
    ├── phases/                   # raw phase marker files written by the application (excluded from publish bundles)
    ├── annotations.jsonl         # optional local non-authoritative triage notes (excluded from publish bundles by default)
    ├── control/                  # file-based live job control (no daemon or socket)
    │   ├── stop.request          # written by `cancel --graceful` / `down --graceful`
    │   ├── stopped               # written by supervisor `cleanup()` on graceful shutdown
    │   └── restart/              # written by `restart` / `watch` `r` / `dev` + `ack-*` files
    ├── logs/
    │   └── <service-token>.log   # per-service logs, latest attempt
    ├── metrics/
    │   ├── meta.json             # sampler config, schema version, sticky degradation counters
    │   ├── coverage.jsonl        # per-interval sampler health & timeout degradation events
    │   ├── gpu.jsonl             # NVIDIA (incl. MIG) or AMD ROCm GPU telemetry
    │   ├── gpu_processes.jsonl   # per-sample GPU process attribution (excluded from publish bundles)
    │   ├── cpu.jsonl             # per-node host CPU utilization and load
    │   ├── slurm.jsonl           # sstat job-step telemetry
    │   ├── steps.jsonl           # per-step timing & exit rollups
    │   ├── diagnostics/          # raw cluster/GPU/fabric diagnostics (nodes/<node>/, excluded from publish bundles)
    │   │   └── nodes/<node>/
    │   └── gpu-node-samples/
    ├── artifacts/
    │   ├── manifest.json
    │   └── payload/
    ├── allocation/
    │   ├── primary_node
    │   ├── nodes.txt
    │   ├── service-nodelists/
    │   ├── mpi-hostfiles/
    │   └── distributed-hostfiles/
    ├── service-exits/
    ├── hooks/
    ├── .local-bin/               # local-mode helper shims (when applicable)
    └── attempts/                 # resume-aware runs: real directories; top-level entries are relative symlinks to latest attempt
        └── <n>/                  # logs/, metrics/, artifacts/, state.json, host.json, allocation/ per attempt
```

| Leaf (under `<job-id>/`) | Kind | Contents |
| --- | --- | --- |
| `state.json` | file / symlink | Latest-view job state snapshot (`job_status`, `job_exit_code`, `supervisor_pid`, `attempt`, `is_resume`, `services[]` with `healthy`, `ready_at`, `finished_at`, `stop_reason`, `restart_count`, `last_exit_code`). |
| `host.json` | file / symlink | Always-on redaction-safe hardware snapshot (node count, CPU model/cores, RAM, NVIDIA/AMD GPU inventory, driver/CUDA/ROCm versions, Slurm version). |
| `events.jsonl` | file / symlink | Append-only lifecycle events written only by the in-allocation supervisor (`seq`, `ts_unix`, `attempt`, `kind`, log byte offsets, no raw log text); read by `hpc-compose events` and exported, with node names pseudonymized, by `jobs export`. On resume-aware runs it lives in `attempts/<n>/` and the top-level entry is a symlink. |
| `app_metrics.jsonl` | file | Optional purely numeric application-reported metric rows written to `$HPC_COMPOSE_APP_METRICS_FILE` (or materialized from `x-slurm.extract` rules by `jobs export` and pinned by `app_metrics_sha256` in `bundle-receipt.json`). On resume-aware runs it lives inside `attempts/<n>/`. |
| `phases/` | dir | Raw phase marker files (`<service-token>.jsonl`) a service writes to the path in `HPC_COMPOSE_PHASE_FILE` for `x-slurm.phases`. Validated phase transitions are recorded in `events.jsonl`; the raw files are excluded from `jobs export` bundles. On resume-aware runs the directory is created inside `attempts/<n>/`. |
| `annotations.jsonl` | file | Optional local, non-authoritative triage notes. Excluded from `jobs export` bundles unless `--include-annotations` is passed; `stats --html --include-annotations` shows them in a separate panel. |
| `control/` | dir | File-based live control protocol: `stop.request` (graceful stop trigger), `stopped` (teardown completion marker), and `restart/` (per-service restart requests and `ack-<id>` responses). |
| `logs/<service-token>.log` | file | One log per service for the latest attempt; the filename is encoded (see below). |
| `metrics/meta.json` | file | Metrics collection metadata (`enabled`, `interval_seconds`, `collectors`, sticky `degraded` / `degraded_ticks` counters). |
| `metrics/coverage.jsonl` | file | Per-interval sampler coverage and `"sampler_timeout"` / fallback degradation events. |
| `metrics/gpu.jsonl` | file | Per-sample GPU metrics (NVIDIA `nvidia-smi` including MIG, or AMD `amd-smi` / `rocm-smi`). |
| `metrics/gpu_processes.jsonl` | file | Per-sample GPU process attribution (excluded from publish-safe `jobs export` bundles). |
| `metrics/cpu.jsonl` | file | Per-node host CPU utilization, core count, and load averages. |
| `metrics/slurm.jsonl` | file | Slurm `sstat` job-step statistics samples. |
| `metrics/steps.jsonl` | file | Step timing and accounting rows when recorded. |
| `metrics/diagnostics/` | dir | Best-effort raw node diagnostics (`nodes/<node>/`: `nvidia-smi topo -m`, `nvidia-smi -q`, `ibstat`, `ucx_info`, fabric env). May include site-specific host/device details and is strictly excluded from `jobs export` bundles. |
| `metrics/gpu-node-samples/` | dir | Per-node GPU sample staging files. |
| `artifacts/manifest.json` | file | Manifest describing collected artifacts and optional SHA-256 digests. |
| `artifacts/payload/` | dir | The collected artifact payload tree. |
| `allocation/primary_node` | file | Hostname of the primary allocation node. |
| `allocation/nodes.txt` | file | The full allocation node list. |
| `allocation/service-nodelists/` | dir | Per-service node lists. |
| `allocation/mpi-hostfiles/` | dir | Generated MPI hostfiles. |
| `allocation/distributed-hostfiles/` | dir | Generated distributed (torchrun-style) hostfiles. |
| `service-exits/` | dir | Per-service exit markers (`<service>.jsonl`). |
| `hooks/` | dir | Materialized prologue/epilogue/event hook scripts and their manifest. |
| `attempts/<n>/` | dir | Real per-attempt directories (`logs/`, `metrics/`, `artifacts/`, `state.json`, `host.json`, `allocation/`) for resume-aware runs; top-level entries are relative symlinks pointing to the latest attempt. |

The batch script keeps the root-level `logs/`, `metrics/`, `artifacts/`, and `state.json` as the "latest" view (it updates them to point at the most recent attempt) so status and export commands read the latest attempt without reconstructing shell logic.

### Default batch log location

When you do not set `x-slurm.output`, real submissions get a baked `--output` directive at `<runtime-root>/logs/hpc-compose-%j.out`. Note that this parent is **job-id-free** (`<runtime-root>/logs/`, not under `<runtime-root>/<job-id>/`), because Slurm opens `--output` before the script body runs, so the CLI pre-creates that directory host-side before `sbatch`. The default basename deliberately avoids `%x` so a raw job name can never become a path component; `%j` is expanded by Slurm. Setting `x-slurm.output` replaces this default entirely. Dry-run previews (`inspect`, `render`) keep the portable Slurm default instead of a baked absolute path so committed example renders stay machine-independent.

## Cache directory

The cache directory defaults to `$HOME/.cache/hpc-compose/` and is set with `x-slurm.cache_dir` (resolved with the precedence documented in [Spec Reference](spec-reference.md)). It must be visible from both the login node and the compute nodes. Image artifacts are **content-addressed**: the filename embeds a short hash of the cache key, so identical inputs reuse the same artifact across jobs and machines.

```text
<cache_dir>/
├── base/
│   ├── <hash>-<label>.sqsh        # imported base image
│   ├── <hash>-<label>.sqsh.json   # manifest sidecar
│   ├── <hash>-<label>.sqsh.json.lock  # manifest advisory-lock sidecar
│   └── <hash>-<label>.sqsh.build.lock # strict build/prune coordination lock
├── prepared/
│   ├── <hash>-<name>.sqsh         # prepared runtime image
│   ├── <hash>-<name>.sqsh.json    # manifest sidecar
│   ├── <hash>-<name>.sqsh.json.lock  # manifest advisory-lock sidecar
│   └── <hash>-<name>.sqsh.build.lock # strict build/prune coordination lock
├── enroot/                        # login-node shared enroot store
│   ├── cache/
│   ├── data/
│   └── tmp/
├── runtime/
│   └── <job-id>/                  # per-job compute-node enroot runtime cache
│       ├── cache/                 # ENROOT_CACHE_PATH
│       ├── data/                  # ENROOT_DATA_PATH
│       └── tmp/                   # ENROOT_TEMP_PATH
```

| Leaf | Kind | Contents |
| --- | --- | --- |
| `base/<hash>-<label>.sqsh` | file | A base image imported from a remote reference, named by `<short-hash>-<label>`. |
| `base/<hash>-<label>.sqsh.json` | file | Manifest tracking the cache entry. |
| `base/<hash>-<label>.sqsh.json.lock` | file | Advisory-lock sidecar that serializes concurrent manifest read-modify-write. |
| `base/<hash>-<label>.sqsh.build.lock` | file | Strict persistent lock shared by image publication and destructive pruning. |
| `prepared/<hash>-<name>.sqsh` | file | A prepared runtime image derived from a base image plus prepare steps, named by `<short-hash>-<service-name>`. |
| `prepared/<hash>-<name>.sqsh.json` | file | Manifest tracking the prepared entry. |
| `prepared/<hash>-<name>.sqsh.json.lock` | file | Advisory-lock sidecar that serializes concurrent prepared-manifest updates. |
| `prepared/<hash>-<name>.sqsh.build.lock` | file | Strict persistent lock shared by prepared-image publication and destructive pruning. |
| `enroot/cache/`, `enroot/data/`, `enroot/tmp/` | dir | The shared login-node enroot store used during host-side prepare. `enroot/tmp` is the default extraction scratch; redirect it to node-local storage with `x-slurm.enroot_temp_dir` (or `cache.enroot_temp_dir` / `HPC_COMPOSE_ENROOT_TEMP_DIR`) to avoid `Stale file handle` on shared filesystems. |
| `runtime/<job-id>/{cache,data,tmp}/` | dir | The per-job compute-node enroot runtime cache; the renderer exports `ENROOT_CACHE_PATH`/`ENROOT_DATA_PATH`/`ENROOT_TEMP_PATH` at these paths (`enroot_runtime_job_dir`). Namespaced by job id so removing it never touches the shared cache root. |

Lock sidecars carry no data and remain persistent so every process coordinates through the same inode. Builders and pruners take the strict build lock before the manifest lock; the manifest JSON next to each artifact is the persisted commit record.

## Repo staging vs cluster workspace provisioning

The three roots above are written by `hpc-compose` itself. They are **not** the same as the cluster workspaces and site storage directories your job reads and writes — those you provision yourself.

When you [submit from a laptop](remote-submission.md), `up --remote` stages
your project on the login node. **Check the CLI version before staging.**
Version 0.2.4 uses only the project directory name and can delete files in
the destination without a preview. Two projects with the same name can
share a destination. On `main` the default path includes a digest.

```text
~/.hpc-compose-remote/<project>-<hash>/   # default remote stage (or <remote_dir>/<project>-<hash>/ when settings `remote_dir` is set)
```

`<hash>` is a short digest of the local project path, so two local projects with the same directory name never share (or delete each other's) remote stage. The staged root is the **settings base**: the directory that contains `.hpc-compose/settings.toml`. Keep that file at the repo root so your whole source tree is staged. If your compose file sits in a subdirectory with no repo-root settings file, only that subdirectory is staged and the rest of your tree is hidden from the job (`hpc-compose` warns when it stages only a subdir). The stage includes project settings (`.hpc-compose/settings.toml`, `.hpc-compose/cluster.toml`) but excludes tracked job/runtime state. See [Submit From Your Laptop With `up --remote`](runbook.md#5b-submit-from-your-laptop-with-up---remote).

Staging copies your project. Provision the cluster workspace separately.
If preflight reports a missing bind source, create the file or directory
on the submission host or fix the mount path before repeating the check.
Job setup runs inside the allocation, too late to supply files needed by
preflight or image preparation. Preflight can create its own cache
directory and write a test file there.

For storage that must be visible from both the login node and compute nodes, `hpc-compose preflight -f compose.yaml --fs-probes` submits a tiny Slurm job with `sbatch --parsable`, tracks the returned job ID, and polls an atomic result file. The probe checks the cache directory, explicit runtime root, resume directory, and shared scratch path for login-to-compute visibility, compute-to-login visibility, atomic rename behavior, and compute-node filesystem headroom. The default `preflight` command stays a cheap login-node check; use `--fs-probes` only when you are on a Slurm login node and want active evidence about a shared filesystem. If the client deadline expires, hpc-compose terminates a stalled local submit process, cancels the accepted job through the resolved `scancel` binary, and retains the probe directory for diagnosis.

### Bootstrapping required directories

On the login node, [allocate or look up the workspace](workspaces.md)
and verify its path. Set `WORKSPACE` to that absolute path. Create only
the directories your spec needs, for example these four shared paths.

```bash
mkdir -p "${WORKSPACE:?Set WORKSPACE to your shared workspace}"/cache \
  "$WORKSPACE/data" "$WORKSPACE/results" "$WORKSPACE/runtime"
```

Reserve `x-slurm.setup` for steps that can wait until the allocation
starts, such as creating a job-specific subdirectory under a mounted path.

For **in-repo** directories (relative bind-mount sources such as `./results`), commit them with a `.gitkeep` so they exist and are staged, rather than relying on them being created at runtime. Use absolute cluster paths for large/scratch data that should *not* be staged, and relative in-repo paths for small inputs that travel with the project.

### Excluding files from staging (`.hpcignore`)

A repo-root `.hpcignore` adds extra excludes on top of `.gitignore` when the source tree is snapshotted (for `up`, `prepare`, and `up --remote`). It uses gitignore-style patterns, so **anchoring matters**:

- An **unanchored** directory pattern like `data/` matches that name *at any depth* — including a Python package subtree such as `src/mypackage/data/`. Excluding package source there causes `ModuleNotFoundError` at runtime.
- **Anchor artifact patterns to the repo root** with a leading slash — `/data/`, `/runs/`, `/results/` — so they only match the top-level artifact directories and never a nested package.

`hpc-compose` warns when `.hpcignore` excludes any `.py` file (the usual symptom of this mistake). To see exactly what an `.hpcignore` removes from the snapshot, set `HPC_COMPOSE_DEBUG_STAGING=1`, which lists every excluded path during staging.

## Environment variables that affect paths

`hpc-compose` both reads some path-affecting variables from your environment and sets others into the running job. The table below consolidates the relevant ones.

| Variable | Direction | Effect |
| --- | --- | --- |
| `HOME` | Read from environment | Anchors the default cache directory (`$HOME/.cache/hpc-compose`) when `x-slurm.cache_dir` is unset. |
| `SLURM_SUBMIT_DIR` | Read from environment | Now only a **preview fallback**: dry-run renders use `${SLURM_SUBMIT_DIR:-$PWD}/.hpc-compose` for `JOB_ROOT`. Real submissions bake an absolute runtime root, so the running job no longer depends on it. |
| `SLURM_JOB_ID` | Read from environment (set by Slurm) | Selects the per-job runtime root (`JOB_ROOT/<job-id>`) and the per-job enroot runtime dir (`runtime/<job-id>`); expanded into `%j` in the default batch log. |
| `ENROOT_CACHE_PATH` | Set by hpc-compose | Exported to `<cache_dir>/runtime/<job-id>/cache` in the rendered batch script. |
| `ENROOT_DATA_PATH` | Set by hpc-compose | Exported to `<cache_dir>/runtime/<job-id>/data`. |
| `ENROOT_TEMP_PATH` | Set by hpc-compose | Exported to `<cache_dir>/runtime/<job-id>/tmp` at compute-node runtime; during prepare it defaults to `<cache_dir>/enroot/tmp` unless redirected (see `HPC_COMPOSE_ENROOT_TEMP_DIR`). |
| `RUST_LOG` | Read from environment | Controls internal tracing filters. When set, it takes precedence over `-v`/`--verbose` and `--debug` defaults. |
| `HPC_COMPOSE_ENROOT_TEMP_DIR` | Read from environment | Overrides the prepare-time enroot extraction scratch (default `<cache_dir>/enroot/tmp`). Mirrors `x-slurm.enroot_temp_dir`/`cache.enroot_temp_dir`; for `up --remote` prefer the spec or settings field, because a laptop env var does not propagate over SSH. |
| `HPC_COMPOSE_PREPARE_GPU` | Read from environment | Opts prepare-time image building back into enroot's NVIDIA hook. Default is off: prepare runs CPU-only on the login node (`NVIDIA_VISIBLE_DEVICES=void`) so a CUDA image's baked GPU request does not make the hook fail where no driver is present; GPUs are injected at Slurm/Pyxis runtime instead. Set to `1`/`true`/`yes`/`on` only when the prepare host actually has a driver. |
| `HPC_COMPOSE_PREPARE_VERBOSE` | Read from environment | Streams raw prepare-tool output instead of summarized progress. `up --prepare-verbose` is the portable flag form, and is preferred for `up --remote` because a local env var does not cross SSH. |
| `HPC_COMPOSE_REMOTE_USER` | Read from environment | SSH username for `up --remote` when the destination does not already include `user@`; lower precedence than inline `user@`, higher precedence than settings and `~/.ssh/config`. |
| `HPC_COMPOSE_REMOTE_INSTALL` | Read from environment | Overrides `--remote-install` for `up --remote` (`auto`, `never`, or `force`). |
| `HPC_COMPOSE_REMOTE_INSTALL_URL` | Read from environment | Points remote auto-install at a custom installer or mirror URL. |
| `HPC_COMPOSE_REMOTE_SSH_OPTS` | Read from environment | POSIX shell-word-split extra SSH flags for `up --remote` and `--remote` follow-ups (quotes preserved, e.g. `-i "/path with spaces/id_ed25519"`). Prefer `~/.ssh/config` for persistent settings. |
| `HPC_COMPOSE_SCHEDULER_COMMAND_TIMEOUT_MS` | Read from environment | Timeout for Slurm scheduler helper commands such as queue/status probes. |
| `HPC_COMPOSE_FS_PROBE_TIMEOUT_MS` | Read from environment | Client-side deadline for the opt-in `preflight --fs-probes` Slurm allocation (default 120000 ms; valid range 1-86400000 ms). On timeout a published job ID is canceled with `scancel`, a stalled local submit process group is terminated, and the probe evidence directory is retained. |
| `HPC_COMPOSE_WATCH_REFRESH_MS` | Read from environment | Fixed scheduler/runtime-state refresh cadence for the watch UI (overrides adaptive 1 s state / 5–30 s scheduler cadence; clamped to 100–60000 ms). |
| `HPC_COMPOSE_WATCH_METRICS_REFRESH_MS` | Read from environment | Metrics refresh cadence for the watch UI (default 5000 ms, clamped to 500–600000 ms). |
| `HPC_COMPOSE_WATCH_MOUSE` | Read from environment | Enables watch UI mouse capture when set to a non-zero value. |
| `HPC_COMPOSE_FORCE_WATCH_UI` | Read from environment | Forces the alternate-screen watch UI even when terminal detection would normally fall back to line mode; intended for debugging terminal detection. |
| `HPC_COMPOSE_DISABLE_WATCH_UI` | Read from environment | Disables alternate-screen watch UI initialization even on a terminal. This takes precedence over `HPC_COMPOSE_FORCE_WATCH_UI` and makes line fallback deterministic in automation. |
| `HPC_COMPOSE_BACKEND_OVERRIDE` | Read from environment | Overrides `runtime.backend` (`pyxis`, `apptainer`, `singularity`, or `host`) without editing the compose file. |
| `HPC_COMPOSE_DEV_CONTROL_DIR` | Read from environment | Legacy fallback for the `<job-root>/control` directory used for live restart and graceful-stop requests (`CONTROL_DIR` is used automatically for all jobs). |
| `HPC_COMPOSE_DEBUG_STAGING` | Read from environment | When truthy, lists every path excluded from the source snapshot by `.hpcignore` during staging (a staged-file manifest aid for debugging ignore rules). |
| `HPC_COMPOSE_DEBUG_LOCKS` | Read from environment | When set, prints a one-line note whenever a state-file lock could not be acquired and the operation degraded to lock-free execution (diagnostic aid; normal runs stay silent). |
| `HPC_COMPOSE_SERVICE_LOG` | Set by hpc-compose | Points each service and its hooks at the in-container path of that service's log file. |
| `HPC_COMPOSE_RESUME_DIR` | Set by hpc-compose | The in-container path of the resume directory for resume-aware runs. |

During login-node prepare the same enroot variables are pointed at the shared `<cache_dir>/enroot/{cache,data,tmp}` store rather than the per-job `runtime/<job-id>` store. The persistent layer cache (`ENROOT_CACHE_PATH`) always stays under `cache_dir`, but the temporary extraction scratch (`ENROOT_TEMP_PATH`) — and, when that scratch is redirected, the transient prepare rootfs (`ENROOT_DATA_PATH`, where `enroot create` unsquashes the image before the prepared `.sqsh` is exported) — can be moved to fast node-local storage together. By default the scratch stays at `<cache_dir>/enroot/tmp`; opt in by setting `x-slurm.enroot_temp_dir` in the spec (interpolation-aware, e.g. `/tmp/${USER}-hpc-compose-enroot`), `cache.enroot_temp_dir` in `.hpc-compose/settings.toml` (project-wide default, mirroring `cache.dir`), or the `HPC_COMPOSE_ENROOT_TEMP_DIR` environment variable. Precedence is `HPC_COMPOSE_ENROOT_TEMP_DIR` > `x-slurm.enroot_temp_dir` > `cache.enroot_temp_dir` > the `<cache_dir>/enroot/tmp` default. When the scratch is left at its default the prepare rootfs stays on the shared cache (`<cache_dir>/enroot/data`); redirecting the scratch moves both the extraction scratch and the transient rootfs to separate private directories for each prepare under the node-local path. This matters on shared NFS/Lustre/GPFS home/work storage, where the extract-then-`mksquashfs` import and the `unsquashfs` create step are slow and can fail with `Stale file handle` (ESTALE); pointing the scratch at node-local `/tmp` keeps the final `.sqsh` and layer cache on the shared cache while extraction and rootfs creation happen locally. The override applies to prepare-time import only, not the compute-node runtime. `hpc-compose preflight` surfaces the resolved enroot temp path, and `hpc-compose context` shows the settings-level value. The full set of `HPC_COMPOSE_*` runtime variables injected into services (distributed, rendezvous, MPI, scratch, and hook variables) is described in [Monitor a Run](runtime-observability.md) and the feature guides.

## Cleanup scope

Different commands reap different subsets of these roots. The table is precise about what each one deletes and what it leaves intact.

| Command / mechanism | Deletes | Preserves |
| --- | --- | --- |
| `cancel` | Nothing — stops the running Slurm or local job (`scancel` or `--graceful` stop request) and leaves all tracked metadata, sealed scripts, runtime roots, and logs intact for post-mortem inspection (`logs`, `debug`, `stats`, `artifacts`). | Everything on disk. Use `down` afterward when you want to remove tracked state. |
| `down` | Cancels the job if still active, exports configured artifacts by default, and deletes the job's tracked record `jobs/<job-id>.json`, sealed script `jobs/<job-id>.sbatch`, per-job runtime root `<runtime-root>/<job-id>/`, hpc-compose-managed default batch log when `x-slurm.output` was not set, and per-job enroot dir `<cache_dir>/runtime/<job-id>/`. Repairs the latest pointers afterward. | Other jobs' records and runtime roots; user-pinned `x-slurm.output` files; the shared cache root; and `base/`/`prepared/` artifacts. |
| `clean` | The same per-job state as `down` for each reaped record (tracked record, sealed `jobs/<job-id>.sbatch`, per-job runtime root, managed default batch log, per-job enroot dir, and legacy pre-v0.2 layout files if present), selected by `--age DAYS` or `--all` (all except the newest record per submission kind for the selected primary file). | The retained records and runtime roots; user-pinned `x-slurm.output` files; the shared cache root; and content-addressed artifacts. |
| `clean --deep` | Everything ordinary `clean` selects, plus unreferenced per-job enroot runtime dirs under `<cache_dir>/runtime/<job-id>`. Use `--dry-run` to inspect the unified report before deletion. | The retained records and their runtime roots, user-pinned `x-slurm.output` files, the shared cache root, content-addressed artifacts, and per-job enroot runtime dirs still referenced by tracked records. |
| Batch teardown trap (`x-slurm.cleanup.runtime_cache`) | Only the per-job enroot runtime cache (`ENROOT_CACHE_PATH`/`DATA_PATH`/`TEMP_PATH` under `runtime/<job-id>/`), and only when the policy opts in. Default is `never`; `on_success` runs only on exit code 0; `always` runs on every clean exit and on `SIGTERM`/`SIGINT` cleanup traps. | Everything else. Because hard-killed (`SIGKILL`) or node-failed jobs cannot run the trap, host-side `down`/`clean` remain the reliable reapers of `runtime/<job-id>`. |
| `cache prune` (`--age DAYS` or `--all-unused`) | Content-addressed artifacts (`base/`, `prepared/`, `datasets/`, `models/`, and `source/` entries plus their manifest/lock sidecars) that are expired or no longer referenced, and now-empty parent directories left behind. | The cache root itself (never removed), still-referenced artifacts, and non-empty parent directories. |
| `down --purge-cache` | Only the approved, verified base and prepared images owned by this submission, in addition to the per-job teardown above. | Local input images, unverified or changed entries, and images still referenced by other tracked jobs in the project. |

Before a purge, hpc-compose checks the repository tree for other tracked references, using the Compose directory when there is no repository. It checks again after cancellation and verifies each image under its cache locks. An unreadable inventory stops the purge. A purge error leaves the submission record available for retry. This check cannot see jobs tracked in a different project or reserve an image for a submission that has yet to write its record. Avoid purging while other projects or simultaneous submissions may need the same images.

Two things to keep in mind: tracked metadata records live next to the compose file while the managed default batch log lives under `<runtime-root>/logs/`, so cleanup uses the persisted record to remove only the log hpc-compose owns; and the per-job enroot dir is namespaced by job id, so reaping it can never touch the shared cache root or another job's runtime cache.

## Log lifecycle

The **default batch log** (sbatch stdout/stderr) is `<runtime-root>/logs/hpc-compose-%j.out` unless you set `x-slurm.output` (see [Default batch log location](#default-batch-log-location)).

**Service logs** are written one-per-service under `<job-id>/logs/`. The filename is produced by a reversible token encoding of the service name: each non-alphanumeric byte becomes an `_x{hh}_` hex sequence. For example, `db.primary` (the `.` is byte `0x2e`) becomes `db_x2e_primary.log`. Do not parse these filenames by hand; the authoritative service-name to log-path map is `SubmissionRecord.service_logs`, which `logs` and `watch` read.

For **resume-aware runs**, each attempt's logs and state are preserved under `attempts/<n>/`, while the root-level `logs/`/`state.json` track the latest attempt.

Automatic size-based log rotation is **not yet implemented**. There is no `x-slurm.logs` key; cap log volume from inside your service command (for example by limiting verbosity or rotating within your own process) if a long-running service can produce unbounded output.

## Related Docs

- [Spec Reference](spec-reference.md)
- [Architecture for Contributors](architecture.md)
- [Monitor a Run](runtime-observability.md)
- [Manage the Cache and Clean Up](cache-management.md)
- [Operate a Real Cluster Run](runbook.md)
