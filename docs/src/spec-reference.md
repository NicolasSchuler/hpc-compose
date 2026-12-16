# Spec Reference

This page describes the Compose subset that `hpc-compose` accepts today. Unknown or unsupported fields are rejected unless this page explicitly says otherwise.

## How To Use This Reference

This page is intentionally complete. If you are new, start with [Quickstart](quickstart.md), [Examples](examples.md), and [Runtime Backends](runtime-backends.md), then use the table below to jump into the field group you need.

| Need | Section |
| --- | --- |
| Overall YAML shape | [Top-level shape](#top-level-shape) and [Top-level fields](#top-level-fields) |
| Formal grammar & merge rules | [Formal Language Grammar](#formal-language-grammar) |
| Shared templates and overrides | [`extends`](#extends) |
| Runtime backend choice | [`runtime`](#runtime) and [Runtime Backends](runtime-backends.md) |
| Slurm allocation settings | [`slurm`](#slurm) |
| Modules, Spack, and environment | [`modules`, `spack`, and `environment`](#modules-spack-and-environment) |
| Resource profiles | [Resource profiles](#resource-profiles) |
| Secrets | [`secrets`](#secrets) and [Secrets](secrets.md) |
| Service command, image, env, and mounts | [Service fields](#service-fields), [Image rules](#image-rules), [`command` and `entrypoint`](#command-and-entrypoint), [`environment`](#environment), [`volumes`](#volumes) |
| Startup ordering | [`depends_on`](#depends_on) and [`readiness`](#readiness) |
| Post-run contracts | [`assert`](#assert) |
| Multi-node placement and MPI | [Multi-node placement rules](#multi-node-placement-rules), [`services.<name>.slurm.placement`](#servicesnameslurmplacement), and [`services.<name>.slurm.mpi`](#servicesnameslurmmpi) |
| Prepared images | [`prepare`](#prepare) |
| Metrics, artifacts, and resume | [`slurm.metrics`](#slurmmetrics), [`slurm.artifacts`](#slurmartifacts), and [`slurm.resume`](#slurmresume) |
| Runtime env vars in services | [Allocation metadata inside services](#allocation-metadata-inside-services) |
| Unsupported Compose features | [Unsupported Compose keys](#unsupported-compose-keys) |

## Top-level shape

```yaml
name: demo
version: "2"

runtime:
  backend: pyxis

slurm:
  time: "00:30:00"

services:
  app:
    image: python:3.11-slim
    command: python -m main
```

## Top-level fields

| Field | Shape | Default | Notes |
| --- | --- | --- | --- |
| `extends` | string | omitted | Top-level authoring-only path to a base spec. The base is resolved before interpolation, validation, planning, and `config` output. |
| `name` | string | omitted | Used as the Slurm job name when `slurm.job_name` is not set. |
| `version` | string `"2"` or integer `2` | `"2"` | hpc-compose spec schema version. Omit (defaults to `"2"`) or set explicitly to `"2"`; legacy v1 specs (`version: "1"`, `x-slurm`, etc.) can be upgraded with `hpc-compose lint --migrate --dry-run`. |
| `runtime` | mapping | `backend: pyxis` | Selects the service runtime backend and GPU passthrough policy. |
| `services` | mapping | required | Must contain at least one service. Service names must match `^[A-Za-z0-9][A-Za-z0-9_.-]*$`. |
| `modules` | list of strings or `{ purge, load }` mapping | omitted | Host-side Environment Modules/Lmod setup loaded in the batch script before `slurm.setup`. |
| `spack` | absolute path string | omitted | Optional host-side Spack environment view path activated in the batch script. |
| `environment` | mapping or list of `KEY=VALUE` strings | omitted | Shared container environment defaults folded beneath every service's `env_file:` and `environment:` (never exported to the outer batch shell; use `slurm.env` for host/batch-shell exports). |
| `slurm` | mapping | omitted | Top-level Slurm allocation, host env (`slurm.env`), metrics, phases, artifacts, and lifecycle settings. |
| `secrets` | mapping | omitted | Named secret sources resolved into the interpolation map and redacted in `config`/`context` output. See [`secrets`](#secrets). |

## `extends`

`extends` is an authoring feature for sharing base specs and service templates without copying large cluster-specific blocks. It is resolved before interpolation, validation, planning, rendering, tracked metadata, and `hpc-compose config`; the effective config no longer contains any `extends` keys.

Top-level `extends` points at a base YAML file:

```yaml
extends: cluster-base.yaml

slurm:
  time: "02:00:00"

services:
  trainer:
    command: python train.py
```

Service-level `extends` supports three forms:

```yaml
services:
  api:
    extends: base-service

  worker:
    extends: service-templates.yaml

  trainer:
    extends:
      file: ml-templates.yaml
      service: gpu-worker
```

Rules:

- Top-level `extends` must be a file path string.
- A service string that looks like a YAML file path, such as `base.yaml`, `../base.yml`, or a path with a separator, uses the same service name from that file. Other strings refer to a service in the same file.
- If a YAML-looking string also names a service in the same file, the reference is ambiguous and must use a mapping: `extends: {service: worker.yaml}` selects that service, while `extends: {file: worker.yaml, service: task}` selects `task` from the external file.
- A service mapping can select `{ file, service }`; omit `file` to select a service from the same file. `service` is required in both cases.
- Extends references are recursive and cycles are rejected.
- Maps merge recursively. Sequences append base-first. Child scalars replace base scalars.
- Service `environment` and `depends_on` normalize list↔map forms before merging, so a child map overrides matching keys without dropping base list entries (and vice versa).
- Service `volumes` merge by container target, so a child mount for `/data` replaces the base mount for `/data` while unrelated base mounts are kept.
- Relative host paths in the final plan resolve against the **first** `-f` compose file (the leaf file in an `extends` chain, or the base file in a multi-file `-f base.yaml -f overlay.yaml` stack).
- A command reads each Compose document once for secret declarations, interpolation, variable diagnostics and planning. After writing a fix, `lint --fix` reads the updated file to verify it.
- Use the YAML tags `!reset` (delete/unset an inherited field) and `!override` (replace a mapping or sequence wholesale instead of merging/appending) in both `extends` and multi-file `-f` overlays (for example `command: !override ["python", "eval.py"]` or `readiness: !reset`).

**Unified `extends` and multi-file `-f` merge algebra:** In spec v2, `extends` and multi-file `-f` overlays share the exact same merge engine: both desugar shorthands per file before merging, support `!reset` and `!override`, normalize `environment` and `depends_on`, deduplicate `volumes` by container target, perform variant-aware replacement on `readiness`, `phases[*].enter`/`exit`, `placement`, and `failure_policy`, and replace `command`, `entrypoint`, `slurm.complete_on`, and `slurm.metrics.collectors` lists. See [Formal Language Grammar](#formal-language-grammar) for the normative 8-stage evaluation pipeline. Review the effective merged spec with `hpc-compose config -f child.yaml` before running it.

## `secrets`

`secrets` maps secret names to local `file:` or `env:` sources. Names must be valid interpolation variable names (`[A-Za-z_][A-Za-z0-9_]*`), and each secret must set exactly one source. Each value is resolved into the interpolation map tagged as a secret, so `${name}` works in `environment:` and is **redacted** in `config`/`context`/inspect output regardless of its name.

```yaml
secrets:
  hf_token:
    file: ./secrets/hf.txt
  db_password:
    env: DB_PASSWORD
services:
  app:
    image: redis:7
    environment:
      HF_TOKEN: ${hf_token}
```

See [Secrets](secrets.md) for the full redaction model, resolution order, and what is deferred (Vault/KMS, `/run/secrets` file mounts).

## `modules`, `spack`, and `environment`

Host-side software setup (`modules`, `spack`, and `slurm.env`) is available both at the top level and under `services.<name>`. Top-level `environment` defines shared container environment defaults folded beneath every service's `env_file:` and `environment:`.

```yaml
modules:
  - cuda/12.4
  - openmpi/5
spack: /shared/spack/views/ml
environment:
  PYTHONUNBUFFERED: "1"
slurm:
  env:
    HDF5_USE_FILE_LOCKING: "FALSE"

services:
  app:
    image: python:3.11-slim
    modules:
      purge: false
      load:
        - netcdf/4.9
    slurm:
      env:
        OMP_NUM_THREADS: "8"
```

Supported forms:

- `modules: [name, ...]` (list shorthand) or `modules: { purge: bool, load: [name, ...] }`
- `spack: /path/to/view` (absolute path string)
- `environment: { KEY: VALUE }` or `environment: ["KEY=VALUE", ...]` (container-only defaults at top level; never exported to the outer batch shell)
- `slurm.env: { KEY: VALUE }` (host/batch-shell exports, also forwarded into Pyxis containers)

Rules:

- Top-level `modules`, `spack`, and `slurm.env` render before `slurm.setup`.
- Service-level `modules`, `spack`, and `slurm.env` render immediately before that service's `srun`.
- `slurm.env` entries are exported on the host and forwarded into Pyxis containers; service-level `slurm.env` overrides top-level `slurm.env` when the same variable is set.
- Top-level `environment` provides container-only defaults at lowest precedence (`top-level environment` < `service env_file` < `service environment`).
- `spack` must be an absolute path; it prepends `bin`, `lib`, `lib64`, and Python site-package paths only when those directories exist.
- Module names in `modules` must be non-empty and must not start with `-`; `slurm.env` values must be non-empty and must not contain line breaks or null bytes (and reject job-time variables such as `${SLURM_PROCID}`).
- Modules and Spack views are host-side setup. Container filesystem visibility still requires explicit `volumes`, `slurm.mpi.host_mpi.bind_paths`, or other site-specific binds.

## Settings and lint commands

CLI behavior for the settings-aware commands (`--profile`, `--settings-file`, `context`, `validate --strict-env`, `lint`, `schema`), including lint auto-fix, lives in [CLI Reference](cli-reference.md): see [Settings-aware commands](cli-reference.md#settings-aware-commands) and [Lint rules](cli-reference.md#lint-rules). The rule table is in [Lint Rules](lint-rules.md). This page describes only the YAML these commands operate on.

## `slurm`

These fields live under the top-level `slurm` block.

| Field | Shape | Default | Notes |
| --- | --- | --- | --- |
| `resources` | string | omitted | Name of a `[resource_profiles.<name>]` entry in `.hpc-compose/settings.toml`. Profile values are defaults only; explicit `slurm` fields win. |
| `job_name` | string | `name` when present | Rendered as `#SBATCH --job-name`. |
| `partition` | string | omitted | Passed through to `#SBATCH --partition`. |
| `account` | string | omitted | Passed through to `#SBATCH --account`. |
| `qos` | string | omitted | Passed through to `#SBATCH --qos`. |
| `reservation` | string | omitted | Passed through to `#SBATCH --reservation`. Validated for transport safety only (no line breaks or null bytes); the reservation must already exist on the cluster. |
| `licenses` | string | omitted | Passed through to `#SBATCH --licenses`. Use Slurm's `name[:count][,name[:count]…]` grammar (e.g. `ansys:2,comsol:1`); validated for transport safety only, Slurm checks the grammar and availability. |
| `time` | string | omitted | Passed through to `#SBATCH --time`. Must use a Slurm walltime format: minutes (`90`), `MM:SS` (`90:00`), `HH:MM:SS` (`1:00:00`), `D-HH` (`1-00`), `D-HH:MM`, or `D-HH:MM:SS`. A bare `1h`/`30m` is rejected at `validate` time (write `1h` as `1:00:00`). |
| `nodes` | positive integer | omitted | Slurm allocation node count. Defaults to `1` when omitted. |
| `ntasks` | positive integer | omitted | Passed through to `#SBATCH --ntasks`. |
| `ntasks_per_node` | positive integer | omitted | Passed through to `#SBATCH --ntasks-per-node`. When `ntasks` is also set, this is a per-node maximum; a partially filled layout is valid. |
| `cpus_per_task` | positive integer | omitted | Top-level Slurm CPU request. Cannot be combined with `cpus_per_gpu`. |
| `mem` | string | omitted | Passed through to `#SBATCH --mem`. A whole number with an optional `K`, `M`, `G` or `T` suffix (mebibytes without one); fractions such as `1.5G` are rejected. Cannot be combined with `mem_per_gpu`. |
| `gres` | string | omitted | Passed through to `#SBATCH --gres`. GPU entries must read `gpu`, `gpu:<count>`, `gpu:<type>` or `gpu:<type>:<count>` with a count of at least 1. |
| `gpus` | positive integer | omitted | Cannot be combined with a `gpu:` `gres` request (validation error). |
| `gpus_per_node` | positive integer | omitted | Passed through to `#SBATCH --gpus-per-node`. Cannot be combined with a `gpu:` `gres` request; Slurm treats the two as mutually exclusive. |
| `gpus_per_task` | positive integer | omitted | Passed through to `#SBATCH --gpus-per-task`. |
| `cpus_per_gpu` | positive integer | omitted | Passed through to `#SBATCH --cpus-per-gpu`. Cannot be combined with `cpus_per_task`. |
| `mem_per_gpu` | string | omitted | Passed through to `#SBATCH --mem-per-gpu`. Same grammar as `mem`. Cannot be combined with `mem`. |
| `gpu_bind` | string | omitted | Passed through to `#SBATCH --gpu-bind`. |
| `cpu_bind` | string | omitted | Exported as `SLURM_CPU_BIND` before the services start, so every service step inherits it; `sbatch` and `salloc` have no `--cpu-bind`. A service-level `cpu_bind` overrides it. Cannot be combined with `hint` unless it only contains `verbose` or `quiet`. |
| `mem_bind` | string | omitted | Passed through to `#SBATCH --mem-bind`. |
| `distribution` | string | omitted | Passed through to `#SBATCH --distribution`. |
| `hint` | string | omitted | Passed through to `#SBATCH --hint`. Cannot be combined with `cpu_bind` (other than `verbose` or `quiet`). |
| `constraint` | string | omitted | Passed through to `#SBATCH --constraint`. |
| `output` | string | omitted | Passed through to `#SBATCH --output`. |
| `error` | string | omitted | Passed through to `#SBATCH --error`. |
| `chdir` | string | omitted | Passed through to `#SBATCH --chdir`. |
| `array` | string | omitted | Slurm array spec such as `0`, `1-10`, `1-10:2`, `0,3,8-12`, or `0-99%10`. Rendered as `#SBATCH --array`. |
| `dependency` | string or mapping | omitted | Scheduler dependency on a prior job id. String shorthand means `afterany:<id>`; mapping supports `{ id, condition }`. |
| `dependency` | string | omitted | Currently supports `singleton`, combined with `dependency` when both are set. |
| `requeue` | boolean | omitted | `true` renders `#SBATCH --requeue`; `false` renders `#SBATCH --no-requeue`. Controls whether Slurm requeues the whole job after node failure or preemption. See [`slurm.requeue`](#slurmrequeue). |
| `signal` | mapping `{ name, at_seconds, shell? }` | omitted | Renders `#SBATCH --signal=[B:]<name>@<sec>` so a preemptible job gets an early-warning signal before its time limit. Raw `--signal` in `slurm.submit_args` is rejected. See [`slurm.signal`](#slurmsignal). |
| `cache_dir` | string | settings profile, settings defaults, then `$HOME/.cache/hpc-compose` | Must resolve to shared storage visible from the login node and the compute nodes. |
| `enroot_temp_dir` | string | `<cache_dir>/enroot/tmp` | Override for prepare-time temporary extraction scratch (`ENROOT_TEMP_PATH` for Pyxis/Enroot, plus `APPTAINER_TMPDIR` / `SINGULARITY_TMPDIR` for Apptainer/Singularity), separate from `cache_dir`. Point it at fast node-local storage (e.g. `/tmp/${USER}-hpc-compose-enroot`) when the shared cache filesystem raises `Stale file handle` (ESTALE) errors during image import; the final image and layer cache (`<cache_dir>/enroot/cache` or `<cache_dir>/apptainer-cache`) still live under `cache_dir`. |
| `runtime_root` | string | `<submit_dir>/.hpc-compose` | Directory that holds per-job runtime state (`<runtime_root>/<job_id>/{logs,metrics,state.json,artifacts}`). Relative values resolve against the submit directory. Must be visible from both login and compute nodes; node-local overrides are rejected by preflight. |
| `cleanup` | mapping | omitted | Teardown cleanup policy. `cleanup.runtime_cache` (`never` \| `on_success` \| `always`, default `never`) controls whether the batch teardown trap removes the per-job enroot runtime cache. |
| `scratch` | mapping | omitted | Optional scratch path mounted into services and exposed as `HPC_COMPOSE_SCRATCH_DIR`; services also get `TMPDIR` pointing there unless they set their own. |
| `stage_in` | list of mappings | omitted | Copy or rsync host paths, or fetch an `hf://` model/dataset, before services launch. |
| `stage_out` | list of mappings | omitted | Copy or rsync paths during teardown, optionally by outcome. |
| `burst_buffer` | mapping | omitted | Raw `#BB` / `#DW` directives for site-specific burst-buffer systems. |
| `metrics` | mapping | omitted | Enables runtime metrics sampling. |
| `watchdog` | mapping | omitted | Enables advisory idle-resource warnings in `status`, `stats`, and `watch`. |
| `phases` | list of mappings | omitted | Declares semantic lifecycle phases for read-side telemetry attribution, watch progress, and phase-scoped watchdog overrides. See [`slurm.phases`](#slurmphases). |
| `extract` | list of mappings | omitted | Declares read-side regex rules extracting numeric application metrics (`train_loss`, `tokens/s`, etc.) from service logs for offline reports and publish-safe exports. See [`slurm.extract`](#slurmextract). |
| `artifacts` | mapping | omitted | Enables tracked artifact collection and export metadata. |
| `resume` | mapping | omitted | Enables checkpoint-aware resume semantics with a shared host path mounted into every service. |
| `notify` | mapping | omitted | First-class Slurm email notification settings. |
| `setup` | list of strings | omitted | Raw shell lines inserted into the generated batch script before service launches. |
| `complete_on` | list of service names | omitted | Driver services whose joint successful completion (`exit 0`) ends the allocation cleanly and stops remaining live companion services via bounded `SIGTERM`→`SIGKILL` teardown (`stop_reason: "completed_trigger"`, without marking companions as failed). Must be non-empty, unique, reference declared services, and cannot be combined with `assert.exit_code: 0` on non-driver services. |
| `teardown_grace` | integer (`1`..`600`) | `15` | Seconds the supervisor waits after sending `SIGTERM` to live services during teardown before escalating remaining PIDs to `SIGKILL`. |
| `submit_args` | list of strings | omitted | Raw Slurm arguments for options without a typed field, appended as `#SBATCH ...` lines. Planner-owned first-class flags are rejected here. |
| `parallelism` | mapping `{ tensor, pipeline }` | omitted | Descriptive tensor/pipeline geometry. Validation-only: no `#SBATCH`/`srun` flag is emitted. See [`slurm.parallelism`](#slurmparallelism). |

### `slurm.parallelism`

`parallelism` records the tensor (`tensor`) and pipeline (`pipeline`) sizes a job
intends to use. Both fields are required and must be at least `1`. It is purely
descriptive: it lowers onto the existing single-`srun`-per-service placement and
emits **no** extra `#SBATCH` or `srun` flags.

When `gpus_per_node` is set at the same scope, validation/planning cross-checks
that `tensor * pipeline == nodes * gpus_per_node` (using the service's explicit
`nodes`, its explicit `slurm.placement` node count when `nodes` is omitted, or
`1` when both are omitted). A mismatch fails `validate`/`plan`/`config` with a
scoped diagnostic; the check is skipped entirely when `gpus_per_node` is not
set.

```yaml
slurm:
  nodes: 2
  gpus_per_node: 4
  parallelism:
    tensor: 4
    pipeline: 2 # 4 * 2 == 2 * 4
```

### Resource profiles

Resource profiles are reusable settings defaults, distinct from the global `--profile` setting selector. Define them in `.hpc-compose/settings.toml`:

```toml
[resource_profiles.gpu-small]
partition = "gpu"
time = "01:00:00"
gpus = 1
cpus_per_task = 8
mem = "32G"
```

Reference one from the spec:

```yaml
slurm:
  resources: gpu-small
  mem: 64G
```

The profile fills only omitted resource fields. In the example above, `partition`, `time`, `gpus`, and `cpus_per_task` come from the profile, while the explicit `mem: 64G` wins. Profiles intentionally exclude behavior such as `job_name`, `cache_dir`, arrays, dependencies, requeue, signal, `submit_args`, setup hooks, scratch/staging, artifacts, resume, notify, and metrics.

The planner checks parallelism after applying profile defaults. A profile that
supplies `nodes = 2` has the same effect on this check as writing `nodes: 2` in
the spec.

The tracked configuration includes per-run choices such as `test --submit --time`,
`up --metrics-interval` and `up --no-metrics`. History, job comparisons and
resume checks use those effective settings. The files on disk stay unchanged.
Use `diff --against-spec` to see how a tracked run differs from the current
files and profile. Repeating the same overrides avoids reporting those
settings as changes during resume.

Allowed profile fields are: `partition`, `account`, `qos`, `time`, `nodes`, `ntasks`, `ntasks_per_node`, `cpus_per_task`, `mem`, `gres`, `gpus`, `gpus_per_node`, `gpus_per_task`, `cpus_per_gpu`, `mem_per_gpu`, `gpu_bind`, `cpu_bind`, `mem_bind`, `distribution`, `hint`, and `constraint`.

### `slurm.array`

```yaml
slurm:
  array: 0-99%10
  output: logs/%A_%a.out
services:
  worker:
    image: python:3.12-slim
    command: python worker.py
```

`array` accepts Slurm list, range, step, and concurrency forms such as `0`, `1-10`, `1-10:2`, `0,3,8-12`, and `0-99%10`. Values with spaces, null bytes, malformed ranges, negative numbers, zero step, or zero concurrency are rejected.

### `slurm.requeue`

```yaml
slurm:
  requeue: true
```

`requeue: true` renders `#SBATCH --requeue`; `requeue: false` renders `#SBATCH --no-requeue`. Omit it to inherit the partition/cluster default. Requeue is a whole-job, scheduler-level property: after a node failure or a preemption, Slurm puts the entire job back in the queue and reruns the batch script from the top. Slurm increments `SLURM_RESTART_COUNT` on each requeue; when [`slurm.resume`](#slurmresume) is configured, hpc-compose exports `HPC_COMPOSE_ATTEMPT` and `HPC_COMPOSE_IS_RESUME` to services (hooks always receive `HPC_COMPOSE_ATTEMPT`), so requeue composes with `slurm.resume` with no extra configuration. Raw `--requeue` / `--no-requeue` entries in `slurm.submit_args` are always rejected (use the typed `slurm.requeue` field instead).

#### `requeue` vs. `failure_policy`

`requeue` and [`services.<name>.slurm.failure_policy`](#servicesnameslurmfailure_policy) operate at different levels and compose cleanly:

| | `slurm.requeue` | `services.<name>.slurm.failure_policy` |
| --- | --- | --- |
| Level | Whole job (scheduler) | One service (inside the allocation) |
| Trigger | Node failure or preemption | A service process exits non-zero |
| Mechanism | Slurm re-queues and re-runs the batch script | The in-job supervisor restarts the service in place |
| Attempt counter | Bumps `SLURM_RESTART_COUNT` (and `HPC_COMPOSE_ATTEMPT` when `slurm.resume` is configured or inside hooks) | Bumps the per-service `restart_count` (`HPC_COMPOSE_RESTART_COUNT`) only |
| State | Fresh allocation; reloads from `slurm.resume` | Same allocation; no reallocation |

A requeued job re-runs each service's `failure_policy` from a clean slate. Use `requeue` to survive losing the node; use `failure_policy` to absorb transient per-service crashes without giving up the allocation.

### `slurm.signal`

```yaml
slurm:
  signal:
    name: USR1      # HUP, INT, QUIT, USR1, USR2, TERM, or the numeric alias (10)
    at: 60  # 1-65535 seconds before the time limit
    shell: step     # step (default) or batch
```

`signal` renders `#SBATCH --signal=[B:]<name>@<at_seconds>`, asking Slurm to deliver `<name>` roughly `<at_seconds>` seconds before the job's time limit (and on some preemption paths). Use it to trigger an in-app checkpoint before the allocation ends.

- `name` accepts the signal by name (`USR1`) or numeric alias (`10`); anything outside `HUP`/`INT`/`QUIT`/`USR1`/`USR2`/`TERM` is rejected.
- `at` must be between `1` and `65535`.
- `shell` selects the delivery target:
  - `step` (default) delivers the signal straight to each service's job step. The application receives it directly — the checkpoint convention most trainers (for example, PyTorch Lightning's `SIGUSR1`) expect. No trap is added to the batch script.
  - `batch` (`B:` prefix) delivers only to the batch shell. hpc-compose then installs a **non-exiting** forwarding trap that relays the signal to the running services; the job keeps running so it can checkpoint. `INT`/`TERM` in `batch` mode reuse the existing teardown traps and add no extra forwarding.

Setting `signal` alongside a raw `--signal` entry in `slurm.submit_args` is rejected. See [Artifacts and Resume](artifacts-and-resume.md#requeue-and-the-resume-attempt-counter) for how signal-driven checkpoints pair with requeue.

Array jobs currently require `hpc-compose up --detach`; live watch/log fan-out for per-task array elements is future work. `--local` rejects array specs. Slurm provides `SLURM_ARRAY_JOB_ID`, `SLURM_ARRAY_TASK_ID`, `SLURM_ARRAY_TASK_COUNT`, `SLURM_ARRAY_TASK_MAX`, `SLURM_ARRAY_TASK_MIN`, and `SLURM_ARRAY_TASK_STEP`; for Pyxis jobs, `hpc-compose` forwards these names into the container when `slurm.array` is set. Prefer output patterns such as `%A_%a` so task logs do not overwrite each other.

### `slurm.dependency` and `slurm.dependency`

```yaml
slurm:
  dependency:
    id: "12345"
    condition: afterok
  dependency: singleton
```

`after_job: "12345"` is shorthand for `afterany:12345`. Mapping form accepts `id` plus `condition`, where `condition` is `afterany`, `afterok`, or `afternotok`. Job ids must be numeric Slurm ids such as `12345`, or array elements such as `12345_7`.

`dependency: singleton` is separate because Slurm's singleton dependency does not take a job id. When both fields are set, `hpc-compose` submits one command-line dependency string such as `--dependency=afterok:12345,singleton`.

Dependencies are passed to `sbatch` as CLI arguments, not rendered as `#SBATCH` lines, because dependency job ids are commonly dynamic. `--local` rejects scheduler dependencies.

### `slurm.setup`

```yaml
slurm:
  setup:
    - module load enroot
    - source /shared/env.sh
```

- Shape: list of strings
- Default: omitted
- Notes:
  - Each line is emitted verbatim into the generated bash script.
  - The script runs under `set -euo pipefail`.
  - Shell quoting and escaping are the user's responsibility.

### `slurm.submit_args`

```yaml
slurm:
  submit_args:
    - '--comment="deadline run"'
```

- Shape: list of strings
- Default: omitted
- Notes:
  - Each entry is emitted as one `#SBATCH {arg}` directive line. Quote-aware tokenization checks the options on that line; preserve quotes around a value containing spaces as shown above.
  - An unescaped `#` outside quotes starts a directive comment. The scanner handles quoting and backslashes but performs no shell expansion.
  - Entries are rejected if they contain line breaks or null bytes, or if they contain no option at all (empty, or only a comment such as a pasted `#SBATCH --exclusive`, which Slurm would never apply).
  - Abbreviated long options (`--part=` for `--partition`) are rejected; write the full option name.
  - Flags represented by first-class fields are planner-owned and rejected here even when the typed field is omitted. This includes aliases, multiple options on a line, and attached short forms such as `-N2`, `-n4`, or `-G1`. Use the corresponding typed field (`nodes`, `ntasks`, `gpus`, `reservation`, `licenses`, `array`, `dependency`, and so on).
  - Launch or detachment options that conflict with the generated script's supervision are rejected. Generated step identity, placement, container, redirection, working-directory, environment-export, and hook options are also protected where the launcher owns them. Site-specific options remain available, but their resource effects may be unknown to static analysis; see [static analysis limitations](cli-reference.md#what-static-resource-checks-establish). Abbreviated long options (`--exclus` for `--exclusive`) are rejected, because they would bypass these checks. The check is not a complete Slurm option validator.
  - Raw options that contradict a typed field are rejected: `--mem-per-cpu` next to `mem` or `mem_per_gpu`, `--ntasks-per-gpu` next to `gpus_per_task` or `ntasks_per_node`, and `--ntasks-per-core`, `--threads-per-core`, `--cores-per-socket`, `--sockets-per-node` or `-B` next to `hint`. The same pairs are rejected in a service's `extra_srun_args`.
  - A raw `--export` that exports less than `ALL` (`NONE`, `NIL`, or a variable list) shapes the batch job's environment only: the generated script sets `SLURM_EXPORT_ENV=ALL` before launching services, so their steps keep the environment it builds.
  - Prefer [`slurm.notify`](#slurmnotify) for email settings. The submission host's recognized resource-related `SBATCH_*` variables are checked separately by preflight and submission (`HPC014`); unset unintended overrides rather than relying on directive text alone.

### `slurm.notify`

```yaml
slurm:
  notify:
    to: user@example.com
    on: [end, fail]
```

| Field | Shape | Default | Notes |
| --- | --- | --- | --- |
| `notify` | mapping | omitted | Email notification target block (`to`, optional `on`). |
| `notify.to` | string | required | Rendered as `#SBATCH --mail-user`. |
| `notify.on` | list of events | `[end, fail]` | Rendered as `#SBATCH --mail-type`. |

Supported events:

| Event | Slurm mail type |
| --- | --- |
| `start` | `BEGIN` |
| `end` | `END` |
| `fail` | `FAIL` |
| `requeue` | `REQUEUE` |
| `invalid_depend` | `INVALID_DEPEND` |
| `stage_out` | `STAGE_OUT` |
| `time_limit` | `TIME_LIMIT` |
| `time_limit_90` | `TIME_LIMIT_90` |
| `time_limit_80` | `TIME_LIMIT_80` |
| `time_limit_50` | `TIME_LIMIT_50` |
| `array_tasks` | `ARRAY_TASKS` |
| `all` | `ALL` |

Rules:

- When `on` is omitted or empty, defaults to `[end, fail]`.
- Events render in a stable canonical order (the `man sbatch` `--mail-type`
  order) regardless of how they are listed, so `--mail-type` output is
  deterministic.
- If `all` is present, it replaces all other events, except `array_tasks`,
  which is a modifier Slurm accepts alongside `ALL` (renders `ALL,ARRAY_TASKS`).
- `array_tasks` mails once per array task, so it is only meaningful for a job
  array; using it without [`slurm.array`](#slurmarray) is rejected.
- Cannot be combined with raw `--mail-type` or `--mail-user` in `slurm.submit_args`.

### `slurm.cache_dir`

- Shape: string
- Default precedence: explicit `slurm.cache_dir`, then `[profiles.<name>.cache].dir`, then `[defaults.cache].dir`, then `$HOME/.cache/hpc-compose`.
- Notes:
  - Relative paths and environment variables are resolved against the compose file directory.
  - Settings cache paths are resolved against the settings base directory.
  - Paths under `/tmp`, `/var/tmp`, `/private/tmp`, and `/dev/shm` are accepted by parsing and planning, but `preflight` reports them as unsafe because they are not valid shared-cache locations for login-node prepare plus compute-node reuse.
  - The path must be visible from both the login node and the compute nodes.

Settings example:

```toml
[defaults.cache]
dir = "/cluster/shared/hpc-compose-cache"

[profiles.dev.cache]
dir = "/cluster/shared/dev-hpc-compose-cache"
```

### `slurm.runtime_root`

- Shape: string
- Default: `<submit_dir>/.hpc-compose`, where `<submit_dir>` is the directory you submit from.
- Notes:
  - Holds per-job runtime state at `<runtime_root>/<job_id>/` (`logs/`, `metrics/`, `state.json`, `artifacts/`).
  - Relative paths resolve against the submit directory; absolute paths are used as-is.
  - The resolved path is baked into the rendered `JOB_ROOT`, so a running job does not depend on `$SLURM_SUBMIT_DIR` being set or shared-visible.
  - Set an override to relocate bulky runtime state (for example, onto a shared scratch project space) while submission metadata stays next to the compose file.
  - An override under `/tmp`, `/var/tmp`, `/private/tmp`, or `/dev/shm` is rejected by `preflight` because it would not be visible from the compute nodes. The default layout is governed by the submission directory and is not policed here.

## `runtime`

```yaml
runtime:
  backend: apptainer
  gpu: auto
  verify: blessed_base
  isolation:
    mount_home: false
    remap_root: false
```

| Field | Shape | Default | Notes |
| --- | --- | --- | --- |
| `backend` | `pyxis`, `apptainer`, `singularity`, or `host` | `pyxis` | Selects the runtime used inside Slurm steps. |
| `gpu` | `auto`, `none`, or `nvidia` | `auto` | For Apptainer/Singularity, controls `--nv`; `auto` enables it when Slurm GPU resources are requested. |
| `verify` | `off`, `warn`, `blessed_base`, `blessed_only`, or mapping | `off` | Opt-in container verification policy (see [`runtime.verify`](#runtimeverify) below). Rejected under `backend: host`. |
| `isolation` | mapping (`mount_home`, `remap_root`) | omitted | Opt-in portable container hardening (see [`runtime.isolation`](#runtimeisolation-and-servicesnameread_only) below). Rejected under `backend: host`. |

### `runtime.verify`

`runtime.verify` adds opt-in cryptographic verification and `@sha256:` digest enforcement for container images during `prepare`, recording a `ContainerVerificationReceipt` on the cache manifest and submission provenance:

```yaml
runtime:
  verify:
    policy: blessed_base        # off | warn | blessed_base | blessed_only
    method: auto                # auto | digest | ssh_sig | cosign | apptainer
    key: ~/.ssh/blessed.pub     # public key or OpenSSH allowed_signers (or [defaults.trust].container_verify_key)
    require_digest: true        # defaults to true for enforcing policies
    at_launch: false            # optional compute-node sha256sum guard before srun
```

- **1-line shorthand:** `runtime.verify: blessed_base` (or `off`, `warn`, `blessed_only`) expands to `{ policy: <level>, method: auto }` and inherits `[defaults.trust].container_verify_key` from settings when set.
- **Policies:** `off` disables verification; `warn` reports failures as notices and continues; `blessed_base` enforces verification on base images while permitting transparent `prepare:` customization; `blessed_only` requires the final prepared runtime image itself to carry a valid signature (sign prepared artifacts with `hpc-compose cache sign <IMAGE_PATH>`).
- **Backends & cache safety:** supports `@sha256:` pinning (including Enroot `#` URI canonicalization), detached `<image>.sshsig` sidecars (`hpc-compose:container:v1`), air-gapped `cosign verify --key ... --insecure-ignore-tlog=true` or keyless OIDC (`cert_identity` + `cert_oidc_issuer`), and `apptainer verify --local`/`--key`. On cache hits under an active policy, `prepare` re-hashes the cached `.sqsh`/`.sif` under its per-artifact build lock to detect tampering on shared storage.

### `runtime.isolation` and `services.<name>.read_only`

Portable opt-in container hardening (omitting these fields leaves rendered `.sbatch` scripts byte-identical):

- `runtime.isolation.mount_home: false`: emits `--no-container-mount-home` on Pyxis and `--no-home` on Apptainer/Singularity (also applied in `shell --service`).
- `runtime.isolation.remap_root: false`: emits `--no-container-remap-root` on Pyxis (no-op on unprivileged Apptainer/Singularity).
- `services.<name>.read_only: true`: emits `--container-readonly` on Pyxis (Apptainer/Singularity `.sif` images are read-only by default). `preflight` probes `srun --help` for the requested Pyxis flags, and `HPC019` warns when `read_only: true` lacks `slurm.scratch` or a writable `/tmp` mount.

Backend notes:

- `pyxis` uses `srun --container-*` flags and Enroot `.sqsh` artifacts.
- `apptainer` and `singularity` build or reuse `.sif` artifacts and launch them through `apptainer exec/run` or `singularity exec/run` inside `srun`.
- `host` runs commands directly under `srun`; services must set `command` or `entrypoint`, and image prepare blocks, service `volumes`, and `slurm.mpi.host_mpi.bind_paths` are not allowed because no container bind mount is applied.
- `prepare` is a Pyxis/Enroot compatibility spelling. Prefer `prepare` for new specs, especially with Apptainer/Singularity.

### `slurm.scratch`, `stage_in`, `stage_out`, and `burst_buffer`

```yaml
slurm:
  scratch:
    scope: shared
    base: /scratch/$USER/jobs
    mount: /scratch
    cleanup: on_success
  stage_in:
    - from: /shared/input
      to: /scratch/input
      mode: rsync
  stage_out:
    - from: /scratch/output
      to: /shared/results/${SLURM_JOB_ID}
      when: always
      mode: copy
  burst_buffer:
    directives:
      - "#BB create_persistent name=data capacity=100G"
```

- `scratch.base` is a host path. `HPC_COMPOSE_SCRATCH_HOST_PATH` exposes the per-job directory there. `HPC_COMPOSE_SCRATCH_DIR` points at `scratch.mount` inside a container and at the per-job host directory for host services.
- For staging, `stage_in.to` and `stage_out.from` under `scratch.mount` map to that job's scratch directory. The mapping uses the same normalized destination as the service mount.
- `scratch.scope` is `node_local` or `shared`; cluster profiles can warn when a shared scratch path does not look shared.
- `scratch.cleanup` is `always`, `on_success`, or `never` (default `always`).
- `stage_in` runs before services launch; `stage_out` runs during teardown.
- `mode` is `rsync` or `copy` (default `rsync`; `rsync` falls back to `cp -R` when `rsync` is unavailable).
- `stage_out.when` is `always`, `on_success`, or `on_failure` (default `always`).
- Stage-out attempts every destination that matches the original job outcome. If directory creation or a copy fails, the supervisor records `job.stage_out_failed`, retains scratch even with `cleanup: always`, and returns the first stage-out error if the job had succeeded. An earlier job failure keeps its exit code.
- At runtime only `${SLURM_JOB_ID}` expands in scratch and staging paths. Other path text left after Compose interpolation stays literal.
- `burst_buffer.directives` entries are emitted as raw batch-script directives and must start with `#BB` or `#DW` followed by a trailing space.

#### Staging HuggingFace models and datasets (`hf://`)

A `stage_in` entry can fetch a HuggingFace model or dataset instead of copying a filesystem path. Set the typed `hf` block (in place of `from`) and a destination `to`:

```yaml
slurm:
  cache_dir: /cluster/shared/hpc-compose-cache
  stage_in:
    - to: /models/llama-3.1-8b
      hf:
        repo: meta-llama/Llama-3.1-8B
        revision: 0e9e39f249a16976918f6564b8830bc894c89659
        kind: model        # or `dataset` for a dataset repo
```

- Each `stage_in` entry sets **exactly one** of `from` (a filesystem path) or `hf` (a HuggingFace source); setting both or neither is rejected at validation time.
- `hf.revision` must be an **immutable pin** — a full/short git commit SHA or an explicit non-floating tag (for example `v1.0.0`, `refs/tags/v1.0.0`). Floating refs such as `main`, `master`, or `HEAD` are rejected so the rendered job is reproducible.
- `hf.kind` is `model` (default) or `dataset`; datasets are fetched with `huggingface-cli download --repo-type dataset`.
- The download runs **inside the Slurm allocation** on the compute node, never on your laptop or over SSH — this preserves the OTP-per-SSH and laptop-driven contract. The rendered batch script contains a guarded `huggingface-cli download <repo> --revision <sha> --local-dir <cache-path>` step; it never mounts or passes an `hf://` URI to the container runtime.
- Artifacts land in a content-addressed directory under `slurm.cache_dir` (`<cache_dir>/{models,datasets}/<key>`) and are guarded by a completion marker, so a repeated job reuses the staged copy instead of re-downloading. For node-local scratch the job copies the staged data from shared storage to the destination on each participating node. Shared destinations need only one copy.
- For gated repos, export `HF_TOKEN` in the **job** environment; it is imported at runtime by `huggingface-cli` and is never written into the rendered script, the submission record, or the cache manifest. `HF_HOME`/`HF_HUB_CACHE` are honored only via `${VAR:-default}` guards.
- Override the CLI invoked inside the job with `--huggingface-cli-bin <PATH>` (default `huggingface-cli`).

#### Per-service scratch opt-out

When top-level `slurm.scratch` is configured, every service receives the scratch mount by default. To exclude an individual service (for example, a sidecar that should not see job-local scratch), set `services.<name>.slurm.scratch.enabled: false`:

```yaml
services:
  helper:
    image: busybox
    command: /bin/true
    slurm:
      scratch:
        enabled: false
```

### Multi-node placement rules

- `slurm.nodes > 1` reserves a multi-node allocation.
- Helper services remain single-node steps and are pinned to the allocation's primary node.
- When a multi-node job has exactly one service, that service defaults to the distributed full-allocation step.
- Services may use `services.<name>.slurm.placement` to select explicit allocation node indices.
- Overlapping explicit placements are rejected unless one side sets `allow_overlap: true` or uses `share_with`.
- Any service not confined to the primary node (distributed services or partitioned services targeting non-primary nodes) may use `readiness.type: sleep` or `readiness.type: log`, or TCP/HTTP readiness only with an explicit non-local host or URL.

### `slurm.metrics`

```yaml
slurm:
  metrics:
    interval: 5
    collectors: [gpu, slurm, cpu]
```

- Shape: mapping
- Default: omitted
- Notes:
  - Omitting the block disables runtime metrics sampling.
  - If the block is present and `enabled` is omitted, metrics sampling is enabled.
  - `interval` defaults to `5` and must be at least `1`.
  - `collectors` defaults to `[gpu, slurm, cpu]`.
  - Supported collectors:
    - `gpu` samples device and process telemetry through `nvidia-smi` (NVIDIA, including MIG) or `amd-smi` / `rocm-smi` (AMD ROCm)
    - `slurm` samples job-step CPU and memory data through `sstat`
    - `cpu` samples host CPU utilization, core count, and 1-minute load from `/proc/stat` and `/proc/loadavg`
  - In multi-node jobs, `gpu` and `cpu` sampling each launch one best-effort sampler task per allocated node and write node metadata into their rows; legacy GPU rows without `node` remain readable as primary-node samples.
  - Sampler files are written under the active job workspace's `metrics/` directory and are also visible inside containers at `/hpc-compose/job/metrics`. For ordinary runs that is `<runtime-root>/<job-id>/metrics`; for resume-aware attempts it is `<runtime-root>/<job-id>/attempts/<attempt>/metrics`.
  - Diagnostics are written under `metrics/diagnostics/` when available, including `nvidia-smi topo -m`, `nvidia-smi -q`, selected fabric/GPU environment variables, and best-effort `ibstat`, `ibv_devinfo`, `ucx_info -v`, and `fi_info` output.

### `slurm.watchdog`

```yaml
slurm:
  metrics:
    interval: 60
  watchdog:
    enabled: true
    action: warn
    grace_period: 600
    gpu:
      window: 1800
      compute_below_pct: 2
      memory_resident_above_pct: 20
    cpu:
      window: 1800
      compute_below_pct: 5
      memory_resident_above_pct: 20
```

- Shape: mapping
- Default: omitted
- Notes:
  - Omitting the block disables the watchdog. If the block is present and `enabled` is omitted, the watchdog is enabled.
  - The current implementation is advisory and read-side only. It warns in `status`, `stats`, and the `watch` metrics line; it does not fire hooks or cancel jobs.
  - `action` defaults to `warn`. `cancel` is reserved for a future runtime-enforced implementation and is rejected by validation.
  - `grace_period` defaults to `600` and must be at least `1`.
  - `gpu.window_seconds` and `cpu.window_seconds` default to `1800` and must be at least `1`.
  - `gpu.compute_below_pct` defaults to `2`; `cpu.compute_below_pct` defaults to `5`; both must be integers from `0` to `100`.
  - `memory_resident_above_pct` defaults to `20` for both resources and must be an integer from `0` to `100`.
  - GPU compute uses `utilization_gpu`. GPU memory bandwidth (`utilization_memory`) is not treated as memory residency. GPU memory residency is computed as `memory_used_mib / memory_total_mib` when both are available.
  - CPU compute uses the `cpu` sampler's host utilization rows. CPU memory residency uses `slurm.jsonl` step RSS against memory in `AllocTRES` when Slurm reports both; otherwise CPU warnings are compute-only and say that memory residency is unavailable.
  - The warning is conservative: the scheduler must report `RUNNING`, the grace period must have elapsed, and the configured history window must be covered by sampler timestamps before an idle classification is emitted.

### `slurm.phases`

```yaml
slurm:
  phases:
    - name: model_load
      enter: { type: service, service: vllm, on: started }
      exit: { type: service, service: vllm, on: healthy }
      expect: 180
      warn_after: 600
      expect_idle: [gpu]
    - name: warmup
      enter: { type: marker }
      warn_after: 180
    - name: eval
      enter: { type: log, service: client, pattern: "^Running [0-9]+ tasks" }
      min: 10
      expect: 1200
      warn_after: 2400
      watchdog:
        gpu: { window: 300, compute_below_pct: 10 }
```

- Shape: sequence of phase objects (optional; omitted specs still partition into canonical phases `queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail` in `stats --by-phase` / `diff --jobs --by-phase`).
- Observational only: records `phase.entered`, `phase.exited`, `phase.overrun`, `phase.too_short` in `events.jsonl`.
- `name` (unique) and optional `track` (default `"main"`) match `^[A-Za-z0-9_][A-Za-z0-9_-]*$` (`<= 64` chars). Secondary tracks (e.g. `track: io`) overlay `"main"` without closing it or double-counting `"main"` totals.
- `enter` (required) and `exit` (optional) triggers:
  - `service` (`service`, `on: started | healthy | exited`; `healthy` requires `readiness` or `healthcheck`).
  - `marker` (optional `service`): append `{"phase":"<name>","event":"enter"|"exit"}` (optional `"ts_unix"`) to `$HPC_COMPOSE_PHASE_FILE` (`/hpc-compose/job/phases/<service>.jsonl`). Raw `phases/` files are excluded from `jobs export`; validated transitions stay in `events.jsonl`.
  - `log` (`service`, `pattern`): incremental byte-offset scan (`\r` → `\n`, early disarm). `pattern` must lie in POSIX ERE ∩ Rust `regex` linear-time subset (no `\d`/`\w`/`\s`/`\b`/`(?...)`/`*?`/`+?`/`\1`–`\9`). Test locally with `hpc-compose doctor phases --log-file <PATH>`.
- `min_seconds <= expect_seconds <= warn_after_seconds` (positive); `expect_count` requires `repeat: true`.
- `expect_idle: [gpu | cpu]` suppresses watchdog warnings across active tracks while splitting `declared_idle_gpu_seconds` from `undeclared_idle_gpu_seconds`. Per-phase `watchdog: { gpu, cpu }` overrides thresholds and clips sample windows to `ts >= phase.entered_at`.

### `slurm.extract`

Optional list of up to `32` read-side log-metric parser rules (also accepting direct JSONL rows in `$HPC_COMPOSE_APP_METRICS_FILE`; see [Monitor a Run](runtime-observability.md#application-metrics-slurmextract--hpc_compose_app_metrics_file)):

- `name` (required, unique): metric identifier matching `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`.
- `service` (required): declared service whose log is scanned.
- `pattern` (required, `<= 512` bytes): Rust regex defining `(?P<value>...)` or an unnamed capture group `(...)`, plus optional `(?P<step>...)` / `(?P<ts>...)`.
- `unit` (optional, `<= 32` printable chars) and `direction` (`lower_is_better` | `higher_is_better`).
- `jobs export` materializes numeric rows into `app_metrics.jsonl` (`app_metrics_sha256`) and redacts `extract[*].pattern`.

### `slurm.artifacts`

```yaml
slurm:
  artifacts:
    collect: always
    export_dir: ./results/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/metrics/**
    bundles:
      checkpoints:
        paths:
          - /hpc-compose/job/checkpoints/*.pt
```

- Shape: mapping
- Default: omitted
- Notes:
  - Omitting the block disables tracked artifact collection.
  - `collect` defaults to `always`. Supported values are `always`, `on_success`, and `on_failure`.
  - `export_dir` is required and is resolved relative to the compose file directory when `hpc-compose artifacts` runs.
  - `${SLURM_JOB_ID}` is preserved in `export_dir` until `hpc-compose artifacts` expands it from tracked metadata.
  - `paths` remains supported as the implicit `default` bundle.
  - `bundles` is optional. Bundle names must match `[A-Za-z0-9_-]+`, and `default` is reserved for top-level `paths`.
  - At least one source path must be present in `paths` or `bundles`.
  - Every source path must be an absolute container-visible path rooted at `/hpc-compose/job`.
  - Paths under `/hpc-compose/job/artifacts` are rejected.
  - Collection happens during batch teardown and is best-effort.
  - Collected payloads and `manifest.json` are written under the active job workspace's `artifacts/` directory. For ordinary runs that is `<runtime-root>/<job-id>/artifacts`; for resume-aware attempts it is `<runtime-root>/<job-id>/attempts/<attempt>/artifacts`.
  - `hpc-compose artifacts --bundle <name>` exports only the selected bundle or bundles.
  - `hpc-compose artifacts --tarball` also writes one `<bundle>.tar.gz` archive per exported bundle (preserving symlinks without dereferencing) and records `tarball_sha256` in provenance.
  - Export writes per-bundle provenance metadata under `<export_dir>/_hpc-compose/bundles/<bundle>.json` and a standard `sha256sum -c` checksum sidecar under `<export_dir>/_hpc-compose/bundles/<bundle>.sha256` (with paths relative to `<export_dir>`).
  - `digests` (boolean, default `false`) opts into compute-node SHA-256 hashing of regular collected files during teardown into `manifest.json` (`file_digests`, manifest schema v4). When present, `hpc-compose artifacts` cross-verifies exported file digests against the compute-node digests and fails before publishing on any mismatch or missing expected file.
  - `digest_timeout` (positive integer, default `60`) bounds total compute-node teardown hashing time; if the budget expires, remaining files are recorded as `null` with a warning rather than aborting teardown.

### `slurm.resume`

```yaml
slurm:
  resume:
    path: /shared/$USER/runs/my-run
```

- Shape: mapping
- Default: omitted
- Notes:
  - Omitting the block disables resume semantics.
  - `path` is required and must be an absolute host path.
  - `/hpc-compose/...` paths are rejected because `path` must point at shared host storage, not a container-visible path.
  - `/tmp` and `/var/tmp` technically validate, but `preflight` warns because those paths are not reliable resume storage.
  - When enabled, `hpc-compose` mounts `path` into every service at `/hpc-compose/resume`.
  - Services also receive `HPC_COMPOSE_RESUME_DIR`, `HPC_COMPOSE_ATTEMPT`, and `HPC_COMPOSE_IS_RESUME`.
  - The canonical resume source is the shared `path`, not exported artifact bundles.
  - Attempt-specific runtime state moves under `<runtime-root>/<job-id>/attempts/<attempt>/`, and the top-level `logs`, `metrics`, `artifacts`, and `state.json` paths continue to point at the latest attempt for compatibility.

### Tracked-record provenance

Every tracked submission record auto-pins best-effort provenance so a run
self-describes what produced it: the `hpc-compose` tool version (`tool_version`),
the git state of the working tree (`git`: HEAD SHA, dirty flag, and branch —
read locally and static-safe, `null` outside a git repository or when git is
unavailable, and never fabricated), the per-service image references as launched
(`image_refs`), resolved per-service image digests (`image_digests`:
`artifact_sha256` and optional `registry_digest`), staged dataset/model input
digests (`staged_inputs`), and the working-tree source snapshot hash
(`source_content_hash`, when snapshotted). This is tracked-record metadata,
not a compose field, so there is no YAML key to set. `hpc-compose diff` surfaces
provenance deltas in a dedicated provenance section.

### Allocation metadata inside services

Every service receives:

- `HPC_COMPOSE_JOB_DIR`
- `HPC_COMPOSE_PRIMARY_NODE`
- `HPC_COMPOSE_NODE_COUNT`
- `HPC_COMPOSE_NODELIST`
- `HPC_COMPOSE_NODELIST_FILE`
- `HPC_COMPOSE_SERVICE_PRIMARY_NODE`
- `HPC_COMPOSE_SERVICE_NODE_COUNT`
- `HPC_COMPOSE_SERVICE_NODELIST`
- `HPC_COMPOSE_SERVICE_NODELIST_FILE`

`HPC_COMPOSE_JOB_DIR` is the per-job scratch directory and the portable way to write
working files: it resolves to `/hpc-compose/job` under the container backends (where
the job directory is bind-mounted there) and to the real on-node job path under the
`host` backend (where nothing is mounted at `/hpc-compose/job`). Writing under
`$HPC_COMPOSE_JOB_DIR` keeps a spec working unchanged across backends and lands files
where artifact collection looks — `artifacts.paths` declared as `/hpc-compose/job/**`
are collected from the same location. Do not hard-code `/hpc-compose/job` in `host`
service commands: that path is not mounted there and writing to it requires root.

The allocation-wide data is also written under `/hpc-compose/job/allocation/primary_node` and `/hpc-compose/job/allocation/nodes.txt`. Service-scoped node lists are written under `/hpc-compose/job/allocation/service-nodelists/`.

Multi-node services also receive distributed launch helpers:

- `HPC_COMPOSE_DIST_MASTER_ADDR`
- `HPC_COMPOSE_DIST_MASTER_PORT`
- `HPC_COMPOSE_DIST_RDZV_ENDPOINT`
- `HPC_COMPOSE_DIST_NNODES`
- `HPC_COMPOSE_DIST_NODE_RANK`
- `HPC_COMPOSE_DIST_LOCAL_RANK`
- `HPC_COMPOSE_DIST_GLOBAL_RANK`
- `HPC_COMPOSE_DIST_NPROC_PER_NODE`
- `HPC_COMPOSE_DIST_WORLD_SIZE`
- `HPC_COMPOSE_DIST_HOSTFILE`

`HPC_COMPOSE_DIST_NPROC_PER_NODE` is derived from a service environment override, GPU requests, `ntasks_per_node`, then `1`. The distributed hostfile is written under `/hpc-compose/job/allocation/distributed-hostfiles/`. When a discovered `.hpc-compose/cluster.toml` contains `[distributed.env]`, those profile variables are injected only for multi-node services; explicit service `environment` values win on name conflicts and are still the durable config source.

Services that configure `services.<name>.slurm.mpi` also receive:

- `HPC_COMPOSE_MPI_TYPE`
- `HPC_COMPOSE_MPI_PROFILE` when `slurm.mpi.profile` is set
- `HPC_COMPOSE_MPI_IMPLEMENTATION` when `slurm.mpi.implementation` is set or implied by `slurm.mpi.profile`
- `HPC_COMPOSE_MPI_HOSTFILE`

The MPI hostfile is written under `/hpc-compose/job/allocation/mpi-hostfiles/` and contains the service's effective node list. When `ntasks_per_node` is known, each host line includes `slots=<ntasks_per_node>`. For a single-node service with `ntasks` but no `ntasks_per_node`, the hostfile uses `slots=<ntasks>`. Otherwise it emits one node per line without slots.

MPI services also forward common PMI, PMIx, and Slurm rank variables into the container through Pyxis `--container-env`, including `PMI_RANK`, `PMI_SIZE`, `PMIX_RANK`, `PMIX_NAMESPACE`, `SLURM_PROCID`, `SLURM_LOCALID`, `SLURM_NODEID`, `SLURM_NTASKS`, and `SLURM_TASKS_PER_NODE`.

Services that configure `services.<name>.slurm.parallelism` also receive:

- `HPC_COMPOSE_TP_SIZE` (the declared `tensor` value)
- `HPC_COMPOSE_PP_SIZE` (the declared `pipeline` value)

These are descriptive literal exports. They are emitted for every service that declares `parallelism`, including single-node services, and are per-service only: a top-level `slurm.parallelism` block is validated and shown by `hpc-compose config` (or `config --format json`) but does not by itself export env into services.

### `gres` and `gpus`

Setting both a GPU-carrying `gres` (for example `gres: gpu:2`) and `gpus` at the same level is rejected at validation time: the two express the same request and can contradict each other. GPU resource names are recognized case-insensitively and exactly (`gpu` or `gres/gpu`); similarly named resources such as `mygpu` do not enable GPU passthrough. Use one GPU request form. A non-GPU `gres` (for example a license or bandwidth resource) can still be combined with `gpus`.

## Service fields

| Field | Shape | Default | Notes |
| --- | --- | --- | --- |
| `extends` | string or mapping | omitted | Authoring-only service template reference. See [`extends`](#extends). |
| `image` | string | required unless `runtime.backend: host` | Can be a remote image reference, a local `.sqsh` / `.squashfs` path for Pyxis, or a local `.sif` path for Apptainer/Singularity. |
| `command` | string or list of strings | omitted | Shell form or exec form. |
| `entrypoint` | string or list of strings | omitted | Must use the same form as `command` when both are present. |
| `wrap` | string or list of strings | omitted | Overlay-friendly profiler/command wrapper argv prepended to the resolved `command`/`entrypoint`/`script` without duplicating the base command. |
| `script` | string | omitted | Multi-line shell script sugar for `command: ["/bin/sh", "-lc", script]`; mutually exclusive with `command` and `entrypoint`. |
| `env_file` | string or list of strings | omitted | Dotenv-style files read on the submit host and folded into `environment`. See [`env_file`](#env_file). |
| `environment` | mapping or list of `KEY=VALUE` strings | omitted | Both forms normalize to key/value pairs. |
| `modules` | list of strings | omitted | List-only shorthand for service `x-env.modules.load`; cannot be combined with service `x-env.modules`. |
| `volumes` | list of `host_path:container_path` strings | omitted | Runtime bind mounts. Host paths resolve against the compose file directory. |
| `working_dir` | string | omitted | Valid only when the service also has an explicit `command` or `entrypoint`. |
| `depends_on` | list or mapping | omitted | Dependency list with `service_started`, `service_healthy`, or `service_completed_successfully` conditions. |
| `readiness` | mapping | omitted | Post-launch readiness gate. |
| `healthcheck` | mapping | omitted | Compose-compatible sugar for a subset of `readiness`. Mutually exclusive with `readiness`. |
| `assert` | mapping | omitted | Post-run service contract checked during batch cleanup and surfaced in `status`. |
| `x-env` | mapping | omitted | Structured host-side module, Spack view, and environment setup for this service. |
| `slurm` | mapping | omitted | Per-service Slurm overrides. |
| `x-runtime` | mapping | omitted | Backend-neutral image preparation rules. |
| `x-enroot` | mapping | omitted | Pyxis/Enroot preparation compatibility alias. |

## Image rules

### Remote images

- Any image reference without an explicit `://` scheme is prefixed with `docker://`.
- Explicit schemes are allowed only for `docker://`, `dockerd://`, and `podman://`.
- Other schemes are rejected.
- Variables in the image string are resolved while loading the spec, including
  during `validate` and `config`.
- Missing variables without defaults are errors. Set the variable in the
  process environment or compose-adjacent `.env`, or use an intentional default
  such as `image: "${IMAGE:-python:3.11-slim}"`.

### Local images

- Pyxis local image paths must point to `.sqsh` or `.squashfs` files.
- Apptainer/Singularity local image paths must point to `.sif` files.
- Relative paths are resolved against the compose file directory.
- Paths that look like build contexts are rejected.

## `command`, `entrypoint`, and `script` { #command-and-entrypoint }

Both fields accept either:

- a string, interpreted as shell form
- a list of strings, interpreted as exec form

Rules:

- If both fields are present, they must use the same form.
- Mixed string/array combinations are rejected.
- If neither field is present, the image default entrypoint and command are used.
- If `working_dir` is set, at least one of `command` or `entrypoint` must also be set.
- A multi-line string-form `command` is automatically normalized to `["/bin/sh", "-lc", command]` so YAML block scalars run as one shell script.
- Single-line string-form `command` remains shell form.
- `script` is a convenience field for multi-line shell snippets and normalizes to `command: ["/bin/sh", "-lc", script]`.
- `script` cannot be combined with `command` or `entrypoint`.
- Every exec-form argument must be a string. Quote numeric and boolean
  arguments, for example `command: ["python", "train.py", "--epochs", "10"]`.

Choose the form according to when variables should resolve:

```yaml
# Resolve DATA_ROOT from the authoring host while loading the spec.
command: ["python", "train.py", "--data", "${DATA_ROOT}"]
```

```yaml
# Resolve DATA_ROOT in the service's shell when the job runs.
environment:
  DATA_ROOT: /data
script: |
  python train.py --data "$DATA_ROOT"
```

String-form `command` and `script` stay literal at spec-load time. Exec-form
arguments interpolate at spec-load time; use `$$` when an explicit shell
argument must receive a literal dollar sign. `inspect --verbose -f compose.yaml`
shows the resolved execution form and arguments.

### Overlay-friendly profiler wrapper (`wrap`)

`services.<name>.wrap` prepends a profiler or launcher argv (such as `nsys profile`, `rocprof`, `likwid-perfctr`, or `perf stat --`) onto the service's resolved `command`, `entrypoint`, or `script` so overlays can toggle profiling without duplicating the base command:

```yaml
services:
  train:
    wrap: "nsys profile --trace=cuda,nvtx -o /hpc-compose/job/profile"
```

Rules:

- Accepts a single-line string (tokenized with POSIX quoting; unquoted shell operators `| & ; < > ( ) $ \`` are rejected) or a non-empty list of strings.
- Requires an explicit `command`, `entrypoint`, or `script` on the service (image-default services cannot be wrapped).
- Interpolates `${VAR}` at spec-load time and rejects job-time variables (`SLURM_*`, `HPC_COMPOSE_*`) that would be frozen before launch.
- Preserves `working_dir`, container hooks, `exec` signal forwarding (`SIGTERM` -> `SIGKILL`), and `slurm.complete_on` across all runtime backends (`pyxis`, `apptainer`, `singularity`, `host`, and `--local`).
- Records redaction-safe provenance (`label` = basename of `wrap[0]` only, plus `argv_sha256`), redacts raw wrapper arguments in exported bundle config snapshots, and flags profiled vs. unprofiled differences as a profiler confounder in `diff`, `diff --jobs`, and `diff --jobs --html`.
- Can also be supplied or overridden ad hoc via repeatable `--wrap <[SERVICE=]ARGV>` on `up`, `render`, `plan`, `inspect`, `run`, and `test`.

## `environment`

Accepted forms:

```yaml
environment:
  APP_ENV: prod
  LOG_LEVEL: info
```

```yaml
environment:
  - APP_ENV=prod
  - LOG_LEVEL=info
```

Rules:

- Mapping values must be strings. Quote values that YAML would otherwise read
  as numbers, booleans, or null: `EPOCHS: "10"`, `ENABLED: "true"`, and
  `EMPTY: ""`. To read a variable from the authoring host, write
  `DATA_ROOT: "${DATA_ROOT}"` explicitly.
- List items must use `KEY=VALUE` syntax.
- `.env` from the compose file directory is loaded automatically when present.
- Shell environment variables override `.env`; `.env` fills only missing variables.
- `environment`, `prepare.env`, and compatibility `prepare.env` values support `$VAR`, `${VAR}`, `${VAR:-default}`, `${VAR-default}`, `${VAR:?message}`, and `${VAR?message}` interpolation.
- Missing variables without defaults are errors.
- Required-variable forms fail at spec-load time with your own message: `${VAR:?message}` errors when `VAR` is unset **or** empty, while `${VAR?message}` errors only when `VAR` is unset (an empty value passes). The `message` is itself interpolated, and an empty message (`${VAR:?}`) falls back to a generic `'VAR' is required` diagnostic. Use these to fail fast at `validate`/`config` time instead of submitting a job that dies later on a missing credential.
- Use `$$` for a literal dollar sign in interpolated fields.
- Exec-form `command` and `entrypoint` lists cannot begin with an argument starting with `-` (which `srun` would parse as its own option).
- Variables that only the running job sets (`SLURM_PROCID`, `SLURM_LOCALID`, `SLURM_JOB_ID`, `SLURM_ARRAY_TASK_ID`, `CUDA_VISIBLE_DEVICES`, `HPC_COMPOSE_DIST_*`, ...) are rejected in `environment`, `x-env.env` (both top-level and service-level) and exec-form `command`/`entrypoint` items: these fields are interpolated on the submission host and reach the job as literal text, so `$$VAR` is not expanded per task either. Read such variables in a string-form `command` or `script`, or in the program.
- String-form shell snippets are still literal. For example, `$PATH` inside a string-form `command` is not expanded at plan time.
- hpc-compose adds defaults to every service step, before the service's own values, so a value you set for the same name wins: `OMP_NUM_THREADS` equal to the step's `cpus_per_task` when that is above 1 (skipped when `cpus_per_gpu` is set or for commands using `torchrun`, `torch.distributed.*`, `deepspeed`, `accelerate launch`, or `horovodrun`), `PYTHONUNBUFFERED=1`, and, when `slurm.scratch` is configured, `TMPDIR` set to the scratch directory. Set `PYTHONUNBUFFERED: ""` (or your own `OMP_NUM_THREADS`, `TMPDIR`) to change them.

For example, guarding a deployment target:

```yaml
environment:
  DEPLOY_ENV: "${DEPLOY_ENV:?set DEPLOY_ENV to staging or prod}"
```

With `DEPLOY_ENV` unset or empty, `hpc-compose validate` fails before submission:

```text
'DEPLOY_ENV' is required: set DEPLOY_ENV to staging or prod
```

## `env_file`

`env_file` pulls environment variables from one or more dotenv-style files (docker-compose compatibility), so you do not have to inline every value under `environment`.

Accepted forms:

```yaml
env_file: config/train.env          # string form
```

```yaml
env_file:                           # list form, later file wins
  - config/base.env
  - config/train.env
```

Rules:

- Files are read on the **submit host** (the machine running `hpc-compose`), relative to the compose file's directory — the same base as the `.env` loader. They are baked into the rendered submission script; they are **not** re-read inside the job and **not** staged to the compute node.
- Each line uses dotenv grammar: `KEY=VALUE`, optionally prefixed with `export`, with `#` comments and blank lines ignored and single/double quotes stripped. This is the same parser as `.env`.
- Merge precedence, lowest to highest: `env_file` entries in list order, then inline `environment:`. A later file overrides an earlier one; inline `environment:` overrides anything from `env_file`.
- File **contents are literal**: a value like `FOO=${BAR}` is kept verbatim with no `${...}` expansion (matching docker-compose and the `.env` loader). The env_file **paths are interpolated**, so `env_file: config/${STAGE}.env` resolves `${STAGE}` before the file is read.
- The merged keys are name-validated exactly like inline `environment`, so an unsafe name (e.g. a leading digit) is rejected.
- Failure modes are load-time errors with diagnostics: a missing file (`env_file ... does not exist`) or a malformed line (`env_file ... line N: must use KEY=VALUE syntax`).
- Redaction is identical to inline `environment:`: entries become `environment` pairs, so a sensitive-looking key (`*_TOKEN`, `*_KEY`, ...) is masked by name in `config`/`context` output, and a value that matches a declared `secrets:` value is masked by value. `env_file` values are **not** treated as secrets in bulk; a benign entry like `LOG_LEVEL=info` is shown verbatim.
- Unlike `.env`, `env_file` values are per-service and do **not** join the global interpolation map; you cannot reference them as `${VAR}` elsewhere in the spec.

## `volumes`

Accepted form:

```yaml
volumes:
  - ./app:/workspace
  - /shared/data:/data
  - /shared/reference:/reference:ro
```

Rules:

- Host paths are resolved against the compose file directory.
- Runtime mounts accept `host_path:container_path` and `host_path:container_path:ro|rw`.
- Pyxis mounts are passed through `srun --container-mounts=...`; Apptainer/Singularity mounts are passed as `--bind`.
- Every containerized service also gets an automatic shared mount at `/hpc-compose/job`, backed by the active job workspace on the host. For ordinary runs that is `<runtime-root>/<job-id>`; for resume-aware attempts it is `<runtime-root>/<job-id>/attempts/<attempt>`.
- The planner compares destinations after resolving repeated slashes, `.`, `..` and trailing slashes. For example, `/hpc-compose/./job/` and `/hpc-compose/job` name the same destination.
- `/hpc-compose/job` is reserved. With resume enabled, `/hpc-compose/resume` is also reserved. Services using configured scratch reserve its mount point. To use the scratch destination for an explicit volume instead, disable scratch on that service.
- The same destination can appear only once across `volumes` and `slurm.mpi.host_mpi.bind_paths`. Identical mappings coalesce. Different sources or access modes at one destination fail planning. An explicit volume or configured scratch takes precedence over an optional site mount such as `/scratch`.
- `shell --service` checks the same destinations against the tracked job's workspace, resume path and scratch mount.

<div class="callout warning">
  <p><strong>Warning</strong></p>
  <p>If a mounted file is a symlink, the symlink target must also be visible from inside the mounted directory. Otherwise the path can exist on the host but fail inside the container.</p>
</div>

## `depends_on`

Accepted forms:

```yaml
depends_on:
  - redis
```

```yaml
depends_on:
  redis:
    condition: service_started
```

```yaml
depends_on:
  redis:
    condition: service_healthy
```

Rules:

- List form means `condition: service_started`.
- Map form accepts `condition: service_started`, `condition: service_healthy`, and `condition: service_completed_successfully`.
- `service_healthy` requires the dependency service to define `readiness`.
- `service_started` waits only for the dependency process to be launched and still alive.
- `service_healthy` waits for the dependency readiness check to succeed.
- `service_completed_successfully` waits for the dependency to exit with status `0` before launching the dependent service, which is useful for one-shot DAG stages such as preprocess -> train -> postprocess.

## `readiness`

Supported types:

### Sleep

```yaml
readiness:
  type: sleep
  duration: 5
```

- `seconds` is required.
- This is a fixed delay, not evidence that the service can handle requests. `HPC013` warns when a `service_healthy` dependency uses it. Prefer TCP, HTTP, or log readiness for a live service, or a successful-completion dependency for a one-shot stage.

### TCP

```yaml
readiness:
  type: tcp
  host: 127.0.0.1
  port: 6379
  timeout: 30
```

- `host` defaults to `127.0.0.1`.
- `timeout` defaults to `60`.
- `port` and an explicit `timeout` must be at least `1`; an explicit `host` must not be empty.

### Log

```yaml
readiness:
  type: log
  pattern: "Server started"
  timeout: 60
```

- `timeout` defaults to `60`.
- `pattern` is matched as a **POSIX extended regular expression (`grep -E`)** against the service log file, not a literal substring. Escape regex metacharacters such as `(`, `)`, `+`, `?`, `[`, `]`, `{`, `}`, `.`, and `|` when matching a literal log line (for example `Uvicorn running on http://0\.0\.0\.0:8000 \(Press CTRL\+C to quit\)`).
- `pattern` must not be empty, and an explicit `timeout` must be at least `1`.

### HTTP

```yaml
readiness:
  type: http
  url: http://127.0.0.1:8080/health
  status_code: 200
  timeout: 30
```

- `status_code` defaults to `200`.
- `timeout` defaults to `60`.
- `url` must not be empty, `status_code` must be from `100` through `599`, and an explicit `timeout` must be at least `1`.
- The readiness check polls the URL through `curl`.

## `healthcheck`

`healthcheck` is accepted as migration sugar and is normalized into the readiness model.

```yaml
services:
  redis:
    image: redis:7
    healthcheck:
      test: ["CMD", "nc", "-z", "127.0.0.1", "6379"]
      timeout: 30s
```

Rules:

- `healthcheck` and `readiness` are mutually exclusive.
- Supported probe forms are a constrained subset:
  - `["CMD", "nc", "-z", HOST, PORT]`
  - `["CMD-SHELL", "nc -z HOST PORT"]`
  - plain string form `"nc -z HOST PORT"` (parsed like `CMD-SHELL`)
  - recognized `curl` probes against `http://` or `https://` URLs
  - recognized `wget --spider` probes against `http://` or `https://` URLs
- `timeout` maps to `timeout` (the **total** readiness wait budget, not a per-retry timeout).
- `disable: true` disables readiness for that service.
- `interval`, `retries`, and `start_period` are parsed but rejected.
- HTTP-style healthchecks normalize to `readiness.type: http` with `status_code: 200`.

## `assert`

`assert` defines post-run contracts for a service. Checks run in the rendered script's `cleanup()` after services are reaped and before artifact collection or stage-out. Any failed assertion marks the job failed, even when the service uses `slurm.failure_policy.mode: ignore`.

```yaml
services:
  train:
    image: trainer:latest
    command: python train.py
    assert:
      exit_code: 0
      artifacts_contain: "model/*.pt"
      max_duration: 7200
```

| Field | Shape | Notes |
| --- | --- | --- |
| `exit_code` | integer `0..255` | Expected final service exit code. |
| `artifacts_contain` | string | Glob that must match at least one path. Relative patterns resolve under `/hpc-compose/job`; absolute patterns must stay under `/hpc-compose/job`. |
| `max_duration` | positive integer | Maximum wall-clock seconds from first service launch to terminal service exit, including restart time. |

At least one assertion field is required. Assertion results are written into runtime `state.json`; `hpc-compose status --format json` includes them under each service's `assertions` object.

## Service-level `slurm`

These fields live under `services.<name>.x-slurm`.

| Field | Shape | Default | Notes |
| --- | --- | --- | --- |
| `nodes` | positive integer | omitted | Legacy shorthand: `1` for a helper step, or the full top-level allocation node count for a full-allocation distributed service. Partial multi-node counts require `placement.node_count`. |
| `placement` | mapping | omitted | Explicit node-index placement inside the allocation. |
| `ntasks` | positive integer | omitted | Adds `--ntasks` to that service's `srun`. |
| `ntasks_per_node` | positive integer | omitted | Adds `--ntasks-per-node` to that service's `srun`. When `ntasks` is also set, this is a per-node maximum; a partially filled layout is valid. |
| `cpus_per_task` | positive integer | omitted | Adds `--cpus-per-task` to that service's `srun`. Cannot be combined with service `cpus_per_gpu`. |
| `gpus` | positive integer | omitted | Adds `--gpus`. Cannot be combined with a `gpu:` `gres` request (validation error). |
| `gres` | string | omitted | Adds `--gres` to that service's `srun`. A GPU-carrying value cannot be combined with service `gpus` or `gpus_per_node`, and follows the top-level GPU grammar. A step without any GPU request gets all of the job's GPUs; `gres: none` gives it none. |
| `gpus_per_node` | positive integer | omitted | Adds `--gpus-per-node` to that service's `srun`. Cannot be combined with a `gpu:` service `gres`. |
| `gpus_per_task` | positive integer | omitted | Adds `--gpus-per-task` to that service's `srun`. |
| `cpus_per_gpu` | positive integer | omitted | Adds `--cpus-per-gpu` to that service's `srun`. Cannot be combined with service `cpus_per_task`. |
| `mem_per_gpu` | string | omitted | Adds `--mem-per-gpu` to that service's `srun`. Same grammar as top-level `mem`. |
| `gpu_bind` | string | omitted | Adds `--gpu-bind` to that service's `srun`. |
| `cpu_bind` | string | omitted | Adds `--cpu-bind` to that service's `srun`, overriding a top-level `cpu_bind`. Cannot be combined with the service's `hint` unless it only contains `verbose` or `quiet`. |
| `mem_bind` | string | omitted | Adds `--mem-bind` to that service's `srun`. |
| `distribution` | string | omitted | Adds `--distribution` to that service's `srun`. |
| `hint` | string | omitted | Adds `--hint` to that service's `srun`. Cannot be combined with the service's `cpu_bind` (other than `verbose` or `quiet`). |
| `time_limit` | string | omitted | Advisory per-service time limit. Validated against Slurm time formats but not passed to `srun`. `inspect` surfaces warnings when the limit exceeds allocation time or conflicts with dependencies. Accepted formats: `MM`, `MM:SS`, `HH:MM:SS`, `D-HH`, `D-HH:MM`, `D-HH:MM:SS`. |
| `extra_srun_args` | list of strings | omitted | Each item is one literal argument appended to the service's `srun` command; an item is not split as a shell command. Planner-owned service flags, their aliases, and incompatible launch/detachment modes are rejected. Use typed fields for nodes, tasks, CPU/GPU resources, and binding/distribution. Site-specific options may leave resource analysis unresolved. |
| `mpi` | mapping | omitted | Adds first-class MPI launch metadata and `srun --mpi=<type>`. |
| `failure_policy` | mapping | omitted | Per-service failure handling (`fail_job`, `ignore`, `restart_on_failure`). |
| `prologue` | string or mapping | omitted | Per-service shell hook run before each launch attempt. String shorthand runs on the host. |
| `epilogue` | string or mapping | omitted | Per-service shell hook run after each service exit attempt. String shorthand runs on the host. |
| `hooks` | list of mappings | omitted | Host-side event hooks for failure-policy transitions such as accepted restarts and crash-loop window exhaustion. |
| `scratch` | mapping | omitted | Per-service scratch opt-out. Set `enabled: false` to exclude a service from the shared scratch mount when top-level `slurm.scratch` is configured. |
| `parallelism` | mapping `{ tensor, pipeline }` | omitted | Descriptive per-service tensor/pipeline geometry. Validation-only and cross-checked against this service's `gpus_per_node`. See [`slurm.parallelism`](#slurmparallelism). |

`partition`, `qos`, and `account` are deliberately **absent** from this table. They are job-level attributes fixed at submission: a single hpc-compose allocation runs in exactly one partition/account/qos, so they cannot be routed per service. Setting `services.<name>.slurm.partition`/`qos`/`account` is a validation error that points you at the top-level [`slurm`](#slurm) fields. Routing different components to different partitions/accounts is a heterogeneous-job feature; see [Heterogeneous Jobs](roadmap.md#heterogeneous-jobs) on the roadmap.

### Global vs. per-service `slurm` precedence

Fifteen resource fields exist in **both** the top-level `slurm` block and each `services.<name>.x-slurm` block: `nodes`, `ntasks`, `ntasks_per_node`, `cpus_per_task`, `gpus`, `gres`, `gpus_per_node`, `gpus_per_task`, `cpus_per_gpu`, `mem_per_gpu`, `gpu_bind`, `cpu_bind`, `mem_bind`, `distribution`, and `hint`. They are **not** merged field-by-field into a single effective value. Instead they target two independent scopes:

- **Top-level `slurm`** renders the job's `#SBATCH` allocation header (the whole-job `sbatch` request).
- **Per-service `slurm`** renders that service's own `srun` step line inside the allocation.

The rule per field is:

| Field(s) | `#SBATCH` header (from top-level) | Service `srun` line (from per-service) |
| --- | --- | --- |
| `cpus_per_task` | Top-level value only. | Per-service value if set. Otherwise the `srun` line omits the flag and the step inherits the allocation's CPUs per task through the environment: hpc-compose exports `SRUN_CPUS_PER_TASK` from `SLURM_CPUS_PER_TASK`, so this also holds on Slurm 22.05–23.02, which stopped the inheritance. A service with `cpus_per_gpu` does not inherit it. |
| `cpu_bind` | Not rendered (`sbatch` has no `--cpu-bind`); the top-level value is exported as `SLURM_CPU_BIND`. | Per-service value if set; otherwise the step inherits the exported top-level value. |
| `gpus`, `gres`, `gpus_per_node`, `gpus_per_task`, `cpus_per_gpu`, `mem_per_gpu`, `gpu_bind`, `mem_bind`, `distribution`, `hint` | Top-level value only. | Per-service value only. If the service omits the field, its `srun` line omits the flag — the top-level value is **not** inherited onto the `srun` line. |
| `ntasks`, `ntasks_per_node` | Top-level value only. | Per-service value if set, otherwise the top-level value is inherited (per-service **overrides** global, then falls back to it). |
| `nodes` | Top-level value sizes the allocation (`#SBATCH --nodes`). | Per-service value selects how many of the already-allocated nodes the step spans (validated to be ≤ the allocation); it never enlarges the allocation. See [Multi-node placement rules](#multi-node-placement-rules). |

Consequences worth noting:

- A top-level `gpus`, `gres`, or the other GPU, `mem_bind`, `distribution` and `hint` fields sets the `#SBATCH` header but does **not** flow onto any service's `srun` line. Set these under `services.<name>.x-slurm` when a step needs the corresponding `srun` flag. Top-level `cpus_per_task` and `cpu_bind` reach steps through the environment, as described in the table.
- When comparable numeric allocation and service values are both explicit, planning rejects a service step that asks for more tasks, GPUs, GPUs per node/task, or CPUs per task/GPU than the allocation requested.
- The torchrun `--nproc-per-node` helper export (`HPC_COMPOSE_DIST_NPROC_PER_NODE`) is derived separately and *does* fall back from the service's `gpus_per_node`/`gres`/`gpus` to the top-level values; this affects only that descriptive env var, not the `srun` resource flags.

Static lint also compares potentially concurrent declared step requests against
known allocation and per-node budgets (`HPC010`, `HPC011`). It does not infer
missing CPU/GPU requests or divide task totals evenly between nodes. An explicit
scalar `OMP_NUM_THREADS` above the service's explicit `cpus_per_task` produces
`HPC012`; this concerns the injected launch setting, which commands or hooks may
later change. See [static resource checks](cli-reference.md#what-static-resource-checks-establish)
for the supported comparisons and analysis limitations.

Unlike `submit_args` directive lines, `extra_srun_args` entries are literal
argument-vector elements. Put an option and its separate value in separate list
items, or use `--option=value`; retain spaces inside a value as part of that
value. Quotes inside an item are literal characters, not an additional
shell-parsing layer. Raw options do not provide an escape from typed-field
ownership checks, and abbreviated option names (`--exclus` for `--exclusive`) are
rejected.

Items are never expanded at job time. `${VAR}` is interpolated once on the
submission host when the spec is loaded, and an escaped `$$VAR` stays the
literal text `$VAR` on the `srun` line, so job-time values such as
`$SLURM_JOB_ID` cannot be passed this way. Read them inside the service command
or script instead.

### `services.<name>.slurm.prologue` / `epilogue`

```yaml
services:
  trainer:
    image: trainer:latest
    command: python train.py
    slurm:
      prologue: |
        module load cuda/12.1
        nvidia-smi
      epilogue:
        context: container
        script: |
          tar czf /shared/logs-${SLURM_JOB_ID}.tar.gz /hpc-compose/job/logs
```

- Shape: either a block string, or a mapping with `script` and optional `context`.
- `context`: `host` (default) or `container`.
- Hook scripts are emitted as trusted shell and are not Compose-interpolated, so runtime variables such as `${SLURM_JOB_ID}` are preserved.
- Hooks run once per service launch attempt, including `restart_on_failure` retries.
- Host hooks run in the generated batch supervisor on the allocation's primary execution context. Container hooks wrap the service command inside the container and can use `/hpc-compose/job`.
- Hook stdout/stderr is written to the service log.
- Container hooks require an explicit `command` or `entrypoint`; image-default services cannot be wrapped.

### `services.<name>.slurm.hooks`

```yaml
services:
  trainer:
    image: trainer:latest
    command: python train.py
    slurm:
      failure_policy:
        mode: restart_on_failure
      hooks:
        - on: restart
          context: host
          script: |
            echo "Service $HPC_COMPOSE_SERVICE_NAME restarted (restart $HPC_COMPOSE_RESTART_COUNT)" >> /shared/restart.log
        - on: window_exhausted
          script: |
            printf '{"event":"window_exhausted","service":"%s","job":"%s"}\n' "$HPC_COMPOSE_SERVICE_NAME" "${SLURM_JOB_ID:-}" >> /shared/alerts.jsonl
```

- Shape: list of mappings with `on`, `script`, and optional `context`.
- `on`: `restart` or `window_exhausted`.
- `context`: `host` only. Omitted `context` defaults to `host`; `container` is rejected for event hooks. (Note: under `runtime.backend: host`, `context: container` is also rejected on `prologue` and `epilogue` hooks.)
- `restart` runs after a non-zero exit has passed the lifetime and rolling-window guards, after restart counters are recorded, and before backoff/relaunch.
- `window_exhausted` runs only when the rolling-window guard blocks another restart. It does not run for lifetime `max_restarts` exhaustion.
- Event hooks are best-effort observability hooks. A non-zero hook exit is logged to the service log and does not change the restart or failure-policy outcome.
- Compute nodes on shared clusters typically lack outbound internet access (and many site policies disallow compute-node webhook egress). Record structured state on shared storage for login-node or laptop `--remote` inspection, or configure Slurm controller mail via [`slurm.notify`](#slurmnotify).
- Event hook scripts are emitted as trusted shell and are not Compose-interpolated.
- Event hooks receive `HPC_COMPOSE_HOOK_PHASE`, `HPC_COMPOSE_SERVICE_NAME`, `HPC_COMPOSE_SERVICE_LOG`, `HPC_COMPOSE_SERVICE_EXIT_CODE`, `HPC_COMPOSE_ATTEMPT`, `HPC_COMPOSE_RESTART_COUNT`, `HPC_COMPOSE_MAX_RESTARTS`, `HPC_COMPOSE_WINDOW_SECONDS`, `HPC_COMPOSE_MAX_RESTARTS_IN_WINDOW`, and `HPC_COMPOSE_RESTART_FAILURES_IN_WINDOW`.

### `services.<name>.slurm.placement`

```yaml
slurm:
  nodes: 8
services:
  a:
    image: app:a
    slurm:
      placement: { node_range: "0-3" }
  b:
    image: app:b
    slurm:
      placement: { node_range: "4-7" }
  ps:
    image: app:b
    slurm:
      placement: { share_with: b }
```

Exactly one selector is required:

| Field | Shape | Notes |
| --- | --- | --- |
| `node_range` | string | Zero-based inclusive allocation indices, for example `"0-3"` or `"0-3,6"`. |
| `node_count` | integer | Selects this many eligible nodes starting at `start_index`, default `0`. |
| `node_percent` | integer `1..100` | Selects `ceil(percent * eligible_nodes / 100)`, minimum one node. |
| `share_with` | string | Reuses another service's resolved node set for explicit co-location. |

Optional fields:

- `start_index`: applies to `node_count` and `node_percent`.
- `exclude`: zero-based allocation indices removed from the eligible set and passed to `srun --exclude`.
- `allow_overlap`: permits intentional overlap with another explicit placement.

Node indices are resolved against the Slurm allocation order from `scontrol show hostnames "$SLURM_JOB_NODELIST"`. At runtime, containers receive both allocation-wide metadata (`HPC_COMPOSE_NODELIST`) and service-scoped metadata (`HPC_COMPOSE_SERVICE_NODELIST`, `HPC_COMPOSE_SERVICE_NODELIST_FILE`, `HPC_COMPOSE_SERVICE_PRIMARY_NODE`, `HPC_COMPOSE_SERVICE_NODE_COUNT`).

### `services.<name>.slurm.mpi`

```yaml
slurm:
  nodes: 2
services:
  trainer:
    image: mpi-image:latest
    command: /usr/local/bin/train
    slurm:
      nodes: 2
      ntasks_per_node: 4
      mpi:
        type: pmix_v4
        profile: openmpi
        implementation: openmpi
        expected_ranks: 8
        host_mpi:
          bind_paths:
            - /opt/site/openmpi:/opt/site/openmpi:ro
          env:
            MPI_DIR: /opt/site/openmpi
```

- Shape: mapping
- Default: omitted
- `type` is an exact `srun --mpi=<type>` plugin token. Common values include `pmix`, `pmix_v4`, `pmi2`, `pmi1`, and `openmpi`; use `srun --mpi=list` or `hpc-compose doctor cluster-report` on the target cluster to discover site-specific values.
- Notes:
  - Rendered as `--mpi=<type>` on the service's `srun` command.
  - `profile` is optional compatibility metadata used for validation, cluster-profile diagnostics, and `doctor mpi-smoke` output. Supported values are `openmpi`, `mpich`, and `intel_mpi`.
  - `profile` does not auto-select or rewrite `type`; use the exact token that your cluster reports through `srun --mpi=list`.
  - `launcher` defaults to `srun`; other launchers are rejected.
  - `implementation` is optional metadata for diagnostics. Supported values are `openmpi`, `mpich`, `intel_mpi`, `mvapich2`, `cray_mpi`, `hpe_mpi`, and `unknown`.
  - When both `profile` and `implementation` are set, they must describe the same MPI family.
  - `expected_ranks`, when set, must match the resolved Slurm task geometry.
  - `host_mpi.bind_paths` uses `host_path:container_path[:ro|rw]` syntax, is validated like service volumes, and is automatically mounted into the service.
  - `host_mpi.env` is injected into the service environment after normal service environment entries.
  - Cannot be combined with raw `--mpi...` entries in `extra_srun_args`.
  - MPI services receive `HPC_COMPOSE_MPI_TYPE` and `HPC_COMPOSE_MPI_HOSTFILE`.
  - MPI services also receive `HPC_COMPOSE_MPI_PROFILE` when `profile` is set and `HPC_COMPOSE_MPI_IMPLEMENTATION` when `implementation` is set or implied by `profile`.
  - `hpc-compose doctor mpi-smoke -f compose.yaml --service trainer` renders a smoke probe for the service; add `--submit` to run it through Slurm. `hpc-compose doctor fabric-smoke -f compose.yaml --service trainer --checks auto` extends the same pattern with NCCL, UCX, OFI, and InfiniBand diagnostics when available. Smoke plans keep allocation and MPI launch settings, but strip application workflow blocks such as setup, scratch staging, resume metadata, artifacts, and burst-buffer directives.

Profile-specific compatibility checks are intentionally conservative:

- `profile: openmpi` expects a PMIx-capable `type` such as `pmix` or `pmix_v*`, with `pmi2` accepted as a fallback.
- `profile: mpich` expects `pmi2` or a PMIx-capable setup.
- `profile: intel_mpi` expects `pmi2`; preflight and doctor warn when no `I_MPI_PMI_LIBRARY` or cluster-profile PMI2 library is visible.

### `services.<name>.slurm.failure_policy`

```yaml
services:
  worker:
    image: python:3.11-slim
    slurm:
      failure_policy:
        mode: restart_on_failure
        max_restarts: 3
        backoff: 5
        window: 60
        max_restarts_in_window: 3
```

| Field | Shape | Default | Notes |
| --- | --- | --- | --- |
| `mode` | `fail_job` \| `ignore` \| `restart_on_failure` | `fail_job` | `fail_job` keeps fail-fast behavior. `ignore` keeps the job running after non-zero exits. `restart_on_failure` restarts on non-zero exits only. |
| `max_restarts` | integer | `3` when `mode=restart_on_failure` | Required to be at least `1` after defaults are applied. Valid only for `restart_on_failure`. |
| `backoff` | integer | `5` when `mode=restart_on_failure` | Fixed delay between restart attempts. Required to be at least `1` after defaults are applied. Valid only for `restart_on_failure`. |
| `window_seconds` | integer | `60` when `mode=restart_on_failure` | Rolling window for counting restart-triggering exits. Required to be at least `1` after defaults are applied. Valid only for `restart_on_failure`. |
| `max_restarts_in_window` | integer | resolved `max_restarts` when `mode=restart_on_failure` | Maximum restart-triggering exits allowed within `window_seconds`. Required to be at least `1` after defaults are applied. Valid only for `restart_on_failure`. |

Rules:

- In a multi-node allocation, implicit helper services are pinned to `HPC_COMPOSE_PRIMARY_NODE`.
- Explicit service placements may not overlap unless one side sets `placement.allow_overlap: true` or uses `placement.share_with`.
- `max_restarts`, `backoff`, `window_seconds`, and `max_restarts_in_window` are rejected unless `mode: restart_on_failure`.
- Restart attempts count relaunches after the initial launch.
- Restarts trigger only for non-zero exits.
- `restart_on_failure` enforces both a lifetime cap (`max_restarts`) and a rolling-window cap (`max_restarts_in_window` within `window_seconds`) during one live batch-script execution.
- If you omit the rolling-window fields, `restart_on_failure` still enables default crash-loop protection with `window: 60` and `max_restarts_in_window: <resolved max_restarts>`.
- Services configured with `mode: ignore` cannot be used as dependencies in `depends_on`.

Examples:

Use the defaults when you only need bounded retries:

```yaml
services:
  worker:
    image: python:3.11-slim
    slurm:
      failure_policy:
        mode: restart_on_failure
```

That resolves to:

- `max_restarts: 3`
- `backoff: 5`
- `window: 60`
- `max_restarts_in_window: 3`

Use explicit fields when you need a larger lifetime budget but still want a tighter crash-loop guard:

```yaml
services:
  worker:
    image: python:3.11-slim
    slurm:
      failure_policy:
        mode: restart_on_failure
        max_restarts: 8
        backoff: 10
        window: 60
        max_restarts_in_window: 3
```

Semantics:

- The initial launch does not count as a restart.
- `restart_count` counts granted relaunches after the initial launch.
- `max_restarts_in_window` counts restart-triggering non-zero exits whose timestamps still satisfy `now - event < window_seconds`.
- If a non-zero exit would exceed the rolling-window cap, the job fails immediately and that blocked exit is not recorded as a consumed restart.
- Successful exits do not trigger restarts and do not add entries to the rolling window.
- The rolling window is attempt-local to one live batch-script execution. It is not hydrated from prior `state.json`, resume metadata, or Slurm requeue history.
- `slurm.hooks` can observe accepted `restart` events and blocked `window_exhausted` events without changing the policy decision.

Tracked state:

- `status --format json` includes `failure_policy_mode`, `restart_count`, `max_restarts`, `window_seconds`, `max_restarts_in_window`, `restart_failures_in_window`, and `last_exit_code` for each tracked service.
- Text `status` renders the live rolling-window budget as `window=<current>/<max>@<seconds>s`.

Unknown keys under top-level `slurm` or per-service `slurm` cause hard errors.

## `prepare`

`prepare` lets a service build a prepared runtime image from its base image before submission across any container backend (`pyxis`, `apptainer`, `singularity`). It accepts either a list of shell commands (`prepare: ["pip install click"]`) or a full mapping:

```yaml
services:
  app:
    image: python:3.11-slim
    prepare:
      commands:
        - pip install --no-cache-dir numpy pandas
      mounts:
        - ./requirements.txt:/tmp/requirements.txt
      env:
        PIP_CACHE_DIR: /tmp/pip-cache
      root: true
```

| Field | Shape | Default | Notes |
| --- | --- | --- | --- |
| `commands` | list of strings | required when `prepare` is present | Each command runs through the selected backend's writable prepare flow. |
| `mounts` | list of `host_path:container_path` strings | omitted | Visible only during prepare. Relative host paths resolve against the compose file directory. |
| `env` | mapping or list of `KEY=VALUE` strings | omitted | Passed only during prepare. Values support the same interpolation rules as `environment`. |
| `root` | boolean | `true` | Controls whether prepare commands request root/fakeroot behavior where the backend supports it. |

Rules:

- If `prepare` is present, `commands` cannot be empty.
- `prepare` is rejected when `runtime.backend` is `host`.
- Local files and bounded directories in `prepare.mounts` are content-hashed into the prepared image cache key so unchanged mounts reuse cached images; if any mount source is missing, unreadable, or exceeds the fingerprint limit at plan time, the service rebuilds on `prepare` or `up`.
- Prepare mounts use the same normalized destination checks within the prepare step. Runtime reservations apply only when launching services.
- Remote base images are imported under `cache_dir/base`.
- Prepared images are exported under `cache_dir/prepared`.
- Unknown keys under `prepare` cause hard errors.

## Formal Language Grammar

The structural schema of `hpc-compose` spec v2 is defined machine-readably in `schema/hpc-compose.schema.json` (Draft-07 JSON Schema, emitted by `hpc-compose schema`). The EBNF micro-grammars and 8-stage evaluation semantics below normatively define every string shorthand, interpolation rule, and overlay merge invariant.

### EBNF Micro-Grammars

```ebnf
(* Identifiers *)
service_name    = ALPHA_NUM , { ALPHA_NUM | "_" | "." | "-" } ;
env_name        = ( ALPHA | "_" ) , { ALPHA | DIGIT | "_" } ;

(* SpecDuration: non-negative integer seconds OR strictly descending h/m/s components *)
spec_duration   = uint64_yaml_int
                | dur_hours , [ dur_minutes ] , [ dur_seconds ]
                | dur_minutes , [ dur_seconds ]
                | dur_seconds ;
dur_hours       = uint , "h" ;
dur_minutes     = uint , "m" ;
dur_seconds     = uint , "s" ;

(* Readiness shorthand: bare port int, host:port, tcp://, http(s)://, sleep:, log: *)
readiness_short = port_int
                | "http://" , uri_rest
                | "https://" , uri_rest
                | "tcp://" , host , ":" , port_uint
                | "tcp:" , port_uint
                | host_no_scheme , ":" , port_uint
                | "sleep:" , ( uint | spec_duration )
                | "log:" , ere_pattern ;

(* Phase trigger shorthand *)
phase_trigger   = "marker"
                | service_name , ":marker"
                | service_name , ":" , ( "started" | "healthy" | "ready" | "exited" )
                | service_name , ":log:" , ere_pattern ;

(* Slurm signal shorthand: [B:]<NAME>@<DURATION> *)
signal_short    = [ "B:" ] , signal_name , "@" , ( uint | spec_duration ) ;
signal_name     = "USR1" | "USR2" | "TERM" | "INT" | "HUP" | "CONT" | "ALRM"
                | "SIGUSR1" | "SIGUSR2" | "SIGTERM" | "SIGINT" | "SIGHUP" ;

(* Slurm dependency shorthand *)
dep_short       = "singleton"
                | slurm_job_id
                | ( "afterok" | "afterany" | "afternotok" ) , ":" , slurm_job_id ;
slurm_job_id    = pos_uint , [ "_" , uint ] ;

(* Service placement shorthand *)
placement_short = nonneg_int                           (* single node_range *)
                | "nodes:" , node_range_expr
                | "node:" , node_range_expr
                | "count:" , pos_uint
                | pos_uint , "%"
                | "share:" , service_name
                | node_range_expr ;

(* Service failure_policy shorthand *)
failure_short   = "fail_job" | "abort" | "ignore" | "restart" | "restart_on_failure" ;

(* Submit-host variable interpolation *)
interp_expr     = "$$"                                 (* literal "$" *)
                | "$" , env_name
                | "${" , env_name , "}"
                | "${" , env_name , ":-" , interp_val , "}"
                | "${" , env_name , "-"  , interp_val , "}"
                | "${" , env_name , ":?" , err_msg , "}"
                | "${" , env_name , "?"  , err_msg , "}" ;
```

**Interpolation & literal-regex exemptions:**

- Submit-host interpolation expands `interp_expr` in typed string fields (`image`, `volumes`, `working_dir`, `env_file`, `environment`, `modules`, `spack`, `slurm.*`, `prepare.*`, `command` list elements, `readiness.url`, `readiness.host`, `slurm.notify.to`, `slurm.dependency.id`).
- **Never interpolated (always literal):**
  - `services.<name>.script` and single-line string-form `services.<name>.command` (shell variables expand at job runtime; `HPC018` warns if `$$VAR` appears inside `script:`).
  - Regex patterns: `readiness.pattern` (`type: log`), `slurm.phases[*].enter`/`exit` `pattern` (`type: log`), and `slurm.extract[*].pattern` (so `$` end-of-line anchors never collide with variable expansion).
  - `slurm.setup`, `slurm.burst_buffer.directives`, and service hook `script` bodies.

### Normative 8-Stage Evaluation & Merge Pipeline

Every spec-reading command (`validate`, `lint`, `config`, `plan`, `inspect`, `render`, `preflight`, `up`, `run`, `test`) executes the exact same 8 deterministic stages:

1. **YAML Parse & Tag Capture:** Parse each compose file as a `serde_norway::Value`, preserving `!reset` and `!override` YAML tags and rejecting non-mapping roots.
2. **Per-File Shorthand Desugaring:** Before any merge occurs, expand every shorthand scalar/list in each file into a **minimal partial mapping** containing only the authored fields (omitting defaulted keys so overlay merges preserve base fields). Integer `version: 2` normalizes to `"2"`.
3. **Recursive `extends:` Resolution:** Resolve root `extends:` and service `extends:` chains depth-first (rejecting cycles), merging parent → child with the unified merge algebra below.
4. **Left-to-Right `-f` Overlay Merge:** Merge multi-file stacks (`-f base.yaml -f site.yaml ...`) left-to-right using the **identical** merge algebra as `extends:`:
   - `!reset` removes the key from the target mapping.
   - `!override` replaces the target value wholesale without recursive merge.
   - `environment` and `depends_on` normalize list↔map and merge by key.
   - `volumes` deduplicate by normalized container target path (child replaces matching target).
   - Tagged/exclusive unions (`readiness`, `phases[*].enter`/`exit`, `placement`, `failure_policy`) perform **variant-aware replacement**: matching variants merge recursively; switching variant/selector replaces the entire block cleanly.
   - Replace-lists (`command`, `entrypoint`, `slurm.complete_on`, `slurm.metrics.collectors`) replace wholesale; other lists append base-first with deduplication.
   - Relative host paths anchor to the **first** `-f` file's directory.
5. **Secret Resolution & `${VAR}` Interpolation:** Resolve top-level `secrets:` (`file:` or `env:`) into the secret-tagged interpolation map (precedence: process env > `.env` > `secrets:`), then interpolate eligible string leaves while recording redaction spans.
6. **Strict Typed Deserialization:** Validate allowed root/service key whitelists (with v1→v2 migration hints) and deserialize into Rust structs with `#[serde(deny_unknown_fields)]`.
7. **Semantic Validation & Lowering:** Enforce cross-field invariants (e.g., `gpus` vs `gres`, `parallelism` geometry, `complete_on` vs `assert.exit_code`, `SpecDuration` bounds, service name regex, portable ERE regexes) and lower `script:` into `["/bin/sh", "-lc", <body>]`.
8. **Resource Profile & Settings Defaults:** Apply `.hpc-compose/settings.toml` defaults (`[resource_profiles.<name>]`, `cache_dir`, `runtime_root`) strictly as lower-precedence fallbacks beneath explicit spec values.

## Unsupported Compose keys

These common Docker Compose keys are rejected with explicit migration-hint messages (linking to [Migrating from Docker Compose](docker-compose-migration.md)):

- `build` (use `image:` + `prepare`)
- `ports`, `expose`, `links`, `hostname`, `container_name`, `extra_hosts`
- `networks`, `network_mode`
- Compose `restart` (use `services.<name>.slurm.failure_policy`)
- `deploy`, `mem_limit`, `cpus`, `shm_size`, `ulimits`, `devices`
- `user`, `privileged`, `cap_add`, `cap_drop`, `security_opt`
- `profiles`, `configs`, `logging`, `labels`, `tty`, `stdin_open`, `stop_signal`, `stop_grace_period`

Any other unknown key at the top level or service level is also rejected.

Separately, `services.<name>.slurm.partition`, `.qos`, and `.account` are rejected — not for Compose-compatibility reasons, but because a single hpc-compose allocation runs in one partition/account/qos and these cannot be routed per service. Set them at the top-level [`slurm`](#slurm), or see [Heterogeneous Jobs](roadmap.md#heterogeneous-jobs) for why heterogeneous allocations are currently out of scope.

## Related Docs

- [CLI Reference](cli-reference.md)
- [Glossary](glossary.md)
- [Full Example Specs](example-source.md)
- [Roadmap and Non-Goals](roadmap.md)
- [Examples](examples.md)
