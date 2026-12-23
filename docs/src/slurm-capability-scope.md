# Supported Slurm features

This page lists which Slurm features `hpc-compose` supports directly, which you can still pass through by hand, and which it leaves out on purpose.

`hpc-compose` turns one Compose-like file into one Slurm job. Each service runs as one or more `srun` steps inside that job, using Pyxis/Enroot, Apptainer, Singularity or software installed on the host. It does not try to cover every Slurm command.

## First-class support

These capabilities are modeled, validated, and intentionally supported by the planner, renderer, and tracked-job workflow.

| Area | Support |
| --- | --- |
| Allocation model | One Slurm allocation per application |
| Submission flow | `plan`, `validate`, `config`, `inspect`, `preflight`, `prepare`, `render`, `explain`, `up`, `test`, `dev`, `alloc`, `run`, `shell` (`--image` and `--service`), `notebook`, `doctor` (including `cluster-report --diff/--check`), `debug` |
| Tracked job workflow | `jobs list` (including `--lineage`, `--all-profiles`), `jobs export`, `status`, `ps`, `watch`, `stats`, `logs`, `diff`, `reach`, `pull`, `restart`, `down` (`--graceful`), `cancel` (`--graceful`), `artifacts`, `clean`, `--archive-root` offline replay, cache inspection/pruning |
| Top-level Slurm fields | `job_name`, `partition`, `account`, `qos`, `reservation`, `licenses`, `time`, `nodes`, `ntasks`, `ntasks_per_node`, `cpus_per_task`, `mem`, `gres`, `gpus`, GPU/CPU binding fields, `constraint`, `output`, `error`, `chdir`, `array`, `dependency` (job id and/or `singleton`), `requeue`, `signal`, `complete_on`, `teardown_grace`, `parallelism`, `cache_dir`, `enroot_temp_dir`, `runtime_root`, `cleanup`, `metrics`, `watchdog`, `artifacts`, `resume`, `notify` |
| Service step fields | `nodes`, `placement`, `ntasks`, `ntasks_per_node`, `cpus_per_task`, `gres`, `gpus`, GPU/CPU binding fields, `parallelism`, `time_limit`, `failure_policy`, `mpi` |
| Multi-node model | Single-node jobs, full-allocation distributed steps, and explicit node-index partitioning within one allocation |
| Runtime orchestration | `depends_on`, readiness checks, one-shot completion dependencies, service failure policies, primary-node helper placement, explicit co-location through `placement.share_with` |
| Service hooks | Per-service `prologue` and `epilogue` lifecycle hooks, plus host-side `restart` and `window_exhausted` event hooks |
| Runtime workflow | Pyxis/Enroot `.sqsh`, Apptainer/Singularity `.sif`, host runtime commands, `prepare`, shared cache handling |
| Scratch and staging | `slurm.scratch`, `stage_in`, `stage_out`, per-service scratch opt-out, raw `#BB`/`#DW` burst-buffer directives |
| Job tracking | Scheduler state via `squeue`/`sacct`, step stats via `sstat`, tracked logs, runtime state, metrics, artifacts, resume metadata |

## Raw pass-through

These capabilities preserve site-specific options. `hpc-compose` checks typed-field ownership and incompatible launch modes, but does not model every option's Slurm semantics.

| Mechanism | What it allows |
| --- | --- |
| `slurm.submit_args` | One quote-aware `#SBATCH ...` directive line per item, for site-specific flags such as `--comment` |
| `services.<name>.slurm.extra_srun_args` | One literal `srun` argument per item; shell splitting is not applied |

Pass-through is appropriate when a site-specific flag is useful but does not justify a first-class schema field. `hpc-compose` rejects line breaks and null bytes in raw `#SBATCH` entries, planner-owned flags and aliases, and launch/detachment modes that break generated-script supervision. Supported site-specific options remain usable; unknown effects are reported as [analysis limitations](cli-reference.md#what-static-resource-checks-establish), not evidence that resource requests fit.

## Unsupported or out of scope

These capabilities are intentionally outside the product seam.

| Area | Status |
| --- | --- |
| Admin-plane Slurm management | Out of scope |
| `sacctmgr` account administration | Out of scope |
| Reservation creation or lifecycle management | Out of scope |
| Slurm federation / cross-cluster job scheduling | Out of scope (note: targeting separate clusters via named `--profile` settings and `jobs list --all-profiles` *is* supported) |
| Generic `scontrol` mutation | Out of scope |
| Broad cluster inspection tools such as a full `sinfo` / `sprio` / `sreport` frontend | Out of scope |
| Background submit daemons or reservations | Out of scope |
| Dynamic scheduling or bin packing across nodes | Not supported; use explicit `services.<name>.slurm.placement` selectors |
| Heterogeneous jobs | Not supported |
| Slurm arrays | Supported only through `slurm.array` for detached Slurm submissions. Local mode and live watch do not fan out array tasks. |
| Compose `build`, `ports`, custom networks, `restart` policy, `deploy` | Not supported |

## Non-goals

`hpc-compose` should not grow into a generic Slurm administration layer. In particular, it will not broaden into `sacctmgr`, reservation management, federation control, or generic `scontrol` mutation. Those are real Slurm features, but they do not fit the “one application, one allocation, tracked runtime workflow” seam this tool is built around.

## Related Docs

- [Why hpc-compose](why-hpc-compose.md)
- [How it works](execution-model.md)
- [Choose a runtime](runtime-backends.md)
- [YAML fields](spec-reference.md)
