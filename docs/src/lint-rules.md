# Lint Rules

Finding codes are the entries of the Slurm job-script anti-pattern catalog that a finding detects, for example `AP-F25`. Each finding names its catalog entry, failure mechanism (for example `M4.1.4`), consequences (`F1` failure, `F2` performance, `F3` waste, `F4` shared infrastructure, `F5` turnaround, `F6` reproducibility, `F7` maintainability, `F8` security), the catalog's best practice and, when the sources name one, the case in which the pattern is benign. In JSON these are the `code` and `catalog` fields. The earlier `HPC` codes remain valid as aliases: text output shows them next to the catalog code (`AP-F25 (HPC001)`), and JSON findings keep them in `legacy_code`. Rules without a catalog entry keep an `HPC` code (`HPC003`, `HPC006`).

`lint` runs every rule below. The rules that came before the catalog coding and
are lint-only are `AP-F25` (`HPC001`), `AP-B07` (`HPC002`), `HPC003`, `AP-I06`
(`HPC004`, `HPC005`), `HPC006`, `AP-H14` (`HPC007`) and `AP-B05` (`HPC009`).
`AP-J29` (which reads the spec file as written) and `AP-A36` (which needs the
project directory) also run only in `lint` and the Language Server. All other rules are shared static checks: they also appear in the Language
Server, preflight, and `up`, including `up --dry-run` and `up --no-preflight`.
A dry run reports these findings without host probes, preparation, SSH, Slurm
contact, or job launch. The submission-environment check (`AP-A11`, formerly
`HPC014`) belongs to preflight and submission; it is separate from
host-independent lint and editor diagnostics.

Shell text in a spec (string-form or `sh -c` commands, `script:`, `x-slurm.setup`,
prologue, epilogue and event hooks, and `x-runtime.prepare.commands`) is also
checked for the shell anti-patterns of the catalog, such as background steps
without `wait`, `nohup`, polling loops over `squeue`, self-resubmission,
unpinned or `--user` installs, `curl | sh`, unguarded `rm -rf $VAR` and servers
bound to every interface. These findings name the field and the line in it.
`hpc-compose scan` runs the same analysis, plus the `#SBATCH` directive rules,
over plain batch and driver scripts.

To select or ignore rules, or change their severity, see
[Rule selection](cli-reference.md#rule-selection). For what the resource
comparisons establish, see
[static resource checks](cli-reference.md#what-static-resource-checks-establish).

| Code | Severity | Trigger | Recommendation |
| --- | --- | --- | --- |
| `AP-F25` (`HPC001`) | warning | A service uses `depends_on` with `condition: service_started`. This waits for the upstream to launch, even when that upstream has a `readiness` probe; it does not wait for the probe to pass. | If readiness is required, configure an upstream `readiness` probe and use `service_healthy`. Keep `service_started` when launch ordering alone is intentional. Use `service_completed_successfully` for one-shot dependencies. |
| `AP-B07` (`HPC002`) | warning | `x-slurm.mem` gives fewer than 512 MiB or more than 512 GiB per requested CPU. `x-slurm.mem` is per node, so the ratio uses the CPUs requested on the busiest node; `mem: 0` (all node memory) is not checked. Very low ratios may OOM; very high ratios may queue poorly or violate site policy. | Adjust `x-slurm.mem` or CPU/task counts to land in the expected band. |
| `HPC003` | warning | A service with `failure_policy.mode: ignore` has a writable mount from a shared cache path. Ignored failures can leave corrupt state for subsequent jobs. | Use a read-only mount, write to job-local scratch, or avoid `mode: ignore` for services that mutate shared state. |
| `AP-I06` (`HPC004`) | warning | `x-slurm.cache_dir` resolves under a node-local root (`/tmp`, `/var/tmp`, `/private/tmp`, `/dev/shm`). Compute nodes typically cannot see these paths, so the cache is rebuilt every job. | Point `x-slurm.cache_dir` at shared storage visible from both login and compute nodes. Advisory only; `--fix` will not rewrite paths. |
| `AP-I06` (`HPC005`) | warning | A service `volumes` host path lives under a node-local root. The mount will be missing or empty on compute nodes. | Move the host path under shared storage, or use job-local scratch. Advisory only; `--fix` will not rewrite paths. |
| `HPC006` | warning (fixable for leaf-local edges) | A `depends_on` edge has no explicit `condition:` (list-form `depends_on: [name]`, or mapping form with the `condition:` key omitted). The implicit `service_started` default is easy to misread. | Make the condition explicit. `hpc-compose lint --fix` writes the current default for edges declared in the current file, preserving comments and formatting elsewhere. For inherited edges, edit the source `depends_on` block in the `extends` source. |
| `AP-H14` (`HPC007`) | warning | A service's remote image uses a mutable or missing tag (`:latest`, or no tag at all) instead of an immutable pin. Such tags drift, so a rerun can silently pull a different image — and a typo'd tag is only caught at Enroot import time. | Pin by digest (`repo/name@sha256:...`), or at least an explicit non-`latest` version tag, for reproducible runs. Advisory only; `lint --fix` will not rewrite image references. |
| `AP-D11` (`HPC008`) | warning | An explicit task total exceeds `nodes * ntasks_per_node`. With an explicit total, `ntasks_per_node` is a maximum; a smaller total is a valid partial layout. Checked at both the top level and per service. | Reconcile the total task request, node count, and per-node maximum. Do not increase a valid partial total just to make the product equal. |
| `AP-B05` (`HPC009`) | warning | `x-slurm.mem` or `mem_per_gpu` is a bare number with no unit suffix. Slurm reads an unsuffixed memory request as megabytes (MB), which is a frequent surprise. Checked at both the top level and per service. | Add an explicit unit suffix (e.g. `4G`, `512M`). |
| `AP-D22` (`HPC010`) | warning | Known declared CPU requests from potentially concurrent services exceed a known declared allocation or per-node CPU budget. | Review the named services and arithmetic. Correct the allocation or step requests, placement, or completion dependencies to express the intended execution. |
| `AP-E26` (`HPC011`) | warning | Known declared GPU requests from potentially concurrent services exceed a known declared allocation or per-node GPU budget. | Review the named services, GPU request encoding, placement, and completion dependencies. |
| `AP-D27` (`HPC012`) | warning | An explicitly injected, positive scalar `OMP_NUM_THREADS` exceeds that service's explicit `cpus_per_task`. | Align the declared launch settings with the intended thread count and CPU request. Application code or hooks may change the value later. |
| `AP-F25` (`HPC013`) | warning | A `service_healthy` dependency relies on an upstream `readiness.type: sleep`. A fixed delay only proves that time elapsed. | Use TCP, HTTP, or log readiness that observes the service, or `service_completed_successfully` for a one-shot stage. |
| `AP-A11` (`HPC014`) | warning (preflight/submission) | A resource-related `SBATCH_*` variable from the supported allowlist differs from a configured directive or supplies a resource option outside the spec. Matching values are benign. | Unset unintended overrides and express the intended request in the spec where a typed field exists. Only allowlisted resource values are shown, with escaping and length limits; the check does not edit the environment. |
| `AP-J03`, `AP-A22`, `AP-A26`, `AP-A20`, `AP-A29`, `AP-D04`, `AP-I06` (`HPC900`) | warning | Cluster profile advisory: the site cluster profile (`doctor cluster-report`) detected a runtime-plan mismatch such as a shared-cache path, port-range overlap, or MPI configuration concern. | Inspect the finding message for the specific cluster-level concern and adjust the spec or cluster profile accordingly. |
| `AP-C03` | warning | `x-slurm.time` is not set, so the partition's default time limit applies. | Set `x-slurm.time` to the expected runtime plus a margin, within the partition limit. |
| `AP-C06` | warning | `x-slurm.time` or a service `time_limit` has two fields (`24:00`), which Slurm reads as minutes:seconds. | Write `HH:MM:SS` if hours were meant. |
| `AP-B03` | warning | `runtime.gpu: nvidia`, the `gpu` metrics collector or the GPU watchdog imply GPU work, but nothing requests GPUs. | Request GPUs at the allocation and, where steps need them, per service. |
| `AP-H43` | warning | Apptainer or Singularity with `runtime.gpu: none` while GPUs are requested, so containers get no `--nv`. | Remove `runtime.gpu: none`; `auto` adds `--nv` when GPUs are requested. |
| `AP-B06` | warning | `x-slurm.mem: 0` (all node memory) without an `--exclusive` entry in `submit_args`. | Request the memory the job needs, or add `--exclusive`. |
| `AP-I09` | warning | `x-slurm.scratch` is removed at the end (`cleanup: always` or `on_success`), or burst-buffer lines are set, and no `stage_out` copies results back. | Add `stage_out` entries, or set `cleanup: never` for temporary-only scratch. |
| `AP-A04` | warning | An `#SBATCH` value (`name`, typed strings, `submit_args`) still contains `$`, a backtick or a leading `~` after interpolation; sbatch does not expand it. | Compute the value before submission or use Slurm filename patterns (`%u`, `%x`, `%j`). |
| `AP-G06` | warning | `x-slurm.array` has 100 or more tasks and no `%N` concurrency limit. | Append a limit sized to the shared resource, for example `1-500%50`. |
| `AP-G08` | warning | An array job's `output`/`error` pattern has no `%a`. | Name array logs with `%A_%a`. |
| `AP-G05` | warning | `x-slurm.array` is set, but no command, environment value or setup line reads `SLURM_ARRAY_TASK_ID`. | Select each task's input from the task index, read at run time in a string-form `command` or `script`, or in the program. Exec-form arguments and environment values are not expanded in the job. |
| `AP-D01` | warning | Allocated nodes that no service's placement covers. | Reduce `x-slurm.nodes` or place services on the idle nodes. |
| `AP-C15` | warning | `x-slurm.requeue: true` without `x-slurm.resume`. | Declare `resume` (with `signal`), or disable requeue for a job that is not restart-safe. |
| `AP-F08` | warning | `x-slurm.resume` without `x-slurm.signal`, or `signal.at_seconds` not shorter than `time`. | Request a pre-timeout signal with enough lead time and checkpoint on it. |
| `AP-C12` | warning | `x-slurm.time` of 24 h or more (or unlimited) without `x-slurm.resume`. | Checkpoint and declare `resume`, or split the run into chained jobs. |
| `AP-C07` | warning | A service `time_limit` or `assert.max_duration_seconds` exceeds `time` minus `signal.at_seconds`. | Keep in-job budgets within the allocation, or raise `time`. |
| `AP-A12` | warning | A service requests GPUs, or more CPUs per node, than the allocation header requests. | Request the resources at the top level as well. |
| `AP-A01` | warning | An `#SBATCH` line in `x-slurm.setup` or a service script, where sbatch never reads it. | Use typed `x-slurm` fields or `submit_args`. |
| `AP-A09` | warning | A `#PBS`, `#BSUB`, `#$` or `#@` directive line in `x-slurm.setup` or a service script. | Use typed `x-slurm` fields or `submit_args`. |
| `AP-A11` | warning | A service environment sets `SLURM_*`, `SRUN_*` or `SBATCH_*`, which reaches `srun` as an option the spec does not show (command-line flags still win). | Use typed `x-slurm` fields; keep the variable only for an intended override. |
| `AP-E22` | warning | `CUDA_VISIBLE_DEVICES`, `ROCR_VISIBLE_DEVICES`, `HIP_VISIBLE_DEVICES` or `NVIDIA_VISIBLE_DEVICES` is a literal index list or names `SLURM_JOB_GPUS`. | Leave GPU visibility to Slurm (`gpus_per_task`, `gpu_bind`). |
| `AP-E24` | warning | `HIP_VISIBLE_DEVICES` without `ROCR_VISIBLE_DEVICES`. | Mask AMD GPUs with `ROCR_VISIBLE_DEVICES`. |
| `AP-H09` | warning | A service environment sets a search path (`PATH`, `LD_LIBRARY_PATH`, `PYTHONPATH`, ...), which replaces the runtime value. | Extend search paths in the image, a module or Spack view, or in the service script. |
| `AP-H53` | warning | A service environment sets `LD_PRELOAD` or `LD_AUDIT` for every process of the step. | Preload in a wrapper that execs only the target program. |
| `AP-D07` | warning | `HYDRA_BOOTSTRAP`/`I_MPI_HYDRA_BOOTSTRAP` set to `ssh` or `rsh`, or `OMPI_MCA_plm_rsh_agent` set. | Launch ranks through Slurm (`x-slurm.mpi`). |
| `AP-E28` | warning | `CUDA_MPS_PIPE_DIRECTORY` or `CUDA_MPS_LOG_DIRECTORY` in a service environment: a fixed path shared by every job on the node. | Start MPS with a per-job directory in the service command. |
| `AP-D27` | warning | `MKL_NUM_THREADS`, `OPENBLAS_NUM_THREADS` or another library thread count exceeds the service's explicit `cpus_per_task` (`OMP_NUM_THREADS` is the `HPC012` case). | Derive thread counts from the CPUs per task. |
| `AP-D29` | warning | A thread count above 1 for a service with no `cpus_per_task` (its own or inherited), so each task keeps one CPU. | Set the service's `cpus_per_task` to the thread count. |
| `AP-E21` | warning | `x-slurm.gpus_per_task` without `ntasks`, `ntasks_per_node` or `gpus`, so the allocation holds GPUs for one task per node. | Set the task count, or request the total with `x-slurm.gpus`. |
| `AP-D13` | warning | A service inherits the allocation's task layout, starts several tasks, and its command shows no MPI, launcher or rank variable, so several copies run. | Give the service its own `ntasks` (1 for a helper), or declare `x-slurm.mpi`. |
| `AP-D35` | warning | A service starts several tasks, and its command shows no MPI, launcher, rank, Slurm or hpc-compose layout variable, so each task runs the same program independently. | Use one task with `cpus_per_task` for threaded or serial programs, declare `x-slurm.mpi` for MPI programs, or read `SLURM_PROCID` when independent copies are intended. |
| `AP-D47` | warning | A framework launcher (`torchrun`, `deepspeed`, `accelerate launch`, `horovodrun`) runs in more than one task per node, and each copy spawns its own workers. | Run the launcher once per node (`ntasks_per_node: 1`), or start one task per GPU with srun and drop the launcher. |
| `AP-D46` | warning | A multi-node service fixes `MASTER_ADDR`, `MASTER_PORT`, `TF_PORT`, `TF_CONFIG` or a rendezvous endpoint in its environment, or runs a framework launcher with no rendezvous address in its command. | Pass `HPC_COMPOSE_DIST_MASTER_ADDR`/`PORT` or `HPC_COMPOSE_DIST_RDZV_ENDPOINT` to the launcher in the service command. |
| `AP-B32` | warning | A service with its own GPU request runs fewer tasks per node than GPUs per node and has no `cpus_per_task` or `cpus_per_gpu` (its own or inherited), so one CPU core per task feeds several GPUs. | Set `cpus_per_task` (or `cpus_per_gpu`) to the cores the GPU work needs. |
| `AP-E26` | warning | A service runs more tasks per node than its GPUs per node, without `gpus_per_task` and without MPS or shard GRES, so ranks time-share GPUs. | Run one task per GPU, or enable MPS for intended sharing. |
| `AP-D36` | warning | A service runs more than one but fewer tasks per node than its GPUs per node, without a framework launcher, so a one-rank-per-GPU program leaves GPUs idle. | Match `ntasks_per_node` to the GPUs per node. |
| `AP-E18` | warning | A service runs one task per GPU but has no `gpus_per_task`, `gpu_bind`, framework launcher or per-rank device selection in its command, so every rank sees all GPUs. | Set `gpus_per_task: 1` or `gpu_bind`, or select the device from `SLURM_LOCALID`. |
| `AP-D24` | warning | In a GPU job, a service without any GPU request (and no `gres`) runs at the same time and on a shared node as a service with its own GPU request; Slurm gives a step without a GPU request all of the job's GPUs. | Set `gres: none` on a service that needs no GPU, or give it its own GPU request. |
| `AP-D23` | warning | Two concurrent services on a shared node that each run several tasks or request GPUs draw on the job's `x-slurm.mem`, and neither limits its step memory (`--mem` in `extra_srun_args`, or `mem_per_gpu`). | Give each concurrent step a memory share that fits `x-slurm.mem`. |
| `AP-J29` | warning | A sensitive-named environment value (`*TOKEN*`, `*SECRET*`, `*PASSWORD*`, `*API_KEY*`, ...) is written literally in the spec rather than referenced through `secrets:` or a variable. File pointers (`*_FILE`, `*_PATH`, `*_DIR`, values starting with `/`, `.` or `~`) and values shorter than 8 characters are skipped. | Declare the value under `secrets:` and reference it as `${NAME}`. |
| `AP-A08` | warning | `--begin` in `submit_args` is a clock time without a date (`16:00`), so the start depends on when the job is submitted. | Give a date and time or `now+<offset>`. |
| `AP-A34` | warning | `--export` lists variables without `ALL` or `NONE`. (A restrictive `--export` no longer reaches the generated steps: the script sets `SLURM_EXPORT_ENV=ALL`.) | Declare the variables in `environment` or `x-env.env`, or start the list with `ALL`. |
| `AP-E34` | warning | `--switches` without `@<max-wait>`, or `--gres-flags=enforce-binding`. | Give placement constraints a maximum wait; keep enforce-binding only when it pays off. |
| `AP-E35` | warning | `--nodelist`/`-w`, `--exclude`/`-x` or `--nodefile`/`-F` in `submit_args`. | Describe nodes with `x-slurm.constraint` and the resource request. |
| `AP-C10` | warning | `--time-min` without `x-slurm.signal`. | Set a pre-timeout signal and fit the work into the minimum time. |
| `AP-A32` | warning | Raw `--mail-type` without `--mail-user` and without `x-slurm.notify.email`. | Use `x-slurm.notify.email`. |
| `AP-E30` | warning | `--oversubscribe`/`-s` in `submit_args` or `extra_srun_args`. | Omit it for work whose run time matters. |
| `AP-A41` | warning | `--acctg-freq` task interval between 1 and 29 s. | Keep the 30 s default or a larger interval. |
| `AP-D16` | warning | `--overcommit` together with `ntasks_per_node`, `--ntasks-per-socket` or `--ntasks-per-core`. | Drop `--overcommit` when per-node task counts must hold. |
| `AP-B15` | warning | `--exclusive` for a one-node job without GPUs that declares a single CPU. | Request the CPUs and memory the job needs instead of the whole node. |
| `AP-G11` | warning | `x-slurm.after_job` with `afterok` and no `--kill-on-invalid-dep=yes`, so a failed predecessor leaves the job pending forever. | Add `--kill-on-invalid-dep=yes`, or use `afterany` for unconditional follow-ups. |
| `AP-I10` | warning | Node-local scratch under `/dev/shm` (memory-backed) without a memory request. | Include the scratch footprint in `x-slurm.mem`. |
| `AP-A39` | warning | Concurrent services with different `--power-cap` values in `extra_srun_args`. | Use one value for all concurrent steps. |
| `AP-H02` | warning | Host backend: `x-env.modules.load` without `purge` (or a raw `--export=NONE`). | Set `modules.purge: true`. |
| `AP-H05` | warning | `cpe/<version>` loaded after `PrgEnv-*`, `craype-*` or `cray-*` modules. | Load `cpe/` first. |
| `AP-H06` | warning | Two MPI module families, or one module in two versions, in the list a step sees. | Load one module per family. |
| `AP-H13` | warning | A module loaded without a version. | Name the version. |
| `AP-J17` | warning | A hash-bearing Spack install prefix in a path, environment value or command. | Load a module or use a Spack view. |
| `AP-H39` | warning | A volume or `host_mpi.bind_paths` entry binds `/`, `docker.sock` or a path under `/etc`, `/proc`, `/sys`, `/dev`, `/root`, `/run` or `/var` (Slurm, munge, fabric, shared-memory and identity paths excepted). | Bind only the needed code and data. |
| `AP-H40` | warning | A writable volume whose host path has a `code`, `dataset(s)` or `models` segment. | Append `:ro`. |
| `AP-J10` | warning | An environment key that collides with a generated batch-shell variable (`JOB_ROOT`, `STATE_FILE`, `SERVICE_*`, ...) in `x-env.env`, or starts with `HPC_COMPOSE_` or `ENROOT_`. | Rename it, for example with a project prefix. |
| `AP-I05` | warning | A service running vllm, transformers, huggingface, diffusers or sglang (or a job staging a Hugging Face model) without `HF_HOME`, `HF_HUB_CACHE`, `TRANSFORMERS_CACHE`, `TORCH_HOME` or `XDG_CACHE_HOME`. | Point the caches at scratch or a shared project cache. |
| `AP-A06` | warning | `%A`/`%a` in `output`/`error` without `x-slurm.array`, `%t` there, or `%` in `chdir`. | Use `%j` for plain jobs, `%A_%a` only with arrays. |
| `AP-J20` | warning | A job name with characters other than letters, digits, `.`, `_`, `-`, or whitespace, control or non-ASCII characters in log, working, cache, scratch or volume paths. | Use plain names and paths. |
| `AP-J32` | warning | A service listens on a literal port (TCP or HTTP readiness, or a numeric `*PORT*` environment value) and the job is not `--exclusive`. | Derive the port from the job ID in the command, or request exclusive nodes. |
| `AP-I33` | warning | `output`/`error` without `%j`/`%A`, or one host path mounted writable by two services that may run at the same time. | Give every writer its own file or directory. |
| `AP-I03` | warning | `x-slurm.scratch.scope: shared`. | Use `node_local` for per-node temporary files. |
| `AP-I14` | warning | A `stage_in` entry downloads from Hugging Face or a remote host inside the allocation. | Download before submission and stage from shared storage. |
| `AP-E10` | warning | `OMP_NUM_THREADS` above 1 without `OMP_PROC_BIND`, `OMP_PLACES`, `KMP_AFFINITY` or `GOMP_CPU_AFFINITY`. | Set `OMP_PROC_BIND` and `OMP_PLACES`. |
| `AP-E11` | warning | `KMP_AFFINITY` or `GOMP_CPU_AFFINITY` without `OMP_PLACES`/`OMP_PROC_BIND` for OpenMP threads. | Use the OpenMP variables. |
| `AP-E19` | warning | GPU-aware MPI variables together with `gpus_per_task` or a binding `gpu_bind`. | Use `gpu_bind: none` and select devices per rank, or disable CUDA IPC in Open MPI. |
| `AP-E12` | warning | `cpu_bind` with `map_cpu`, `mask_cpu`, `map_ldom` or `mask_ldom` lists. | Bind by topology. |
| `AP-E16` | warning | `mem_bind` with `map_mem`, `mask_mem`, `rank` or `prefer`. | Use `local` or `none`. |
| `AP-A07` | warning | `x-slurm.constraint` mixes `&` and `\|` without parentheses, or uses `\|` outside brackets in a multi-node job. | Group with parentheses; use `[a\|b]` for identical nodes. |
| `AP-B02` | warning | `nodes` above 1 without any task, CPU or GPU request and without `--exclusive`. | State the task layout. |
| `AP-D11` | warning | `ntasks` on several nodes without `ntasks_per_node` (allocation), or a service task count that does not divide over its nodes. | Set `ntasks_per_node`. |
| `AP-B04` | warning | `mpi.expected_ranks` equals the per-node task count of a multi-node service. | Check whether the figure is per node or per job. |
| `AP-G35` | warning | A stage that completes before the GPU work starts requests a quarter or less of the GPUs a later stage needs. | Run the stage as a separate job chained with `after_job`, if it is long. |
| `AP-A36` | warning | An array or `after_job` job mounts files from the project tree, which may change before it starts. | Keep the files unchanged until all tasks start, or mount a per-submission copy. |
| `AP-F09` | warning | `x-slurm.signal` without `x-slurm.resume`, so nothing declares what the handler saves. | Check the handler with `hpc-compose test --preemption` and declare `resume`. |
| `AP-F22` | warning | `x-slurm.time` of 8 hours or more (or unlimited) without `x-slurm.metrics` or `x-slurm.watchdog`. | Enable metrics and the watchdog for long runs. |

## Related Docs

- [CLI Reference](cli-reference.md)
- [Spec Reference](spec-reference.md)
- [Troubleshooting](troubleshooting.md)
