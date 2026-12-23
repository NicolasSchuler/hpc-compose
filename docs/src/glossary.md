# Glossary

Plain definitions of the words you’ll meet in this manual, with a link to
the guide that explains each one. New to Slurm? Start with
[Slurm and container basics](slurm-container-basics.md).

## Common terms

### account

The Slurm project or budget that your compute time is charged to. Set it with `slurm.account`; ask your site which value to use. See [Your first cluster job](quickstart.md#set-account-and-partition).

### allocation

The nodes, CPUs, memory, GPUs and time that Slurm reserves for one job. All services in one hpc-compose file share a single allocation. See [How it works](execution-model.md).

<a id="apptainer"></a>

### Apptainer / Singularity

Container tools that many clusters install instead of Docker. Apptainer is the newer name for Singularity. Select them with `runtime.backend: apptainer` or `singularity`. See [Choose a runtime](runtime-backends.md).

### batch script

A shell script with `#SBATCH` lines at the top that Slurm runs as a job. hpc-compose writes this script for you from your YAML. See [Slurm and container basics](slurm-container-basics.md).

### bind mount

Making a folder or file from the cluster filesystem visible inside a container at a chosen path, declared under `volumes:` (for example `./data:/data:ro`). The host path must be visible on compute nodes. See [YAML fields](spec-reference.md#volumes).

### cache directory

Where hpc-compose stores imported and prepared images. It must be on shared storage that both the login node and the compute nodes can read. See [Manage storage](cache-management.md).

<a id="cache-miss"></a>

### image cache / cache miss

The image cache is the set of prepared images in the cache directory. A *cache miss* means an image isn’t prepared yet, so the next `up` or `prepare` downloads and builds it first. It is normal on a first run or in an offline preview.

### cluster profile

A TOML file (by default `.hpc-compose/cluster.toml`) recording a cluster’s partitions, runtimes, MPI types, and site policies, created with `hpc-compose doctor cluster-report`. Distinct from a [settings profile](#profile) and a [resource profile](#resource-profile). See [Cluster guides](cluster-profiles.md).

<a id="compose-file"></a>

### compose file / spec

The YAML file that describes your services, runtime and Slurm settings, usually `compose.yaml`. “Spec” and “compose file” mean the same thing. See [YAML fields](spec-reference.md).

### compute node

A cluster machine where Slurm runs your job. Your services run here, not on the login node. See [Slurm and container basics](slurm-container-basics.md).

### ControlMaster

An SSH feature that keeps one logged-in connection open and reuses it for later commands. hpc-compose uses it so you type your password or one-time password once per session. See [Submit remotely](remote-submission.md).

### Enroot

An NVIDIA tool that turns container images into files that unprivileged users can run, without a Docker daemon. hpc-compose uses it with Pyxis for the default `pyxis` runtime. See [Choose a runtime](runtime-backends.md).

<a id="environment-modules"></a>

### environment modules / Spack

Cluster tools (such as Lmod’s `module load` or Spack views) that put preinstalled compilers, CUDA, or Python environments on your `PATH`. Set them in YAML with `modules:` or `spack:`. See [Choose a runtime](runtime-backends.md#host-runtime-notes).

### failure policy

What happens when one service fails: stop the job, ignore it or restart the service. Set it per service under `services.<name>.slurm.failure_policy`. See [How it works](execution-model.md).

<a id="gres"></a>

### GRES (generic resources)

Slurm’s generic resource request field (`--gres`), most commonly used for GPUs (for example `gpu:2` or `gpu:h100:4`). Set it with `slurm.gres` when `slurm.gpus` is not specific enough for your site. See [YAML fields](spec-reference.md#slurm).

### image

A packaged filesystem with an operating system and software, such as `python:3.11-slim`. Each service names its image with `image:`; hpc-compose downloads it from a registry and prepares it for the cluster. See [YAML fields](spec-reference.md).

<a id="job"></a>

### job / job ID

A unit of work submitted to Slurm. Slurm gives every job a number, the job ID, which you use to check, follow or cancel it. `hpc-compose up` submits one job. See [Submit a job](runbook.md).

### job step

A group of processes started inside a running job with `srun`. hpc-compose starts each service as its own job step. See [Slurm and container basics](slurm-container-basics.md).

### local mode

Running a plan on the current Linux machine instead of submitting it to Slurm, with `up --local`. It uses one host and supports Pyxis/Enroot or Apptainer. See [Choose a runtime](runtime-backends.md#local-mode).

<a id="login-node"></a>

### login node / submission host

The cluster machine you log in to with SSH. You run `hpc-compose` and submit jobs here, but heavy computation belongs on compute nodes. “Login node” and “submission host” mean the same machine. See [Submit a job](runbook.md).

<a id="mpi"></a>

### MPI (Message Passing Interface)

A standard library (such as OpenMPI, MPICH, or Intel MPI) that lets parallel processes communicate across CPU cores and compute nodes. Configure it with `slurm.mpi`. See [YAML fields](spec-reference.md#servicesnameslurmmpi).

### offline preview

Checking and previewing a job with `--offline`. It needs no cluster: it doesn’t contact Slurm, download images or start services. See [Preview a job offline](offline-preview.md).

<a id="otp"></a>

### one-time password (OTP)

A short code from an app or token that some clusters ask for at every SSH login, in addition to your password. Use `hpc-compose remote login` to enter it once per session. See [Submit remotely](remote-submission.md).

<a id="overlay"></a>

### overlay (`-f` stack)

Passing more than one compose file (`-f base.yaml -f site.yaml`) so later files override or extend earlier ones without duplicating the whole spec. See [YAML fields](spec-reference.md#extends).

### partition

A named group of nodes, such as `cpu`, `gpu` or `debug`, often with its own limits. Set it with `slurm.partition`; ask your site which to use. See [Your first cluster job](quickstart.md#set-account-and-partition).

<a id="preemption"></a>

### preemption / requeue

Preemption means Slurm stops your job early to make room for higher-priority work. Requeue puts the job back in the queue so it can start again. See [Save and resume](artifacts-and-resume.md).

### preflight

Checks of tools, paths, runtime support and storage on the login node before you submit, with `hpc-compose preflight`. It doesn’t submit a job. See [Your first cluster job](quickstart.md#run-preflight).

### prepare

The step on the login node that downloads images and builds the runtime files that `up` and `run` reuse. Also the per-service YAML block `services.<name>.prepare` that lists extra build commands. See [YAML fields](spec-reference.md).

<a id="profile"></a>

### profile (settings profile)

A named group of CLI and cluster settings in `.hpc-compose/settings.toml` (such as login host, cache path, or compose file), selected with `--profile <name>`. Distinct from a [resource profile](#resource-profile) and a [cluster profile](#cluster-profile). See [Files and directories](files-and-directories.md).

### resource profile

A named preset of Slurm resources (time, memory, CPUs, GPUs, partition) under `[resource_profiles.<name>]` in `.hpc-compose/settings.toml`, reused across specs or commands such as `run --resources` and `notebook --resources`. See [YAML fields](spec-reference.md#resource-profiles).

### Pyxis

A Slurm plugin that lets `srun` start containers with options such as `--container-image`. Together with Enroot it powers the default `pyxis` runtime. See [Choose a runtime](runtime-backends.md).

<a id="qos"></a>

### QOS (quality of service)

A Slurm setting that controls a job’s priority and limits, such as maximum time or GPUs. Set it with `slurm.qos` if your site uses it.

<a id="quota"></a>

### quota (compute and disk)

*Compute quota* is the CPU or GPU time your account may use; submitting a job spends it. *Disk quota* is how much storage you may fill, which large image caches can exceed. See [Manage storage](cache-management.md).

### readiness

A check that tells hpc-compose when a service is ready, for example when a TCP port accepts connections. Types are `sleep`, `tcp`, `http` and `log`. See [YAML fields](spec-reference.md).

### resume

Continuing work in a later job from state saved in a shared `slurm.resume.path`. See [Save and resume](artifacts-and-resume.md).

### runtime backend

How services are started: Pyxis/Enroot, Apptainer, Singularity or software installed on the host. Choose it with `runtime.backend`. See [Choose a runtime](runtime-backends.md).

### `sbatch`

The Slurm command that submits a batch script as a job and prints its job ID. hpc-compose calls it for you during `up`.

<a id="scratch"></a>

### scratch (node-local vs. shared)

Fast temporary storage for active jobs. *Node-local scratch* (such as `/tmp` or `$TMPDIR` on a compute node) is fast and private to that node, so the login node cannot see it. *Shared scratch* is visible across login and compute nodes and is the right home for `slurm.cache_dir`. See [Manage storage](cache-management.md).

### service

One container or program in your job, defined under `services.<name>`. See [YAML fields](spec-reference.md).

<a id="service-healthy"></a>

### `service_healthy`

A `depends_on` condition: the dependent service starts only after the other service passes its readiness check. See [Preview a job offline](offline-preview.md).

<a id="service-started"></a>

### `service_started`

A `depends_on` condition: the dependent service starts as soon as the other service has been launched, without waiting for readiness. It is the default for list-form `depends_on`.

<a id="signal"></a>

### signal (`SIGTERM`, `SIGKILL`, `USR1`)

A message the operating system or Slurm sends to a running process. `USR1` can warn your code shortly before the time limit expires so it can save a checkpoint; `SIGTERM` asks a service to shut down cleanly; `SIGKILL` stops it immediately if it does not exit in time. See [Save and resume](artifacts-and-resume.md).

### Slurm

The job scheduler that many HPC clusters use. You ask it for resources, it queues your job and runs it on compute nodes when they are free. See [Slurm and container basics](slurm-container-basics.md).

<a id="slurm-section"></a>

### `slurm` (YAML section)

The YAML section for Slurm settings such as time, memory, account and partition. It exists at the top level and per service (`services.<name>.slurm`). See [YAML fields](spec-reference.md).

### smoke test

A short end-to-end run with `hpc-compose test` where every service must start, become ready and finish successfully. See [Develop locally](development-workflow.md).

<a id="squashfs"></a>

### `.sqsh` / `.sif` image file (squashfs)

Single-file container images stored in the cache. Enroot uses *squashfs* files (`.sqsh` — a compressed, read-only filesystem packed into one file); Apptainer and Singularity use `.sif` files. See [Choose a runtime](runtime-backends.md).

<a id="squeue-sacct"></a>

### `squeue` / `sacct` / `sstat` / `scontrol` / `scancel` / `sinfo` / `salloc`

Standard Slurm commands. `squeue` lists queued and running jobs; `sacct` shows finished job history; `sstat` reads live resource usage of running steps; `scontrol` inspects or requeues jobs; `scancel` stops a job; `sinfo` lists cluster partitions and nodes; `salloc` opens an interactive allocation. hpc-compose wraps these for you.

### `srun`

The Slurm command that starts processes inside a job. hpc-compose launches each service with `srun`. In short: `sbatch` gets the allocation, `srun` starts work inside it.

<a id="stage-in-out"></a>

### stage-in / stage-out

Copying input data onto fast storage before services start (`slurm.stage_in`) and copying outputs back to shared storage when the job finishes (`slurm.stage_out`). See [YAML fields](spec-reference.md#slurmscratch-stage_in-stage_out-and-burst_buffer).

<a id="time-limit"></a>

### time limit (walltime)

The maximum real time a job may run, set with `slurm.time` (for example `"00:10:00"`). Slurm stops the job when it is reached, and all services share it.

### workspace

Site-managed storage with an expiry date, created with the `ws_*` tools and managed with `hpc-compose workspace`. A common home for the cache directory. See [Cluster workspaces](workspaces.md).

## Advanced terms

These terms appear in monitoring, archiving and reproducibility features.
You don’t need them for a first job.

### archive root

A moved or exported run directory passed to `--archive-root <DIR>` on read-only commands (`status`, `ps`, `stats`, `logs`, `events`, `debug`, `watch`, `diff`) to replay a run without Slurm, and to `jobs export` to re-export from it. See [Monitoring and reports](runtime-observability.md#offline-archive-replay---archive-root).

### artifact bundle

A named group of output paths declared under `slurm.artifacts` and exported with `hpc-compose artifacts`. See [`slurm.artifacts`](spec-reference.md#slurmartifacts).

<a id="burst-buffer"></a>

### burst buffer (`#BB` / `#DW`)

High-speed temporary storage attached to a Slurm job using site-specific `#BB` or DataWarp (`#DW`) directives, configured under `slurm.burst_buffer`. See [YAML fields](spec-reference.md#slurmscratch-stage_in-stage_out-and-burst_buffer).

<a id="cgroup"></a>

### cgroup (control group)

A Linux kernel mechanism that Slurm uses to limit and measure each job step’s CPU, memory, and GPU usage. See [Telemetry methodology](telemetry-methodology.md).

<a id="checkpoint"></a>

### checkpoint (attempt state)

Per-attempt run state recorded under `<runtime-root>/<job-id>/attempts/<n>/` for resume-aware runs and shown by `status --verify`. It is separate from model checkpoints your training code writes. See [Walkthrough: debug a failed job](failure-recovery.md).

### context

The resolved settings, profile, tool paths, variables and runtime paths for one command, printed by `hpc-compose context`. See [CLI commands](cli-reference.md#authoring-and-setup).

### control dir

The shared directory `<runtime-root>/<job-id>/control/` that the in-job supervisor watches for service restarts (`restart/`) and graceful shutdown (`stop.request` / `stopped`), without a daemon or socket. See [Monitoring and reports](runtime-observability.md#live-slurm-control--interactive-inspection).

<a id="coverage"></a>

### coverage (file and field name)

The sampler’s per-tick health file `metrics/coverage.jsonl` and the fields read from it: `coverage_ratio` in `stats --summary`, the collector coverage with its sticky `degraded` and recent `currently_degraded` flags, and the node counts in the `NODE COVERAGE` column. They tell idle GPUs apart from sampler timeouts or unreachable nodes. The observed share of the run is called [telemetry uptime](#telemetry-uptime). See [Monitoring and reports](runtime-observability.md#metrics).

### DVR

Short for digital video recorder. In `watch --replay`, it means you can pause, step through and speed up a recorded run. See [Replay a recorded run](watch.md#replay-a-recorded-run).

### fan-out

Starting the same small task on every node at once. The metrics sampler uses one `srun` step per collector to read all nodes of a multi-node job. If that step fails, it reads only the first node and marks the sample as degraded. See [Telemetry methodology](telemetry-methodology.md).

### host facts

The always-on, redaction-safe hardware snapshot in `<runtime-root>/<job-id>/host.json` (CPU, memory, NVIDIA/AMD GPUs, driver/CUDA/ROCm versions, Slurm version). See [Files and directories](files-and-directories.md#per-job-runtime-root).

<a id="hostfile-rendezvous"></a>

### hostfile / rendezvous address

In multi-node jobs, a *hostfile* lists the compute nodes assigned to a job or service, and a *rendezvous address* (typically `HPC_COMPOSE_PRIMARY_NODE` plus a port) is the address where distributed workers (such as PyTorch `torchrun`) meet to coordinate. See [YAML fields](spec-reference.md#allocation-metadata-inside-services).

<a id="jsonl"></a>

### JSONL (JSON Lines)

A plain-text log format where every line is one independent JSON object (for example `events.jsonl` or `metrics/gpu.jsonl`). Easy to stream or inspect line by line with `jq` or Python. See [JSON output](json-output-stability.md#csv-and-json-lines-outputs).

### lineage

Parent-child links (`resume`, `rerun`, `derived`) stored on tracked submission records and shown by `hpc-compose jobs list --lineage`. See [Save and resume](artifacts-and-resume.md).

<a id="mcp"></a>

### MCP (Model Context Protocol)

A standard protocol that lets AI assistants call external tools safely. The optional `hpc-compose-mcp` companion exposes read-only job monitoring and analysis tools over MCP. See [Use an AI assistant](ai-agent-setup.md).

<a id="mig"></a>

### MIG (Multi-Instance GPU)

An NVIDIA feature that splits one physical GPU (such as an A100 or H100) into smaller isolated GPU slices (for example `1g.5gb`) that Slurm can allocate separately. See [Supported platforms](support-matrix.md).

<a id="nccl-ucx-ofi"></a>

### NCCL / UCX / OFI

High-speed communication libraries used on HPC clusters: *NCCL* connects NVIDIA GPUs across nodes for collective training operations, while *UCX* and *OFI* (libfabric) are low-latency network transports used by MPI and GPU workloads. See [Cluster guides](cluster-profiles.md).

### provenance statement

A small JSON file, `provenance-statement.json`, that records which inputs and script produced a run. It uses the in-toto and SLSA formats, so other tools can read it. Every `hpc-compose jobs export` bundle contains one. See [CLI commands](cli-reference.md#jobs-export-contents-and-options).

### RO-Crate

A standard, self-describing metadata archive format (`ro-crate-metadata.json`) for packaging research inputs, provenance, and outputs so others can cite or verify a run. Generated with `hpc-compose jobs export --ro-crate`. See [Export results](export-results.md).

<a id="rocm-nvml-vram-rss-tres"></a>

### ROCm / NVML / VRAM / RSS / TRES

Hardware and accounting terms seen in `stats`: *ROCm* is AMD’s GPU software stack; *NVML* is NVIDIA’s GPU monitoring library; *VRAM* is GPU memory; *RSS* (resident set size) is the RAM a process actually holds in memory; *TRES* (trackable resources) is Slurm’s accounting summary of CPUs, memory, and GPUs allocated to a job.

### run bundle

A publish-safe, pseudonymized directory exported by `hpc-compose jobs export --out <DIR>`, replayable with `--archive-root`. It contains `bundle-receipt.json`, `redaction-report.json` and `SHA256SUMS`, verified offline with `jobs export --verify`. See [Export results](export-results.md).

### sealed script

The unchangeable copy of the exact submitted `#SBATCH` script, kept at `.hpc-compose/jobs/<job-id>.sbatch` and hashed as `script_sha256` on the submission record, so later runs never overwrite it. See [Files and directories](files-and-directories.md#metadata-directory).

### sidecar

Either a helper service that runs alongside your main workload inside the same Slurm job (such as Redis, TensorBoard, or a database), or a companion metadata file stored next to a primary file (such as a `.sha256` checksum or `.sshsig` signature).

### SSHSIG

The signature format that OpenSSH uses for files. With `--sign`, `jobs export` and `artifacts` sign their output with your SSH key, so others can check who produced it and that nothing changed. See [CLI commands](cli-reference.md#jobs-export-contents-and-options).

### telemetry uptime

The share of a run’s node-time the sampler observed (`coverage_ratio`, from `observed_seconds` and `uncovered_seconds`). A reading counts for one sampler interval; when the next reading comes more than two intervals later, the rest of that stretch counts as not observed. After a gap, GPU energy and idle GPU time are shown as lower bounds (`≥`), or not shown when telemetry saw only part of the allocation. See [Telemetry methodology](telemetry-methodology.md).

<a id="tracked-job"></a>

### tracked job / tracked run

A submission record at `.hpc-compose/jobs/<job-id>.json` plus per-job state under `<runtime-root>/<job-id>/`. It lets `status`, `ps`, `watch`, `logs`, `stats`, `diff` and `artifacts` find a run later. See [CLI commands](cli-reference.md#tracked-runtime).

<a id="tui"></a>

### TUI (terminal user interface)

A full-screen, keyboard-driven interactive view inside your terminal, opened by `hpc-compose watch` (use `--watch-mode line` for plain scrolling text or screen readers). See [Watch services and logs](watch.md).

## Related Docs

- [Slurm and container basics](slurm-container-basics.md)
- [CLI commands](cli-reference.md)
- [YAML fields](spec-reference.md)
- [FAQ](faq.md)
