# Glossary

Plain definitions of the words you’ll meet in this manual, with a link to
the guide that explains each one. New to Slurm? Start with
[Slurm and container basics](slurm-container-basics.md).

<dl>

<dt id="account">account</dt>
<dd>The Slurm project or budget that your compute time is charged to. Set it with <code>slurm.account</code>; ask your site which value to use. See <a href="quickstart.md#set-account-and-partition">Your first cluster job</a>.</dd>

<dt id="allocation">allocation</dt>
<dd>The nodes, CPUs, memory, GPUs and time that Slurm reserves for one job. All services in one hpc-compose file share a single allocation. See <a href="execution-model.md">How it works</a>.</dd>

<dt id="apptainer">Apptainer / Singularity</dt>
<dd>Container tools that many clusters install instead of Docker. Apptainer is the newer name for Singularity. Select them with <code>runtime.backend: apptainer</code> or <code>singularity</code>. See <a href="runtime-backends.md">Choose a runtime</a>.</dd>

<dt id="batch-script">batch script</dt>
<dd>A shell script with <code>#SBATCH</code> lines at the top that Slurm runs as a job. hpc-compose writes this script for you from your YAML. See <a href="slurm-container-basics.md">Slurm and container basics</a>.</dd>

<dt id="bind-mount">bind mount</dt>
<dd>Making a folder or file from the cluster filesystem visible inside a container at a chosen path, declared under <code>volumes:</code> (for example <code>./data:/data:ro</code>). The host path must be visible on compute nodes. See <a href="spec-reference.md#volumes">YAML fields</a>.</dd>

<dt id="cache-directory">cache directory</dt>
<dd>Where hpc-compose stores imported and prepared images. It must be on shared storage that both the login node and the compute nodes can read. See <a href="cache-management.md">Manage storage</a>.</dd>

<dt id="cache-miss">image cache / cache miss</dt>
<dd>The image cache is the set of prepared images in the cache directory. A <em>cache miss</em> means an image isn’t prepared yet, so the next <code>up</code> or <code>prepare</code> downloads and builds it first. It is normal on a first run or in an offline preview.</dd>

<dt id="cluster-profile">cluster profile</dt>
<dd>A TOML file (by default <code>.hpc-compose/cluster.toml</code>) recording a cluster’s partitions, runtimes, MPI types, and site policies, created with <code>hpc-compose doctor cluster-report</code>. Distinct from a <a href="#profile">settings profile</a> and a <a href="#resource-profile">resource profile</a>. See <a href="cluster-profiles.md">Cluster guides</a>.</dd>

<dt id="compose-file">compose file / spec</dt>
<dd>The YAML file that describes your services, runtime and Slurm settings, usually <code>compose.yaml</code>. “Spec” and “compose file” mean the same thing. See <a href="spec-reference.md">YAML fields</a>.</dd>

<dt id="compute-node">compute node</dt>
<dd>A cluster machine where Slurm runs your job. Your services run here, not on the login node. See <a href="slurm-container-basics.md">Slurm and container basics</a>.</dd>

<dt id="controlmaster">ControlMaster</dt>
<dd>An SSH feature that keeps one logged-in connection open and reuses it for later commands. hpc-compose uses it so you type your password or one-time password once per session. See <a href="remote-submission.md">Submit remotely</a>.</dd>

<dt id="enroot">Enroot</dt>
<dd>An NVIDIA tool that turns container images into files that unprivileged users can run, without a Docker daemon. hpc-compose uses it with Pyxis for the default <code>pyxis</code> runtime. See <a href="runtime-backends.md">Choose a runtime</a>.</dd>

<dt id="environment-modules">environment modules / Spack</dt>
<dd>Cluster tools (such as Lmod’s <code>module load</code> or Spack views) that put preinstalled compilers, CUDA, or Python environments on your <code>PATH</code>. Set them in YAML with <code>modules:</code> or <code>spack:</code>. See <a href="runtime-backends.md#host-runtime-notes">Choose a runtime</a>.</dd>

<dt id="failure-policy">failure policy</dt>
<dd>What happens when one service fails: stop the job, ignore it or restart the service. Set it per service under <code>services.&lt;name&gt;.slurm.failure_policy</code>. See <a href="execution-model.md">How it works</a>.</dd>

<dt id="gres">GRES (generic resources)</dt>
<dd>Slurm’s generic resource request field (<code>--gres</code>), most commonly used for GPUs (for example <code>gpu:2</code> or <code>gpu:h100:4</code>). Set it with <code>slurm.gres</code> when <code>slurm.gpus</code> is not specific enough for your site. See <a href="spec-reference.md#slurm">YAML fields</a>.</dd>

<dt id="image">image</dt>
<dd>A packaged filesystem with an operating system and software, such as <code>python:3.11-slim</code>. Each service names its image with <code>image:</code>; hpc-compose downloads it from a registry and prepares it for the cluster. See <a href="spec-reference.md">YAML fields</a>.</dd>

<dt id="job">job / job ID</dt>
<dd>A unit of work submitted to Slurm. Slurm gives every job a number, the job ID, which you use to check, follow or cancel it. <code>hpc-compose up</code> submits one job. See <a href="runbook.md">Submit a job</a>.</dd>

<dt id="job-step">job step</dt>
<dd>A group of processes started inside a running job with <code>srun</code>. hpc-compose starts each service as its own job step. See <a href="slurm-container-basics.md">Slurm and container basics</a>.</dd>

<dt id="local-mode">local mode</dt>
<dd>Running a plan on the current Linux machine instead of submitting it to Slurm, with <code>up --local</code>. It uses one host and supports Pyxis/Enroot or Apptainer. See <a href="runtime-backends.md#local-mode">Choose a runtime</a>.</dd>

<dt id="login-node">login node / submission host</dt>
<dd>The cluster machine you log in to with SSH. You run <code>hpc-compose</code> and submit jobs here, but heavy computation belongs on compute nodes. “Login node” and “submission host” mean the same machine. See <a href="runbook.md">Submit a job</a>.</dd>

<dt id="mpi">MPI (Message Passing Interface)</dt>
<dd>A standard library (such as OpenMPI, MPICH, or Intel MPI) that lets parallel processes communicate across CPU cores and compute nodes. Configure it with <code>slurm.mpi</code>. See <a href="spec-reference.md#servicesnameslurmmpi">YAML fields</a>.</dd>

<dt id="offline-preview">offline preview</dt>
<dd>Checking and previewing a job with <code>--offline</code>. It needs no cluster: it doesn’t contact Slurm, download images or start services. See <a href="offline-preview.md">Preview a job offline</a>.</dd>

<dt id="otp">one-time password (OTP)</dt>
<dd>A short code from an app or token that some clusters ask for at every SSH login, in addition to your password. Use <code>hpc-compose remote login</code> to enter it once per session. See <a href="remote-submission.md">Submit remotely</a>.</dd>

<dt id="overlay">overlay (<code>-f</code> stack)</dt>
<dd>Passing more than one compose file (<code>-f base.yaml -f site.yaml</code>) so later files override or extend earlier ones without duplicating the whole spec. See <a href="spec-reference.md#extends">YAML fields</a>.</dd>

<dt id="partition">partition</dt>
<dd>A named group of nodes, such as <code>cpu</code>, <code>gpu</code> or <code>debug</code>, often with its own limits. Set it with <code>slurm.partition</code>; ask your site which to use. See <a href="quickstart.md#set-account-and-partition">Your first cluster job</a>.</dd>

<dt id="preemption">preemption / requeue</dt>
<dd>Preemption means Slurm stops your job early to make room for higher-priority work. Requeue puts the job back in the queue so it can start again. See <a href="artifacts-and-resume.md">Save and resume</a>.</dd>

<dt id="preflight">preflight</dt>
<dd>Checks of tools, paths, runtime support and storage on the login node before you submit, with <code>hpc-compose preflight</code>. It doesn’t submit a job. See <a href="quickstart.md#run-preflight">Your first cluster job</a>.</dd>

<dt id="prepare">prepare</dt>
<dd>The step on the login node that downloads images and builds the runtime files that <code>up</code> and <code>run</code> reuse. Also the per-service YAML block <code>services.&lt;name&gt;.prepare</code> that lists extra build commands. See <a href="spec-reference.md">YAML fields</a>.</dd>

<dt id="profile">profile (settings profile)</dt>
<dd>A named group of CLI and cluster settings in <code>.hpc-compose/settings.toml</code> (such as login host, cache path, or compose file), selected with <code>--profile &lt;name&gt;</code>. Distinct from a <a href="#resource-profile">resource profile</a> and a <a href="#cluster-profile">cluster profile</a>. See <a href="files-and-directories.md">Files and directories</a>.</dd>

<dt id="resource-profile">resource profile</dt>
<dd>A named preset of Slurm resources (time, memory, CPUs, GPUs, partition) under <code>[resource_profiles.&lt;name&gt;]</code> in <code>.hpc-compose/settings.toml</code>, reused across specs or commands such as <code>run --resources</code> and <code>notebook --resources</code>. See <a href="spec-reference.md#resource-profiles">YAML fields</a>.</dd>

<dt id="pyxis">Pyxis</dt>
<dd>A Slurm plugin that lets <code>srun</code> start containers with options such as <code>--container-image</code>. Together with Enroot it powers the default <code>pyxis</code> runtime. See <a href="runtime-backends.md">Choose a runtime</a>.</dd>

<dt id="qos">QOS (quality of service)</dt>
<dd>A Slurm setting that controls a job’s priority and limits, such as maximum time or GPUs. Set it with <code>slurm.qos</code> if your site uses it.</dd>

<dt id="quota">quota (compute and disk)</dt>
<dd><em>Compute quota</em> is the CPU or GPU time your account may use; submitting a job spends it. <em>Disk quota</em> is how much storage you may fill, which large image caches can exceed. See <a href="cache-management.md">Manage storage</a>.</dd>

<dt id="readiness">readiness</dt>
<dd>A check that tells hpc-compose when a service is ready, for example when a TCP port accepts connections. Types are <code>sleep</code>, <code>tcp</code>, <code>http</code> and <code>log</code>. See <a href="spec-reference.md">YAML fields</a>.</dd>

<dt id="resume">resume</dt>
<dd>Continuing work in a later job from state saved in a shared <code>slurm.resume.path</code>. See <a href="artifacts-and-resume.md">Save and resume</a>.</dd>

<dt id="runtime-backend">runtime backend</dt>
<dd>How services are started: Pyxis/Enroot, Apptainer, Singularity or software installed on the host. Choose it with <code>runtime.backend</code>. See <a href="runtime-backends.md">Choose a runtime</a>.</dd>

<dt id="sbatch"><code>sbatch</code></dt>
<dd>The Slurm command that submits a batch script as a job and prints its job ID. hpc-compose calls it for you during <code>up</code>.</dd>

<dt id="scratch">scratch (node-local vs. shared)</dt>
<dd>Fast temporary storage for active jobs. <em>Node-local scratch</em> (such as <code>/tmp</code> or <code>$TMPDIR</code> on a compute node) is fast and private to that node, so the login node cannot see it. <em>Shared scratch</em> is visible across login and compute nodes and is the right home for <code>slurm.cache_dir</code>. See <a href="cache-management.md">Manage storage</a>.</dd>

<dt id="service">service</dt>
<dd>One container or program in your job, defined under <code>services.&lt;name&gt;</code>. See <a href="spec-reference.md">YAML fields</a>.</dd>

<dt id="service-healthy"><code>service_healthy</code></dt>
<dd>A <code>depends_on</code> condition: the dependent service starts only after the other service passes its readiness check. See <a href="offline-preview.md">Preview a job offline</a>.</dd>

<dt id="service-started"><code>service_started</code></dt>
<dd>A <code>depends_on</code> condition: the dependent service starts as soon as the other service has been launched, without waiting for readiness. It is the default for list-form <code>depends_on</code>.</dd>

<dt id="signal">signal (<code>SIGTERM</code>, <code>SIGKILL</code>, <code>USR1</code>)</dt>
<dd>A message the operating system or Slurm sends to a running process. <code>USR1</code> can warn your code shortly before the time limit expires so it can save a checkpoint; <code>SIGTERM</code> asks a service to shut down cleanly; <code>SIGKILL</code> stops it immediately if it does not exit in time. See <a href="artifacts-and-resume.md">Save and resume</a>.</dd>

<dt id="slurm">Slurm</dt>
<dd>The job scheduler that many HPC clusters use. You ask it for resources, it queues your job and runs it on compute nodes when they are free. See <a href="slurm-container-basics.md">Slurm and container basics</a>.</dd>

<dt id="slurm-section"><code>slurm</code> (YAML section)</dt>
<dd>The YAML section for Slurm settings such as time, memory, account and partition. It exists at the top level and per service (<code>services.&lt;name&gt;.slurm</code>). See <a href="spec-reference.md">YAML fields</a>.</dd>

<dt id="smoke-test">smoke test</dt>
<dd>A short end-to-end run with <code>hpc-compose test</code> where every service must start, become ready and finish successfully. See <a href="development-workflow.md">Develop locally</a>.</dd>

<dt id="squashfs"><code>.sqsh</code> / <code>.sif</code> image file (squashfs)</dt>
<dd>Single-file container images stored in the cache. Enroot uses <em>squashfs</em> files (<code>.sqsh</code> — a compressed, read-only filesystem packed into one file); Apptainer and Singularity use <code>.sif</code> files. See <a href="runtime-backends.md">Choose a runtime</a>.</dd>

<dt id="squeue-sacct"><code>squeue</code> / <code>sacct</code> / <code>sstat</code> / <code>scontrol</code> / <code>scancel</code> / <code>sinfo</code> / <code>salloc</code></dt>
<dd>Standard Slurm commands. <code>squeue</code> lists queued and running jobs; <code>sacct</code> shows finished job history; <code>sstat</code> reads live resource usage of running steps; <code>scontrol</code> inspects or requeues jobs; <code>scancel</code> stops a job; <code>sinfo</code> lists cluster partitions and nodes; <code>salloc</code> opens an interactive allocation. hpc-compose wraps these for you.</dd>

<dt id="srun"><code>srun</code></dt>
<dd>The Slurm command that starts processes inside a job. hpc-compose launches each service with <code>srun</code>. In short: <code>sbatch</code> gets the allocation, <code>srun</code> starts work inside it.</dd>

<dt id="stage-in-out">stage-in / stage-out</dt>
<dd>Copying input data onto fast storage before services start (<code>slurm.stage_in</code>) and copying outputs back to shared storage when the job finishes (<code>slurm.stage_out</code>). See <a href="spec-reference.md#slurmscratch-stage_in-stage_out-and-burst_buffer">YAML fields</a>.</dd>

<dt id="time-limit">time limit (walltime)</dt>
<dd>The maximum real time a job may run, set with <code>slurm.time</code> (for example <code>"00:10:00"</code>). Slurm stops the job when it is reached, and all services share it.</dd>

<dt id="workspace">workspace</dt>
<dd>Site-managed storage with an expiry date, created with the <code>ws_*</code> tools and managed with <code>hpc-compose workspace</code>. A common home for the cache directory. See <a href="workspaces.md">Cluster workspaces</a>.</dd>

</dl>

## Advanced terms

These terms appear in monitoring, archiving and reproducibility features.
You don’t need them for a first job.

<dl>

<dt id="archive-root">archive root</dt>
<dd>A moved or exported run directory passed to <code>--archive-root &lt;DIR&gt;</code> on read-only commands (<code>status</code>, <code>ps</code>, <code>stats</code>, <code>logs</code>, <code>events</code>, <code>debug</code>, <code>watch</code>, <code>diff</code>) to replay a run without Slurm, and to <code>jobs export</code> to re-export from it. See <a href="runtime-observability.md#offline-archive-replay---archive-root">Monitoring and reports</a>.</dd>

<dt id="artifact-bundle">artifact bundle</dt>
<dd>A named group of output paths declared under <code>slurm.artifacts</code> and exported with <code>hpc-compose artifacts</code>. See <a href="spec-reference.md#slurmartifacts"><code>slurm.artifacts</code></a>.</dd>

<dt id="burst-buffer">burst buffer (<code>#BB</code> / <code>#DW</code>)</dt>
<dd>High-speed temporary storage attached to a Slurm job using site-specific <code>#BB</code> or DataWarp (<code>#DW</code>) directives, configured under <code>slurm.burst_buffer</code>. See <a href="spec-reference.md#slurmscratch-stage_in-stage_out-and-burst_buffer">YAML fields</a>.</dd>

<dt id="cgroup">cgroup (control group)</dt>
<dd>A Linux kernel mechanism that Slurm uses to limit and measure each job step’s CPU, memory, and GPU usage. See <a href="telemetry-methodology.md">Telemetry methodology</a>.</dd>

<dt id="checkpoint">checkpoint (attempt state)</dt>
<dd>Per-attempt run state recorded under <code>&lt;runtime-root&gt;/&lt;job-id&gt;/attempts/&lt;n&gt;/</code> for resume-aware runs and shown by <code>status --verify</code>. It is separate from model checkpoints your training code writes. See <a href="failure-recovery.md">Walkthrough: debug a failed job</a>.</dd>

<dt id="context">context</dt>
<dd>The resolved settings, profile, tool paths, variables and runtime paths for one command, printed by <code>hpc-compose context</code>. See <a href="cli-reference.md#authoring-and-setup">CLI commands</a>.</dd>

<dt id="control-dir">control dir</dt>
<dd>The shared directory <code>&lt;runtime-root&gt;/&lt;job-id&gt;/control/</code> that the in-job supervisor watches for service restarts (<code>restart/</code>) and graceful shutdown (<code>stop.request</code> / <code>stopped</code>), without a daemon or socket. See <a href="runtime-observability.md#live-slurm-control--interactive-inspection">Monitoring and reports</a>.</dd>

<dt id="coverage">coverage (file and field name)</dt>
<dd>The sampler’s per-tick health file <code>metrics/coverage.jsonl</code> and the fields read from it: <code>coverage_ratio</code> in <code>stats --summary</code>, the collector coverage with its sticky <code>degraded</code> and recent <code>currently_degraded</code> flags, and the node counts in the <code>NODE COVERAGE</code> column. They tell idle GPUs apart from sampler timeouts or unreachable nodes. The observed share of the run is called <a href="#telemetry-uptime">telemetry uptime</a>. See <a href="runtime-observability.md#metrics">Monitoring and reports</a>.</dd>

<dt id="host-facts">host facts</dt>
<dd>The always-on, redaction-safe hardware snapshot in <code>&lt;runtime-root&gt;/&lt;job-id&gt;/host.json</code> (CPU, memory, NVIDIA/AMD GPUs, driver/CUDA/ROCm versions, Slurm version). See <a href="files-and-directories.md#per-job-runtime-root">Files and directories</a>.</dd>

<dt id="hostfile-rendezvous">hostfile / rendezvous address</dt>
<dd>In multi-node jobs, a <em>hostfile</em> lists the compute nodes assigned to a job or service, and a <em>rendezvous address</em> (typically <code>HPC_COMPOSE_PRIMARY_NODE</code> plus a port) is the address where distributed workers (such as PyTorch <code>torchrun</code>) meet to coordinate. See <a href="spec-reference.md#allocation-metadata-inside-services">YAML fields</a>.</dd>

<dt id="jsonl">JSONL (JSON Lines)</dt>
<dd>A plain-text log format where every line is one independent JSON object (for example <code>events.jsonl</code> or <code>metrics/gpu.jsonl</code>). Easy to stream or inspect line by line with <code>jq</code> or Python. See <a href="json-output-stability.md#csv-and-json-lines-outputs">JSON output</a>.</dd>

<dt id="lineage">lineage</dt>
<dd>Parent-child links (<code>resume</code>, <code>rerun</code>, <code>derived</code>) stored on tracked submission records and shown by <code>hpc-compose jobs list --lineage</code>. See <a href="artifacts-and-resume.md">Save and resume</a>.</dd>

<dt id="mcp">MCP (Model Context Protocol)</dt>
<dd>A standard protocol that lets AI assistants call external tools safely. The optional <code>hpc-compose-mcp</code> companion exposes read-only job monitoring and analysis tools over MCP. See <a href="ai-agent-setup.md">Use an AI assistant</a>.</dd>

<dt id="mig">MIG (Multi-Instance GPU)</dt>
<dd>An NVIDIA feature that splits one physical GPU (such as an A100 or H100) into smaller isolated GPU slices (for example <code>1g.5gb</code>) that Slurm can allocate separately. See <a href="support-matrix.md">Supported platforms</a>.</dd>

<dt id="nccl-ucx-ofi">NCCL / UCX / OFI</dt>
<dd>High-speed communication libraries used on HPC clusters: <em>NCCL</em> connects NVIDIA GPUs across nodes for collective training operations, while <em>UCX</em> and <em>OFI</em> (libfabric) are low-latency network transports used by MPI and GPU workloads. See <a href="cluster-profiles.md">Cluster guides</a>.</dd>

<dt id="ro-crate">RO-Crate</dt>
<dd>A standard, self-describing metadata archive format (<code>ro-crate-metadata.json</code>) for packaging research inputs, provenance, and outputs so others can cite or verify a run. Generated with <code>hpc-compose jobs export --ro-crate</code>. See <a href="export-results.md">Export results</a>.</dd>

<dt id="rocm-nvml-vram-rss-tres">ROCm / NVML / VRAM / RSS / TRES</dt>
<dd>Hardware and accounting terms seen in <code>stats</code>: <em>ROCm</em> is AMD’s GPU software stack; <em>NVML</em> is NVIDIA’s GPU monitoring library; <em>VRAM</em> is GPU memory; <em>RSS</em> (resident set size) is the RAM a process actually holds in memory; <em>TRES</em> (trackable resources) is Slurm’s accounting summary of CPUs, memory, and GPUs allocated to a job.</dd>

<dt id="run-bundle">run bundle</dt>
<dd>A publish-safe, pseudonymized directory exported by <code>hpc-compose jobs export --out &lt;DIR&gt;</code>, replayable with <code>--archive-root</code>. It contains <code>bundle-receipt.json</code>, <code>redaction-report.json</code> and <code>SHA256SUMS</code>, verified offline with <code>jobs export --verify</code>. See <a href="export-results.md">Export results</a>.</dd>

<dt id="sealed-script">sealed script</dt>
<dd>The unchangeable copy of the exact submitted <code>#SBATCH</code> script, kept at <code>.hpc-compose/jobs/&lt;job-id&gt;.sbatch</code> and hashed as <code>script_sha256</code> on the submission record, so later runs never overwrite it. See <a href="files-and-directories.md#metadata-directory">Files and directories</a>.</dd>

<dt id="sidecar">sidecar</dt>
<dd>Either a helper service that runs alongside your main workload inside the same Slurm job (such as Redis, TensorBoard, or a database), or a companion metadata file stored next to a primary file (such as a <code>.sha256</code> checksum or <code>.sshsig</code> signature).</dd>

<dt id="telemetry-uptime">telemetry uptime</dt>
<dd>The share of a run’s node-time the sampler observed (<code>coverage_ratio</code>, from <code>observed_seconds</code> and <code>uncovered_seconds</code>). A reading counts for one sampler interval; when the next reading comes more than two intervals later, the rest of that stretch counts as not observed. After a gap, GPU energy and idle GPU time are shown as lower bounds (<code>≥</code>), or not shown when telemetry saw only part of the allocation. See <a href="telemetry-methodology.md">Telemetry methodology</a>.</dd>

<dt id="tracked-job">tracked job / tracked run</dt>
<dd>A submission record at <code>.hpc-compose/jobs/&lt;job-id&gt;.json</code> plus per-job state under <code>&lt;runtime-root&gt;/&lt;job-id&gt;/</code>. It lets <code>status</code>, <code>ps</code>, <code>watch</code>, <code>logs</code>, <code>stats</code>, <code>diff</code> and <code>artifacts</code> find a run later. See <a href="cli-reference.md#tracked-runtime">CLI commands</a>.</dd>

<dt id="tui">TUI (terminal user interface)</dt>
<dd>A full-screen, keyboard-driven interactive view inside your terminal, opened by <code>hpc-compose watch</code> (use <code>--watch-mode line</code> for plain scrolling text or screen readers). See <a href="watch.md">Watch services and logs</a>.</dd>

</dl>

## Related Docs

- [Slurm and container basics](slurm-container-basics.md)
- [CLI commands](cli-reference.md)
- [YAML fields](spec-reference.md)
- [FAQ](faq.md)
