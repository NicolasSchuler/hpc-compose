# Glossary

Core `hpc-compose` terms, in one place. The short version of this list also appears on the Overview page; this page is the fuller reference.

One-line definitions; follow the link for the owning reference section.

<dl>

<dt id="allocation">allocation</dt>
<dd>The single Slurm job where all of an application's services run; one spec compiles to one allocation. See <a href="execution-model.md">Execution Model</a>.</dd>

<dt id="archive-root">archive root</dt>
<dd>A moved or exported run directory passed to <code>--archive-root &lt;DIR&gt;</code> on read-only inspection commands (<code>status</code>, <code>ps</code>, <code>stats</code>, <code>logs</code>, <code>events</code>, <code>debug</code>, <code>watch</code>, <code>diff</code>) for offline replay without live Slurm access, and to <code>jobs export</code> to re-export from it. See <a href="runtime-observability.md#offline-archive-replay---archive-root">Offline Archive Replay</a>.</dd>

<dt id="artifact-bundle">artifact bundle</dt>
<dd>A named group of output paths declared under <code>x-slurm.artifacts</code> and exported with <code>hpc-compose artifacts</code>. See <a href="spec-reference.md#x-slurmartifacts"><code>x-slurm.artifacts</code></a>.</dd>

<dt id="cache-directory">cache directory</dt>
<dd>Shared storage for imported and prepared images, visible from both the submission host and the compute nodes. See <a href="spec-reference.md#x-slurmcache_dir"><code>x-slurm.cache_dir</code></a>.</dd>

<dt id="checkpoint">checkpoint (attempt state)</dt>
<dd>Per-attempt run state recorded under <code>&lt;runtime-root&gt;/&lt;job-id&gt;/attempts/&lt;n&gt;/</code> for resume-aware runs, surfaced by <code>status --verify</code> and distinct from any model checkpoints your training code writes. See <a href="failure-recovery.md">Recover From Failures</a>.</dd>

<dt id="compose-file">compose file / spec</dt>
<dd>The YAML file describing services, runtime backend, and Slurm settings; "spec" and "compose file" are the same thing. See <a href="spec-reference.md">Spec Reference</a>.</dd>

<dt id="context">context</dt>
<dd>The resolved view of settings, profile, binaries, interpolation variables, and runtime paths for an invocation. See <a href="cli-reference.md#authoring-and-setup"><code>context</code></a>.</dd>

<dt id="control-dir">control dir</dt>
<dd>The shared-storage directory <code>&lt;runtime-root&gt;/&lt;job-id&gt;/control/</code> polled by the in-allocation supervisor for live service restarts (<code>restart/</code>) and graceful shutdown (<code>stop.request</code> / <code>stopped</code>) without any daemon or socket. See <a href="runtime-observability.md#live-slurm-control--interactive-inspection">Live Slurm Control</a>.</dd>

<dt id="coverage">coverage (file and field name)</dt>
<dd>The name of the sampler's per-tick health file <code>metrics/coverage.jsonl</code> and of the fields read from it: <code>coverage_ratio</code> in <code>stats --summary</code>, the collector coverage with its sticky <code>degraded</code> and recent <code>currently_degraded</code> flags, and the node counts in the <code>NODE COVERAGE</code> column. They tell genuine idle GPUs apart from sampler timeouts or unreachable nodes. The share of the run they show as observed is called <a href="#telemetry-uptime">telemetry uptime</a>. See <a href="runtime-observability.md#metrics">Metrics</a>.</dd>

<dt id="failure-policy">failure policy</dt>
<dd>Per-service restart behavior under <code>services.&lt;name&gt;.x-slurm.failure_policy</code>. See <a href="spec-reference.md#servicesnamex-slurmfailure_policy"><code>failure_policy</code></a>.</dd>

<dt id="host-facts">host facts</dt>
<dd>The always-on, redaction-safe hardware snapshot captured in <code>&lt;runtime-root&gt;/&lt;job-id&gt;/host.json</code> (CPU, memory, NVIDIA/AMD GPU inventory, driver/CUDA/ROCm versions, Slurm version). See <a href="files-and-directories.md#per-job-runtime-root">Per-job runtime root</a>.</dd>

<dt id="lineage">lineage</dt>
<dd>Parent-child links (<code>resume</code>, <code>rerun</code>, <code>derived</code>) persisted on tracked submission records and displayed by <code>hpc-compose jobs list --lineage</code>. See <a href="artifacts-and-resume.md#provenance-lineage-and-publish-safe-run-bundles">Provenance and Lineage</a>.</dd>

<dt id="local-mode">local mode</dt>
<dd>Running a plan on the current Linux host through the local supervisor instead of submitting to Slurm; single-host and limited to Pyxis/Enroot or Apptainer. See <a href="cli-reference.md#up---local"><code>up --local</code></a>.</dd>

<dt id="login-node">login node / submission host</dt>
<dd>The host where you run <code>hpc-compose</code> and from which jobs are submitted; "login node" and "submission host" name the same machine. See <a href="runbook.md">Operate a Real Cluster Run</a>.</dd>

<dt id="preflight">preflight</dt>
<dd>Checks of local tools, paths, backend support, and optional cluster profiles before a run. See <a href="cli-reference.md#plan-and-run"><code>preflight</code></a>.</dd>

<dt id="prepare">prepare</dt>
<dd>The login-node phase that imports base images and builds prepared runtime artifacts, reused later by <code>up</code> and <code>run</code>. See <a href="spec-reference.md#x-runtimeprepare-and-x-enrootprepare"><code>x-runtime.prepare</code></a>.</dd>

<dt id="profile">profile</dt>
<dd>A named settings block in <code>.hpc-compose/settings.toml</code>, selected with <code>--profile &lt;name&gt;</code>. See <a href="cli-reference.md#common-flags">Common Flags</a>.</dd>

<dt id="readiness">readiness</dt>
<dd>A gate that holds a dependent service until a probe passes; types are <code>sleep</code>, <code>tcp</code>, <code>http</code>, and <code>log</code>. See <a href="spec-reference.md#readiness"><code>readiness</code></a>.</dd>

<dt id="resume">resume</dt>
<dd>Resume-aware reruns backed by a shared <code>x-slurm.resume.path</code> and attempt-aware state. See <a href="spec-reference.md#x-slurmresume"><code>x-slurm.resume</code></a>.</dd>

<dt id="run-bundle">run bundle</dt>
<dd>A publish-safe, pseudonymized, <code>--archive-root</code>-replayable directory exported by <code>hpc-compose jobs export --out &lt;DIR&gt;</code> with <code>bundle-receipt.json</code>, <code>redaction-report.json</code>, and <code>SHA256SUMS</code> (verified offline with <code>jobs export --verify</code>). See <a href="artifacts-and-resume.md#provenance-lineage-and-publish-safe-run-bundles">Publish-Safe Run Bundles</a>.</dd>

<dt id="runtime-backend">runtime backend</dt>
<dd>The mechanism used to launch services: Pyxis/Enroot, Apptainer, Singularity, or host software, selected with <code>runtime.backend</code>. See <a href="spec-reference.md#runtime"><code>runtime</code></a>.</dd>

<dt id="sealed-script">sealed script</dt>
<dd>The immutable copy of the exact rendered <code>#SBATCH</code> script archived at <code>.hpc-compose/jobs/&lt;job-id&gt;.sbatch</code> (hashed as <code>script_sha256</code> on the submission record) so later runs never overwrite a past job's submitted script. See <a href="files-and-directories.md#metadata-directory">Metadata directory</a>.</dd>

<dt id="service">service</dt>
<dd>One container or host process in the allocation, defined under <code>services.&lt;name&gt;</code> (<code>steps</code> is an accepted alias). See <a href="spec-reference.md#service-fields">Service fields</a>.</dd>

<dt id="smoke-test">smoke test</dt>
<dd>A finite end-to-end run (<code>hpc-compose test</code>) where every service must start, pass readiness, and complete successfully. See <a href="cli-reference.md#development-workflow"><code>test</code></a>.</dd>

<dt id="telemetry-uptime">telemetry uptime</dt>
<dd>The share of a run's node-time the sampler observed (<code>coverage_ratio</code>, from <code>observed_seconds</code> and <code>uncovered_seconds</code>). A reading counts for one sampler interval; when the next reading comes more than two intervals later, the rest of that stretch counts as not observed. After a gap or stall, the run's GPU energy and idle GPU time are stated as lower bounds (<code>≥</code>), or not stated when telemetry observed only part of the allocation. See <a href="runtime-observability.md#metrics">Metrics</a>.</dd>

<dt id="tracked-job">tracked job / tracked run</dt>
<dd>A submission record at <code>.hpc-compose/jobs/&lt;job-id&gt;.json</code> paired with per-job runtime state under <code>&lt;runtime-root&gt;/&lt;job-id&gt;/</code> that lets <code>status</code>, <code>ps</code>, <code>watch</code>, <code>logs</code>, <code>stats</code>, <code>diff</code>, and <code>artifacts</code> reconnect to a run later; "tracked job" and "tracked run" are the same thing. See <a href="cli-reference.md#tracked-runtime">Tracked Runtime</a>.</dd>

<dt id="workspace">workspace</dt>
<dd>Site-managed storage with an expiry date, allocated through the <code>ws_*</code> tools and managed with <code>hpc-compose workspace status/allocate/extend/release</code>; a common home for the shared cache directory. See <a href="workspaces.md">Manage Cluster Workspaces</a>.</dd>

<dt id="x-runtime-prepare"><code>x-runtime.prepare</code></dt>
<dd>The spec block for image-preparation commands and mounts; <code>x-enroot.prepare</code> is an accepted Pyxis/Enroot alias. See <a href="spec-reference.md#x-runtimeprepare-and-x-enrootprepare"><code>x-runtime.prepare</code></a>.</dd>

<dt id="x-slurm"><code>x-slurm</code></dt>
<dd>The spec section for Slurm settings and <code>hpc-compose</code> runtime extensions, available at the top level and per service. See <a href="spec-reference.md#x-slurm"><code>x-slurm</code></a>.</dd>

</dl>

## Related Docs

- [CLI Reference](cli-reference.md)
- [Spec Reference](spec-reference.md)
- [Full Example Specs](example-source.md)
- [Roadmap and Non-Goals](roadmap.md)
