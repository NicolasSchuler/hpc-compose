# Local Slurm dev cluster

> **User guide vs. contributor harness:** For the user-facing quickstart and walkthrough, see [Local Slurm cluster](../docs/src/local-slurm-dev-cluster.md). This README documents the repository scripts, automated E2E suites, and per-spec inventory.

Run hpc-compose specs against a **real Slurm scheduler** on your laptop — no
cluster login required, and no fake-Slurm simulation. The cluster is three
unprivileged containers from one image (Ubuntu 26.04, Slurm 25.11): a login
node that also runs the controller, and two compute nodes.

This is the laptop on-ramp for the Mac↔login-node split: you exercise the *real*
`up` → `sbatch` → `slurmd` → `squeue`/`scontrol` path locally, then run the same
spec unchanged on the cluster.

## Status

> **Verified** on macOS (Apple Silicon) with Docker in a Colima VM (Linux
> arm64): the three end-to-end suites and the selectable cases pass. CI runs
> the three suites on Linux x86_64.
>
> The wrapper also accepts `podman compose`, but the three-node layout has not
> been run with Podman since it replaced the former single privileged
> container. Treat Podman as untested, and rootless engines as not working
> (see "The cluster user").

## Requirements

- A container engine with a compose provider and the engine running: the
  `docker compose` plugin, a standalone `docker-compose`, or `podman compose`.
  The wrapper takes the first one it finds, in that order.
  - macOS Podman: start a rootful machine first (`podman machine init --rootful
    && podman machine start`). Untested, see Status.
- Nothing privileged. No container runs with `privileged: true` or an added
  capability; Slurm keeps away from cgroups (`cgroup.conf`).
- The first `up` compiles `hpc-compose` for the containers (a few minutes) and
  installs Slurm + MariaDB; later starts are fast. An idle cluster uses about
  300 MiB of memory.

## The cluster

| Node | Container | Runs | Slurm resources |
| --- | --- | --- | --- |
| `login` | `hpc-compose-devcluster` | `slurmctld`, `slurmdbd` + MariaDB, `sshd`, the `hpc-compose` CLI | none; jobs do not run here |
| `node1` | `hpc-compose-devcluster-node1` | `slurmd` | 4 CPUs, 2048 MB, feature `cpu` |
| `node2` | `hpc-compose-devcluster-node2` | `slurmd` | 4 CPUs, 2048 MB, features `cpu,simgpu`, GRES `gpu:simgpu:2` |

As on a real cluster, some storage is shared and some is not:

| Path | Scope | What it is |
| --- | --- | --- |
| `/workspace` | shared | your project directory (the repository by default), a bind mount |
| `/home` | shared | home directories, a volume |
| `/var/cache/hpc-compose` | shared | the hpc-compose cache (`CACHE_DIR`, also exported as `SCRATCH`), a volume |
| `/tmp`, `/run`, `/var/spool`, `/var/log` | node-local | separate in every container |

The nodes are separate containers with their own hostname, network stack and
`/tmp`. A service that talks to `localhost` or writes to `/tmp` and expects
another node to see it fails here, as it would on a real cluster.

Every compute node advertises the same fixed size whatever the host offers
(`SlurmdParameters=config_overrides`), so the cluster and its committed cluster
profile look the same on every machine.

### Site policy

The scheduler enforces a small site policy (`slurm.conf`,
`AccountingStorageEnforce=associations,limits,qos`):

| Partition | Nodes | MaxTime | DefaultTime | Notes |
| --- | --- | --- | --- | --- |
| `compose` (default) | `node[1-2]` | 1 h | 10 min | ordinary work |
| `short` | `node1` | 5 min | 2 min | a tight time limit |
| `gpu` | `node2` | 1 h | 10 min | the node with the simulated GPUs |
| `scavenger` | `node[1-2]` | 1 h | 10 min | `PriorityTier=1`: a job in another partition that needs the nodes preempts its jobs, which get their `--signal`, ten seconds of grace, and a requeue. Does not admit the `debug` QOS |

- **Account:** `research`, the only account of the cluster user. A job that
  names another account is refused by `sbatch`.
- **QOS:** `normal` (default) and `debug` (`MaxJobsPerUser=1`,
  `MaxWall=00:10:00`). A second `debug` job stays pending with reason
  `QOSMaxJobsPerUserLimit`.
- **Cluster profile:** `cluster-profile.toml` is the hpc-compose cluster
  profile of exactly this configuration, written by `hpc-compose doctor
  cluster-report`. After changing `slurm.conf` or `gres.conf`, regenerate it
  with `just dev-cluster-profile`; the end-to-end suite fails when the cluster
  and the profile differ.

### The cluster user

Commands run as `researcher`, an ordinary account, not as root. The entrypoint
creates it on every node with the same uid and a home directory on the shared
`/home` volume.

```bash
scripts/devcluster.sh exec id                         # researcher, on the login node
scripts/devcluster.sh exec --node node2 hostname      # on a compute node
scripts/devcluster.sh exec --root scontrol show node  # as root, to administer a node
```

`researcher` takes the uid that owns the project directory inside the
containers, so that hpc-compose can write run state into `/workspace`. Where the
engine presents the bind mount as owned by root (Colima does), it takes uid
1000. `up` then tries a write as that user and stops with advice
when it fails. Set `DEVCLUSTER_USER_UID` to choose the uid.

A rootless engine (Podman's default, rootless Docker) maps the host user to
root inside the containers and every other container uid to an id that cannot
write your project. No ordinary cluster user can work there, so `up` stops at
the write check. Use a rootful engine.

### Simulated GPUs

`node2` offers two GPUs of type `simgpu`. Their device files are links to
`/dev/null` (`gres.conf`), and `simgpu/nvidia-smi` stands in for the vendor tool
on that node. Slurm schedules and accounts the GPUs like real ones: `--gpus`
selects them, the job gets `CUDA_VISIBLE_DEVICES`, and `sacct` shows
`gres/gpu`. The stand-in answers the queries of the hpc-compose GPU metrics
collector, so the GPU sampler, host facts, and the idle-GPU accounting in
`stats` run end to end.

**Nothing here is a measurement.** The stand-in reports constants, and a GPU
reads as busy only while a live process claims it:

```bash
echo "<gpu index> [<memory MiB> [<utilization %>]]" > /run/simgpu/claims/$$
```

`specs/simulated-gpu.yaml` asks for both GPUs and claims one, so `stats
--summary` shows one busy device and the idle time of the other. Do not use
this output as evidence about a workload. Out of reach on the dev cluster: real
utilization, per-service GPU attribution (it needs `proctrack/cgroup`), MIG
devices, and AMD GPUs.

### What differs from a real cluster

- **No resource limits.** Slurm does no cgroup work here, so CPU and memory
  requests are scheduled and accounted but not enforced, and the CPU sampler
  sees the host's cores, not the four that Slurm advertises.
- **No login environment for jobs.** A job submitted with `sbatch
  --get-user-env` or with any explicit `--export` list (`--export=NONE`,
  `--export=VAR`, and also `--export=ALL,VAR=value`) makes `slurmd` load the
  user's login environment in a new PID namespace. An unprivileged container
  may not create one. `job_submit.lua` therefore refuses such a job at
  submission and says why; the default (`--export=ALL`) works. A real cluster
  accepts these jobs.
- **Only the login node has `hpc-compose`.** Compute nodes run the generated
  batch script and its steps. Readiness probes run in the batch script, on the
  first node of the allocation.
- **Job ids start at a number taken from the clock** when a cluster is created,
  so a new cluster does not reuse the `.hpc-compose/<job id>` directories an
  earlier one left in the same project.
- **The munge key is baked into the image.** It is a throwaway credential of a
  cluster that only your machine can reach, not a secret.

### Configuration knobs

- `DEVCLUSTER_ENGINE` (`docker` or `podman`) restricts the wrapper to one
  engine when both are installed.
- `DEVCLUSTER_USER_UID` sets the uid of the cluster user (see above). It is read
  when the cluster is created; run `scripts/devcluster.sh down` first.
- `DEVCLUSTER_SSH_PORT` (default `2222`) sets the host port mapped to the
  login node's sshd (used by the remote/OTP harnesses).
  Export it to avoid a clash with something already bound to `2222`, e.g.
  `DEVCLUSTER_SSH_PORT=2223 scripts/devcluster.sh up`. Both e2e harnesses honour
  the same variable, so set it once in your shell before running either.
- `DEVCLUSTER_READY_TIMEOUT` (default `120`) is how many seconds `up` waits for
  both compute nodes to register.
- `DEVCLUSTER_SKIP_BUILD=1` reuses an existing `hpc-compose-devcluster:latest`
  image instead of rebuilding it.
- `SLURM_VERSION` (build ARG, default pins the Slurm packages to a known-good
  release) makes image builds reproducible. Bump it when the base image
  supersedes that version — see the comment in `Dockerfile`; build with
  `--build-arg SLURM_VERSION=` (empty) to unpin.

## Quickstart

```bash
# Build the image and start the cluster (mounts the repo at /workspace).
# Returns when both compute nodes are idle.
scripts/devcluster.sh up

# Show the partitions and their nodes.
scripts/devcluster.sh sinfo

# Submit the smallest end-to-end spec against the real scheduler.
scripts/devcluster.sh run dev-cluster/specs/hello.yaml

# Or drive the checked-in test --submit smoke path through the dev cluster.
hpc-compose test --submit --dev-cluster -f dev-cluster/specs/_extra/test-pass.yaml

# Prove multi-service ordering: a `client` waits on a `server` readiness gate
# (depends_on) before hitting it, then the allocation drains to COMPLETED.
scripts/devcluster.sh run dev-cluster/specs/multi-service.yaml

# Preview a run WITHOUT submitting: render the exact sbatch and stop. `run`
# forwards extra args to `hpc-compose up`, so `--dry-run` works against the
# dev cluster too — nothing reaches the scheduler (see "Safe dry-runs" below).
scripts/devcluster.sh run dev-cluster/specs/hello.yaml --dry-run

# Tear down when done. Removes the containers and their volumes.
scripts/devcluster.sh down
```

### A tour of what a real cluster adds

The cluster stays up between these steps.

```bash
# Two services on two nodes: the client reaches the server by node hostname,
# and stats reports CPU use for node1 and node2.
scripts/devcluster.sh run dev-cluster/specs/multi-node.yaml
scripts/devcluster.sh exec hpc-compose stats -f dev-cluster/specs/multi-node.yaml

# A job on the gpu partition that asks for both simulated GPUs and uses one.
# The summary reports the idle GPU time of the over-requested device.
scripts/devcluster.sh run dev-cluster/specs/simulated-gpu.yaml
scripts/devcluster.sh exec hpc-compose stats -f dev-cluster/specs/simulated-gpu.yaml --summary

# Site policy, before submitting: write the cluster profile next to the policy
# specs, then let validate compare a request against it. The overlay asks for
# thirty minutes in a partition that allows five.
scripts/devcluster.sh exec hpc-compose doctor cluster-report \
  --out dev-cluster/specs/_policy/.hpc-compose/cluster.toml
scripts/devcluster.sh exec hpc-compose validate \
  -f dev-cluster/specs/_policy/base.yaml \
  -f dev-cluster/specs/_policy/time-over-partition-limit.yaml

# Site policy, at submission: sbatch refuses an unknown account, and hpc-compose
# adds a hint on how to list what you may use.
scripts/devcluster.sh run dev-cluster/specs/_policy/base.yaml \
  -f dev-cluster/specs/_policy/unknown-account.yaml
```

A cluster profile applies to every spec below the directory that holds its
`.hpc-compose/`, which is why the tour does not write it to the repository
root. Each other overlay in `specs/_policy/` changes one field of the base
request; its header comment says what the profile warns about and what Slurm
does with the job.

### Safe dry-runs against the dev cluster

The dev cluster is the safest place to preview a real run: `up --dry-run` renders
the exact sbatch it would submit and stops — no job is created, so the queue and
accounting database stay untouched. It works both ways:

```bash
# On the login node: renders .../hpc-compose.sbatch, exit 0,
# and submits nothing. Add --format json for {submitted:false, job_id:null, dry_run:true}.
scripts/devcluster.sh run dev-cluster/specs/hello.yaml --dry-run

# Host preview with a remote target configured: still renders locally and exits
# before SSH, rsync, preparation, or submission. The target may be unreachable.
HPC_COMPOSE_REMOTE_SSH_OPTS="-p 2222 -i <your-key> -o StrictHostKeyChecking=no" \
  hpc-compose up --remote=researcher@localhost -f dev-cluster/specs/hello.yaml --dry-run
```

Both paths are asserted end to end: the rendered script exists and is valid,
the remote preview creates no staged project, and `squeue`/`sacct` show no new
job. See "Automated end-to-end check".

To work on your own project instead of this repo:

```bash
scripts/devcluster.sh up --project /path/to/your/project
scripts/devcluster.sh run compose.yaml
hpc-compose test --submit --dev-cluster -f compose.smoke.yaml
```

Everything the wrapper does is a thin shell over `docker/podman compose` and
`exec`; run those directly if you prefer (see `compose.yaml`).

A cluster created before the cluster user existed ran everything as root, and
may have left root-owned `.hpc-compose/` directories in your project on engines
that keep container ownership on the host. Remove them if `scripts/devcluster.sh`
or `up` fails because `researcher` cannot write the project or `.hpc-compose/`
metadata.

## What this validates — and what it doesn't

Use `runtime.backend: host` for dev-cluster specs (see `specs/hello.yaml`). That
runs each service as a plain process on its compute node, which is what makes
the local loop tractable.

**Validated locally** (the bulk of hpc-compose's value, and the easy-to-break
part):

- spec rendering and `sbatch` submission against a real controller
- service startup ordering (`depends_on`) and readiness gates
- multi-service composition inside one allocation
- services placed on different nodes of one allocation: the client reaches the
  server over the cluster network by node hostname, `status` shows one node per
  service, and the CPU sampler on the batch node collects from both nodes
  (`specs/multi-node.yaml`)
- honest telemetry when a node stops answering: `slurmd` on the other node is
  frozen for a few seconds under a running job, `coverage.jsonl` records the
  ticks with one of two nodes, `stats` reports the gap (`TELEMETRY GAPS` once
  the sampler's last three ticks saw both nodes again, `TELEMETRY DEGRADED`
  otherwise), and the job still completes
- a publish-safe bundle of that degraded run: `jobs export`, `jobs export
  --verify`, and an offline `stats --archive-root` replay from a moved copy with
  no Slurm command on `PATH`, which reproduces the live summary, keeps the
  telemetry warning, and shows the nodes under pseudonyms; one changed byte
  makes verification fail
- GPU scheduling and the GPU telemetry pipeline against the simulated GPUs:
  `gres/gpu` in `sacct`, `CUDA_VISIBLE_DEVICES`, `gpu.jsonl`, host facts, peak
  GPU memory and idle-GPU seconds in `stats --summary`
  (`specs/simulated-gpu.yaml`) — the pipeline, not measurements
- site policy (`specs/_policy/`): the committed cluster profile matches the
  cluster and reports drift after a partition limit changes; `validate` warns
  about a time limit, partition, QOS, node feature or GPU request the profile
  does not offer; `sbatch` rejections for a wrong partition, QOS or account
  carry the hpc-compose hint; `debug` explains jobs left pending by
  `PartitionTimeLimit` and `QOSMaxJobsPerUserLimit`
- failure drills read through `debug --format json`: a job that runs into its
  walltime (TIMEOUT, with the `USR1` warning delivered first), a held job that
  misses its `--deadline` (DEADLINE), and a job waiting for a reservation
- scheduler-facing observability: `up`, `status`, `watch`, `logs`, `ps`
- `sacct`-backed commands — `up` and `stats` track to a terminal state thanks to
  `slurmdbd` + MariaDB on the login node
- expected failure propagation from a nonzero service exit through `up`,
  `status`, `ps`, `logs`, and accounting
- real `sbatch --array` fan-out: per-task `sacct` accounting rows and the
  merged `status --array` view (`specs/_extra/array.yaml`)
- the `restart_on_failure` batch-supervisor loop — a service that fails twice
  then succeeds drains to COMPLETED only after real srun re-invocations
  (`specs/restart-policy.yaml`)
- `cancel` against a live RUNNING job: a real `scancel` drives `sacct` to the
  CANCELLED terminal state (`specs/_extra/long-running.yaml`)
- artifact teardown collection into the tracked payload dir, then `artifacts`
  export and `pull` resolution against a **real** manifest (`specs/artifacts.yaml`)
- scheduler-level inter-job dependencies — `slurm.dependency` (`afterok`) holds a
  consumer PENDING until the producer terminates, enforced ordering verified from
  accounting (`specs/_extra/dep-producer.yaml` + `dep-consumer.yaml`)
- `failure_policy: ignore` — a nonzero service exit does NOT fail the job
  (`specs/ignore-policy.yaml`); and `depends_on: service_completed_successfully`
  one-shot DAG ordering across three stages (`specs/pipeline-dag.yaml`)
- the tracked-state readers over a real run — `debug`,
  `jobs list`, `clean --dry-run`
- the host-backend resume dir — `$HPC_COMPOSE_RESUME_DIR` resolves to the real
  on-node path, not the unmounted container mount (`specs/_extra/resume.yaml`)
- `alloc` opens a real `salloc` and `run` reuses that allocation via `srun`
  instead of a fresh `sbatch`
- safe dry-runs: `up --dry-run` (on the login node) and `up --remote --dry-run`
  (host-side) render the real sbatch locally but submit nothing; the remote form
  also proves that no SSH session or remote stage is created
- the **one-OTP-per-session** property of the laptop thin client: the login
  node is flipped into an OTP/2FA-requiring sshd, and a multi-command session
  (`up --remote`, remote `status`/`stats`/`logs`/`diff`/`pull`/`jobs list`
  follow-ups, and remote cleanup)
  is shown to authenticate **exactly once** via SSH ControlMaster multiplexing
- read-side affordances over the live scheduler: `diff` (pairwise + N-way
  comparison of two real runs), and the
  interactive `watch` TUI driven under a pseudo-terminal (it enters **and**
  restores the alternate screen, so it never leaves the terminal in a bad state)

**Not validated locally** (revalidate on the cluster):

- the container-runtime layer (`pyxis`/`enroot`, `apptainer`). Enroot needs
  unprivileged user namespaces that don't nest cleanly inside Docker/Podman
  (`enroot-nsenter: failed to create user namespace`), so the dev cluster uses
  `host` instead. Containerized services are validated on the real cluster.
- GPU execution and real GPU numbers. The two GPUs are simulated (see
  "Simulated GPUs").
- resource limits enforced through cgroups, and anything else under "What
  differs from a real cluster".
- MPI launch across nodes and high-speed interconnects: the image carries no MPI
  library.
- allocations larger than two nodes.
- `stats` live step sampling (`sstat`) applies only while a job is running;
  once a job completes, `stats --accounting` reads post-run accounting from
  `sacct`.

## Automated end-to-end check

`scripts/devcluster_e2e.sh` (also `just dev-cluster-e2e`) boots the cluster and
runs every spec under `specs/` through the real path. Each checked-in spec has
an explicit expected outcome, and the harness asserts:

- the job submits via real `sbatch`,
- it drains to the expected terminal state via `sacct` with the expected exit
  code shape,
- the expected log output is present, and
- `status` and `ps` render tracked runtime data.

For all specs, it checks `stats` does not regress into the
known `sstat`/`AllocTRES` field mismatch.

On an Apple Silicon laptop the suite takes about four minutes with the image
already built.

### Selectable local cases (not CI)

Five higher-impact scheduler contracts are available as opt-in local cases.
They are deliberately **not** added to the CI E2E matrix:

```bash
just dev-cluster-cases
just dev-cluster-case preemption
just dev-cluster-case partition-preemption
just dev-cluster-case node-failure
just dev-cluster-case fs-probes
just dev-cluster-case remote-reads
```

`preemption` proves a real `USR1` checkpoint, `scontrol requeue`, and attempt-2
resume. `partition-preemption` proves the same cycle when Slurm itself preempts:
a job in the `short` partition takes `node1` from a requeueable `scavenger` job,
which checkpoints on `USR1`, is requeued, and completes from the checkpoint; it
takes a minute or two because Slurm delays each requeue. `node-failure` stops a
compute node's container under a running job, expects `NODE_FAIL`, and brings
the node back into service. `fs-probes` runs the active `sbatch --wait`
visibility/rename/headroom probe. `remote-reads` submits an artifact-producing
job through the SSH login node, then reads that same job through remote
`status`, `stats`, `logs`, and `pull` without creating another allocation.

The cluster stays up between cases for fast local iteration. Set
`DEVCLUSTER_E2E_DOWN=1` on a case invocation to tear it down afterward. A failed
case preserves scheduler and container diagnostics under
`.tmp/devcluster-cases/`; a successful case removes its temporary state. The
runner serializes local cases, snapshots the pre-existing queue, and avoids
blanket cleanup for these selectable cases.

Specs that self-terminate to a terminal state ride this generic
`up --watch-mode line` loop. Specs that need a different flow — `--detach` plus
polling, multi-job orchestration, or a `scancel` — live under `specs/_extra/`
(which the generic loop does **not** glob) and are driven by dedicated blocks
that submit detached, poll `sacct`/`squeue`, and cover: array fan-out, the
cancel→CANCELLED path, and scheduler inter-job dependencies. A post-loop
deep-check resolves the `artifacts.yaml` manifest through `pull` and `artifacts`.
A leaked detached job can't strand the nodes: every `--detach` submission
is registered and `scancel`ed in the EXIT trap. Adding an `_extra/` spec without
a dedicated block fails the harness loudly, mirroring the generic registry. A
post-loop block also proves the **dry-run-submits-nothing** property: `up
--dry-run` renders a valid sbatch while the queue and accounting db stay
unchanged (text and `--format json` forms). Further blocks drive the read-side
affordances against the live scheduler — an N-way `diff` of two real
runs, and the
interactive `watch` TUI under a pseudo-terminal (asserting it enters and restores
the alternate screen).

The login node is also reachable over SSH (`sshd` + `rsync`, port `2222`,
user `researcher`; root cannot log in), which `scripts/devcluster_remote_e2e.sh`
uses to exercise the thin remote-submit path (`up --remote`) from the host: it
rsyncs the project to the login node and submits over SSH, asserting a real
remote `sbatch` tracked to COMPLETED, then that `up --remote --dry-run` remains
a local static preview and does not recreate the remote stage. That harness
injects a throwaway per-run key (no SSH credentials are baked into the image).

`scripts/devcluster_otp_e2e.sh` (also `just dev-cluster-otp-e2e`) closes the
last laptop-thin-client gap: real login nodes demand an OTP/2FA per SSH session,
and hpc-compose copes via SSH ControlMaster multiplexing so a whole session
authenticates **once**. The harness flips the login node into an OTP-requiring
sshd (publickey **plus** an interactive second factor counted by a `pam_exec`
hook — see `otp-sim.sh`), verifies a key-only login is now *rejected*, then
drives a multi-command laptop session (`up --remote`, remote
`status`/`stats`/`logs`/`diff`/`pull`/`jobs list` follow-ups, and a
`pull`-style `rsync`) and asserts **exactly one**
authentication occurred — corroborated by the live ControlMaster socket and `ssh
-O check`. It restores the key-only sshd and removes the control socket on exit.

CI runs the three suites as a **separate** `dev-cluster-e2e` job on a Linux
runner (`.github/workflows/dev-cluster.yml`) that runs in parallel with — and
never gates — the fast lint/unit lanes. The release workflow calls the same
job, and publishing waits for it. It prebuilds the image with a cached cargo
build layer (`docker/build-push-action` + `type=gha`), then boots with
`DEVCLUSTER_SKIP_BUILD=1` to reuse it. This is the harness that closes the
unit-suite gap: it exercises the scheduler/cluster code paths the unit tests
mock out. The `host`-backend scope above still applies — the e2e check does
**not** cover the `pyxis`/`enroot` runtime layer or GPU execution.

## Manual real-GPU check (metrics pipeline)

The dev cluster's GPUs are simulated, so the one gap the
automated harnesses cannot close is the **real-GPU metrics pipeline**:
`gpu.jsonl`, the sampler's `gpu` node in `stats --format json`, and a populated
`gpu_count`. `scripts/remote_gpu_e2e.sh` (also `just remote-gpu-e2e`) closes it
against a real cluster (HAICORE by default). It is **opt-in and manual**: it
needs a live login node, a real GPU allocation, and **one** interactive OTP, so
it is deliberately **not** part of `just ci` and never runs in CI.

It drives the thin laptop client end to end over a **single OTP session**: it
opens one SSH ControlMaster up front (the only prompt), then `up --remote`s a
tiny 1-GPU `cuda-probe`-style job (`examples/cuda-probe.yaml`), watches it to
COMPLETED, reads `stats --remote --format json` (asserting `sampler.cpu`, gpu
`nodes`, and `gpu_count >= 1`), and `rsync`s the job-local `gpu.jsonl` /
`cpu.jsonl` over the shared master to assert non-null GPU
utilization/memory and non-null CPU utilization rows. Every later
`ssh`/`rsync`/`--remote` reuses the one master, so the whole run costs one OTP.

Run it by hand (requires `jq` locally; defaults `HPC_REMOTE_HOST=haicore`, `HPC_SLURM_ACCOUNT=kastel`,
`HPC_SLURM_PARTITION=normal`, `HPC_SLURM_GRES=gpu:1` — HAICORE has `gpu:1`, not
`gpu:full`):

```sh
# Uses your ~/.ssh config alias for the login host (hostname/user/OTP).
HPC_REMOTE_HOST=haicore just remote-gpu-e2e
```

Safety and cleanup (EXIT trap, safe to re-run): it cancels **only** the job id
this run submitted — never a blanket `scancel`, since a real cluster may hold
unrelated production jobs — removes this run's per-run remote stage dir
(`~/.hpc-compose-remote/remote-gpu-e2e-<hash>`), and closes the ControlMaster.

## Files

| File | Purpose |
| --- | --- |
| `Dockerfile` | Multi-stage build: compile `hpc-compose`, then a Slurm + MariaDB node image |
| `slurm.conf` | Slurm configuration of all three nodes: node sizes, partitions, enforced accounting, preemption, GRES |
| `cgroup.conf` | `CgroupPlugin=disabled`: Slurm does no cgroup work in the unprivileged containers |
| `gres.conf` | The two simulated GPUs of `node2` |
| `job_submit.lua` | Submit filter that refuses jobs asking for a login environment, with the reason |
| `simgpu/nvidia-smi` | Stand-in for `nvidia-smi` on `node2`; reports constants and live claims, never measurements |
| `cluster-profile.toml` | The hpc-compose cluster profile of this cluster (`just dev-cluster-profile` regenerates it) |
| `slurmdbd.conf` | Accounting daemon config (installed 0600 at boot) for `sacct` |
| `entrypoint.sh` | Per role (`DEVCLUSTER_ROLE`). Every node: cluster user, munge. Login: MariaDB + slurmdbd → account and QOS → `slurmctld` → `sshd`. Compute: simulated GPU devices → `slurmd`. Surfaces failures |
| `otp-sim.sh` | `otp-sim {enable\|disable\|reset\|count}`: toggles the login node's sshd into an OTP/2FA-requiring mode and counts authentications (used by the one-OTP e2e) |
| `pty-run.py` | Runs a command under a fresh pseudo-terminal (sized 40×120) and captures its output, so the e2e can drive the crossterm `watch` TUI non-interactively |
| `compose.yaml` | Three unprivileged services (`login`, `node1`, `node2`) and the shared volumes, for `docker compose`/`podman compose` |
| `specs/hello.yaml` | Smallest `host`-backend spec to prove the loop |
| `specs/multi-service.yaml` | Two `host`-backend services proving `depends_on` + a readiness gate (server/client) against the real scheduler |
| `specs/failing-service.yaml` | Negative `host`-backend spec proving nonzero service exits propagate through real scheduler state |
| `specs/restart-policy.yaml` | `restart_on_failure` supervisor: fails then succeeds, draining to COMPLETED via real srun re-invocations |
| `specs/artifacts.yaml` | Real artifact teardown collection + manifest, exercised end to end by the `pull`/`artifacts` deep-check |
| `specs/ignore-policy.yaml` | `failure_policy: ignore` — a nonzero service exit does not fail the job |
| `specs/pipeline-dag.yaml` | `depends_on: service_completed_successfully` one-shot DAG ordering across three stages |
| `specs/multi-node.yaml` | One service per node of a two-node allocation; the client reaches the server by node hostname. Also the job of the degraded-telemetry drill and the bundle block |
| `specs/simulated-gpu.yaml` | A job on the `gpu` partition that asks for both simulated GPUs and claims one |
| `specs/_policy/base.yaml` | A request that fits the site policy; the other files in `_policy/` are one-field overlays that do not (time limit, partition name, QOS, account, node feature, GPU on a CPU partition, the `debug` QOS) |
| `specs/_extra/array.yaml` | `sbatch --array` fan-out (driven detached; the generic loop doesn't glob `_extra/`) |
| `specs/_extra/long-running.yaml` | A long sleep used by the cancel→CANCELLED block |
| `specs/_extra/dep-producer.yaml` | Producer half of the scheduler inter-job dependency block |
| `specs/_extra/dep-consumer.yaml` | Consumer half: `slurm.dependency` (`afterok`) held PENDING until the producer terminates |
| `specs/_extra/resume.yaml` | Host-backend resume dir: `$HPC_COMPOSE_RESUME_DIR` is a real on-node path, not the container mount |
| `specs/_extra/watch-tui.yaml` | A ~20s job that stays RUNNING long enough for the pty-driven `watch` TUI block to attach, render, and auto-exit on success |
| `specs/_extra/test-pass.yaml` | Passing half of the `test --submit` smoke block (service completes → "smoke test passed", exit 0) |
| `specs/_extra/test-fail.yaml` | Failing half of the `test --submit` smoke block (service exits nonzero → "smoke test failed", nonzero exit) |
| `specs/_extra/down.yaml` | A long sleep used by the `down --job-id --yes` block: real scancel → CANCELLED plus tracked-state reaping |
| `specs/_extra/graceful-control.yaml` | The job of the live control block: an in-allocation service restart and `down --graceful` |
| `specs/_extra/walltime.yaml` | A job that outlives its two-minute limit: `USR1` warning, then TIMEOUT |
| `specs/_extra/deadline.yaml` | Submitted held with a `--deadline`: PENDING (held), then DEADLINE |
| `specs/_extra/reservation.yaml` | A job that waits for an advance reservation |
| `specs/_local/preemption.yaml` | Opt-in local-only USR1 checkpoint → requeue → resumed-attempt contract |
| `specs/_local/partition-preemption.yaml` | Opt-in local-only requeueable `scavenger` job that Slurm preempts for a job in `short` |
| `specs/_local/node-failure.yaml` | Opt-in local-only job whose compute node is stopped under it |
| `specs/_local/fs-probes.yaml` | Opt-in local-only input for the active shared-filesystem probe |
| `../scripts/devcluster.sh` | `up` / `run` / `exec` / `sinfo` / `logs` / `down` wrapper |
| `../scripts/devcluster_engine.sh` | Container-engine detection and the cluster user, sourced by the other dev-cluster scripts |
| `../scripts/devcluster_collect_evidence.sh` | Collects redacted logs and scheduler state of all three nodes after a failed CI run |
| `../scripts/devcluster_case.sh` | Selectable local-only case dispatcher (`preemption`, `partition-preemption`, `node-failure`, `fs-probes`, `remote-reads`); not run in CI |
| `../scripts/devcluster_local_case.sh` | Shared lifecycle, scoped cleanup, and failure diagnostics for the local cases that run on the cluster |
| `../scripts/devcluster_case_assert.py` | Stable JSON contract assertions used by the selectable local cases |
| `../scripts/devcluster_e2e.sh` | In-container end-to-end harness (generic loop + dedicated blocks for `_extra/` and `_policy/`; checks `sacct`/`status`/`ps`/`stats`/`pull`, multi-node placement, degraded telemetry, simulated GPUs, the bundle replay, and the site policy) |
| `../scripts/devcluster_remote_e2e.sh` | Remote-submit end-to-end harness: drives `up --remote` from the host against the login node over SSH (`sshd` + `rsync` in the image; port `2222`); also asserts remote `--dry-run` is a local static preview with no remote stage or submission |
| `../scripts/devcluster_otp_e2e.sh` | One-OTP end-to-end harness: flips the login node into an OTP/2FA-requiring sshd and proves a multi-command laptop session authenticates exactly once via SSH ControlMaster multiplexing |
| `../scripts/remote_gpu_e2e.sh` | Opt-in **real-GPU** manual check (`just remote-gpu-e2e`, HAICORE by default; **not** in CI): one-OTP session that `up --remote`s a 1-GPU job and asserts the metrics pipeline (`gpu.jsonl`, `cpu.jsonl`, `stats --format json` sampler nodes + `gpu_count`) against real hardware |
