# Local Slurm Dev Cluster

The local Slurm dev cluster is source-checkout tooling for running hpc-compose
against a real throwaway scheduler on a laptop. It starts three unprivileged
Docker or Podman containers from one image: a login node that also runs the
controller (`slurmctld`, `slurmdbd`, MariaDB, `sshd`, and the current
checkout's `hpc-compose` binary) and two compute nodes (`slurmd`). The image is
Ubuntu 26.04 with Slurm 25.11.

Use it when you want a real scheduler smoke test before moving to a shared
cluster. It is not a dry-run: `scripts/devcluster.sh run ...` calls real
`sbatch` on the login node, and the job runs on the local compute nodes.

## Preview Levels

| Goal | Command | Scheduler contact | Writes runtime state |
| --- | --- | --- | --- |
| Redacted static plan | `hpc-compose --offline plan --format json -f compose.yaml` | None | No |
| Owner-only submission-script preview | `hpc-compose up --dry-run -f compose.yaml` | None | Writes only the rendered script |
| Real local scheduler smoke test | `scripts/devcluster.sh run compose.yaml` or `hpc-compose test --submit --dev-cluster -f compose.yaml` | Local dev-cluster `sbatch` | Yes, inside the mounted project |

Use `plan` first for fast, redacted static feedback. Use `up --dry-run` only
when you need the exact rendered script; it skips preflight, preparation, SSH,
Slurm, launch, and tracking. Use the dev cluster when you specifically want to exercise hpc-compose's real
`up -> sbatch -> slurmd -> sacct` path without a cluster login.

## Requirements

- A source checkout of this repository. Release archives install the CLI and
  manpages, not the dev-cluster wrapper and Dockerfile.
- Docker or Podman with a compose provider: the `docker compose` plugin, a
  standalone `docker-compose`, or `podman compose`. The wrapper picks the first
  one it finds; set `DEVCLUSTER_ENGINE=docker` or `DEVCLUSTER_ENGINE=podman` to
  choose.
- No privileged containers and no added capabilities.

## What the Cluster Looks Like

| Node | Role | Shared storage | Node-local |
| --- | --- | --- | --- |
| `login` | login node and controller; the only node with `hpc-compose` | `/workspace` (your project), `/home`, `/var/cache/hpc-compose` | `/tmp`, `/run`, Slurm spool and logs |
| `node1` | compute, 4 CPUs, 2 GB, feature `cpu` | same | same |
| `node2` | compute, 4 CPUs, 2 GB, features `cpu,simgpu`, two simulated GPUs | same | same |

Every node advertises the same fixed size whatever the host offers, so the
cluster looks the same on every machine. Slurm enforces no CPU or memory
limits here: an unprivileged container cannot manage cgroups.

The cluster has a small site policy, enforced by Slurm:

| Partition | Nodes | Time limit (default) | Purpose |
| --- | --- | --- | --- |
| `compose` (default) | `node[1-2]` | 1 h (10 min) | ordinary work |
| `short` | `node1` | 5 min (2 min) | a partition with a tight time limit |
| `gpu` | `node2` | 1 h (10 min) | the node with the simulated GPUs |
| `scavenger` | `node[1-2]` | 1 h (10 min) | low priority; its jobs are preempted and requeued when another partition needs the nodes |

- Jobs run as the cluster user `researcher`, an ordinary account, under the
  account `research`. A job with another account is refused.
- Two QOS exist: `normal` (the default) and `debug`, which runs one job per
  user at a time and at most ten minutes. `scavenger` does not admit `debug`.
- `dev-cluster/cluster-profile.toml` is the hpc-compose
  [cluster profile](cluster-profiles.md) of exactly this configuration.

## Quickstart

From the repository root, start the three local containers. The first run
builds the image.

```bash
scripts/devcluster.sh up
```

Check that both compute nodes are idle.

```bash
scripts/devcluster.sh sinfo
```

Submit the hello job to the local scheduler.

```bash
scripts/devcluster.sh run dev-cluster/specs/hello.yaml
```

Alternatively, run a finite smoke test. This starts the cluster if necessary
and submits a separate test job.

```bash
hpc-compose test --submit --dev-cluster -f dev-cluster/specs/_extra/test-pass.yaml
```

### Test another project

To use your own project in place of this repository, first finish any running
jobs. From the hpc-compose checkout, mount your project at `/workspace`.

```bash
scripts/devcluster.sh up --project "${PROJECT_DIR:?Set PROJECT_DIR to your project directory}"
```

Submit the mounted project's `compose.yaml`.

```bash
scripts/devcluster.sh run compose.yaml
```

Alternatively, run this smoke test **from your project's root** with a
source-checkout build of hpc-compose. The wrapper selects the project to
mount from the current directory and submits the test on the login node.

```bash
hpc-compose test --submit --dev-cluster -f compose.smoke.yaml
```

This lets you exercise a real `sbatch` from macOS while the Linux containers
run the job.

Specs run in the dev cluster should use `runtime.backend: host`. That keeps the
local loop tractable and avoids nesting Pyxis/Enroot or Apptainer inside
Docker/Podman. If your production spec uses a container backend, keep a small
host-backend smoke variant for local scheduler validation and revalidate the
container runtime on the real cluster.

### Remove the local cluster

Skip this step if you're continuing the tour with the repository mounted.
When finished, save any results you need outside the cluster volumes.
From the hpc-compose checkout, `down` removes the containers and **deletes
their volumes**, including the cluster home directories and shared cache.

```bash
scripts/devcluster.sh down
```

## A Short Tour

Each step shows something a single-node toy scheduler cannot. The cluster stays
up between steps.

Submit two services on two nodes. The client reaches the server by node
hostname.

```bash
scripts/devcluster.sh run dev-cluster/specs/multi-node.yaml
```

Check CPU use for both nodes.

```bash
scripts/devcluster.sh exec hpc-compose stats -f dev-cluster/specs/multi-node.yaml
```

Submit a job on the `gpu` partition that asks for both simulated GPUs and
uses one.

```bash
scripts/devcluster.sh run dev-cluster/specs/simulated-gpu.yaml
```

On the current `main` checkout, look for idle GPU time on the unused
device in the summary.

```bash
scripts/devcluster.sh exec hpc-compose stats -f dev-cluster/specs/simulated-gpu.yaml --summary
```

Write the cluster profile next to the policy specs.

```bash
scripts/devcluster.sh exec hpc-compose doctor cluster-report \
  --out dev-cluster/specs/_policy/.hpc-compose/cluster.toml
```

Validate a request against the profile before submission. Expect a time
limit error because the overlay asks for thirty minutes in a partition
that allows five.

```bash
scripts/devcluster.sh exec hpc-compose validate \
  -f dev-cluster/specs/_policy/base.yaml \
  -f dev-cluster/specs/_policy/time-over-partition-limit.yaml
```

A profile applies to every spec below the directory that holds its
`.hpc-compose/`, which is why this one is not written to the repository root.

Submit a request the site refuses, and read the hint that hpc-compose adds to
the scheduler's message:

```bash
scripts/devcluster.sh run dev-cluster/specs/_policy/base.yaml \
  -f dev-cluster/specs/_policy/unknown-account.yaml
```

The other overlays in `dev-cluster/specs/_policy/` each change one field of the
base request: a misspelled partition, an unknown QOS, a node feature or a GPU
the partition does not have, and the `debug` QOS.

## The Cluster User

Commands run as `researcher`, not as root, as they would on a real cluster.
The account has the same uid on all three nodes and a home directory on the
shared `/home` volume.

```bash
scripts/devcluster.sh exec id                         # researcher, on the login node
scripts/devcluster.sh exec --node node2 hostname      # on a compute node
scripts/devcluster.sh exec --root scontrol show node  # as root, to administer a node
```

`researcher` takes the uid that owns the project directory, so that it can
write run state into `/workspace`; where the engine presents the mount as owned
by root, it takes uid 1000. `up` checks that the account can write there and
stops with advice when it cannot. Set `DEVCLUSTER_USER_UID` to choose the uid.

Use a rootful engine. A rootless engine (Podman's default, rootless Docker)
maps the host user to root inside the containers, so no ordinary cluster user
can write the project there, and `up` stops at the write check. The cluster is
verified with Docker; it has not been run with Podman in this layout.

## Simulated GPUs

`node2` offers two GPUs of type `simgpu`. Slurm schedules and accounts them
like real ones (`--gpus`, `CUDA_VISIBLE_DEVICES`, `gres/gpu` in `sacct`), and a
stand-in `nvidia-smi` on that node answers the queries of the hpc-compose GPU
metrics collector. This exercises GPU scheduling, the GPU sampler, host facts,
and the idle-GPU accounting in `stats`.

**None of the numbers is a measurement.** A simulated GPU reports constants
and reads as busy only while a live process claims it. Inside a simulated
GPU job, this shell command claims GPU 0 for the life of the shell.

```bash
printf '%s\n' '0 4096 90' > "/run/simgpu/claims/$$"
```

The fields are GPU index, memory in MiB and utilization in percent. The last
two default to `4096` and `90` when omitted.

Do not use dev-cluster GPU output as evidence about a workload. Real
utilization, per-process attribution by Slurm, MIG devices, and AMD GPUs need a
real cluster.

## What Differs From a Real Cluster

- No resource limits are enforced, and the CPU sampler sees the host's cores,
  not the four that Slurm advertises.
- A job that asks Slurm to load the user's login environment (`sbatch
  --get-user-env`, or any `--export` list other than the default) is refused at
  submission with an explanation. The compute nodes are unprivileged containers
  and cannot do that; a real cluster accepts such a job.
- Only the login node has `hpc-compose`. Compute nodes run the generated batch
  script and its steps, as on a real cluster.
- The munge key is baked into the image. It is a throwaway credential for a
  cluster that is reachable only from your machine.

## Selectable Local Cases

List the cases supported by the local scheduler.

```bash
just dev-cluster-cases
```

Run one case at a time. This example submits work to test the checkpoint
and resume cycle.

```bash
just dev-cluster-case preemption
```

Replace `preemption` with the case you want to exercise.

| Case | What it checks |
| --- | --- |
| `preemption` | Signal, checkpoint, requeue and resume driven by `scontrol requeue` |
| `partition-preemption` | Slurm preempts `scavenger` work for a higher-priority partition |
| `node-failure` | A compute node fails under a running job and returns |
| `fs-probes` | Active shared-filesystem probe |
| `remote-reads` | Remote reads over SSH to the local login node |

These developer cases run outside CI. The cluster stays up by default.
Set `DEVCLUSTER_E2E_DOWN=1` to remove it and its volumes after one case. Failed runs
retain diagnostics under `.tmp/devcluster-cases/` while successful runs clean
their temporary state.

## Automated Check

This maintainer suite runs jobs on the local scheduler, then removes the
cluster and its volumes.

```bash
DEVCLUSTER_E2E_DOWN=1 scripts/devcluster_e2e.sh
```

The script boots the cluster, runs every spec under `dev-cluster/specs`, asserts
that each spec has an explicit expected outcome, and verifies scheduler-backed
commands such as `status`, `ps`, and `logs` where applicable. Dedicated blocks
cover multi-node placement, a telemetry gap while one node stops answering, the
simulated GPUs, the site policy with its cluster profile, and a publish-safe
bundle of a run that is verified and replayed offline. CI runs the same harness
as a separate `Dev Cluster E2E` job with a cached image build, and the release
workflow does not publish unless it passes.

### Remote and OTP Harnesses

The login node is also reachable over SSH (`sshd` + `rsync`, host port `2222`).
Test remote submission to this local cluster with the first harness.

```bash
just dev-cluster-remote-e2e
```

The second harness changes login-node authentication and submits a job to
test one-time passwords.

```bash
just dev-cluster-otp-e2e
```

- **Remote submit** (`devcluster_remote_e2e.sh`) drives `hpc-compose up --remote`
  from the host and proves the thin remote-submit path: the project is staged
  over `rsync`, a real `sbatch` runs on the login node and tracks to `COMPLETED`, and
  `up --remote --dry-run` remains a local static preview with no second stage or
  submission. It injects a throwaway per-run SSH key, so no credentials are
  baked into the image.
- **One OTP per session** (`devcluster_otp_e2e.sh`) flips the login node into an
  OTP/2FA-requiring sshd, then runs a multi-command laptop session
  (`up --remote`, remote `status`/`stats`/`logs`/`diff`/`pull`/`jobs list`
  follow-ups, and remote cleanup)
  and asserts it authenticates **exactly once** — the SSH ControlMaster
  multiplexing hpc-compose relies on so a real login node prompts only on the
  first connection.

Both harnesses log in as `researcher@localhost` (root cannot log in) and
route the ControlMaster socket through a per-run temp dir (nothing is written to
your `~/.ssh`). The host SSH port is configurable with `DEVCLUSTER_SSH_PORT`
(default `2222`) if `2222` is already in use.

## Scope

Validated locally:

- `sbatch` submission against a real controller
- service ordering and readiness gates
- multi-service composition inside one allocation
- services placed on different nodes of one allocation, reaching each other over the cluster network
- CPU telemetry from every node of the allocation, and an honest record when a node stops answering
- terminal accounting through `sacct`
- scheduler-facing observability for tracked runs
- expected failure propagation for negative smoke specs
- `sbatch --array` fan-out with per-task accounting and `status --array`
- the `restart_on_failure` supervisor draining to COMPLETED through real restarts
- `cancel` driving a running job to the CANCELLED terminal state while preserving tracked metadata/logs, and `down` performing tracked-state teardown
- artifact teardown collection resolved by `pull`/`artifacts` against a real manifest
- scheduler inter-job dependencies (`dependency` holds a consumer until the producer ends)
- `failure_policy: ignore` and `depends_on: service_completed_successfully` ordering
- tracked-state readers over a real run (`debug`, `jobs`, `clean`)
- the host-backend resume dir resolving to a real on-node path
- `alloc` + `run` reusing one allocation via `srun`
- cluster-profile warnings, drift detection, and the hints added to `sbatch` rejections for a wrong partition, account, or QOS
- `debug` diagnoses for jobs that stay pending or end by walltime or deadline
- GPU scheduling and the GPU telemetry pipeline, against simulated devices
- preemption: USR1 checkpoint, requeue, resumed attempt, and history
- active shared-filesystem visibility, atomic rename, and headroom probes
- remote `status`, `stats`, `logs`, and `pull` over one staged run
- `jobs export`, `jobs export --verify`, and offline replay of the exported bundle

Still validate on the real cluster:

- Pyxis/Enroot, Apptainer, or Singularity runtime behavior
- GPU execution and real GPU measurements
- CPU, memory, and device limits enforced through cgroups
- site-specific modules, filesystems, and the policy of your own site
- high-speed interconnects and MPI launch across nodes
- allocations larger than two nodes

## Related Docs

- [Quickstart](quickstart.md)
- [Develop and Smoke-Test Locally](development-workflow.md)
- [Onboard a Cluster Site](cluster-profiles.md)
- [Operate a Real Cluster Run](runbook.md)
- [Troubleshoot a Failed Run](troubleshooting.md)
