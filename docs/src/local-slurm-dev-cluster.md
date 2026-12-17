# Local Slurm cluster

The local Slurm dev cluster is source-checkout tooling for trying `hpc-compose`
against a real throwaway Slurm scheduler on your own machine (Linux or macOS).
It runs three unprivileged Docker containers from one image (Ubuntu 26.04 with
Slurm 25.11): a `login` node (`slurmctld`, `slurmdbd`, MariaDB, `sshd`, and
`hpc-compose`) plus two compute nodes (`node1` and `node2`).

> **Two important limits up front:**
>
> 1. **Host runtime only (`runtime.backend: host`):** Container backends (Pyxis/Enroot, Apptainer, Singularity) do not run nested inside the dev cluster — use `runtime.backend: host` for local scheduler smoke tests and test your container backend on the real cluster.
> 2. **Requires rootful Docker (and a source checkout):** Release archives do not include the `dev-cluster/` scripts. Rootless Podman and rootless Docker cannot map the non-root cluster user onto `/workspace`; Docker Desktop / rootful Docker is the tested setup.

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

- A source checkout of this repository (release archives install only the CLI and man pages).
- Rootful **Docker** with `docker compose` (or standalone `docker-compose`). Set `DEVCLUSTER_ENGINE=docker` if multiple container engines are installed.
- Optional: [`just`](https://github.com/casey/just) if you want to run the maintainer test recipes (`just dev-cluster-*`).
- No privileged containers and no added Linux capabilities.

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

To use your own project in place of this repository, finish any running jobs,
then mount your project directory at `/workspace` from the `hpc-compose` checkout
(replace `/path/to/your/project` with your folder):

```bash
scripts/devcluster.sh up --project /path/to/your/project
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

Inspect idle GPU time on the unused simulated device in the summary:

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

## Automated suites for contributors

If you are contributing to `hpc-compose`, the repository ships end-to-end dev-cluster test suites (`just dev-cluster-e2e`, `just dev-cluster-remote-e2e`, `just dev-cluster-otp-e2e`, and selectable local cases via `just dev-cluster-cases` / `just dev-cluster-case <name>`). See [`dev-cluster/README.md`](https://github.com/NicolasSchuler/hpc-compose/blob/main/dev-cluster/README.md) for the complete contributor harness reference and scope list.

## What to still verify on your real cluster

- Pyxis/Enroot, Apptainer, or Singularity container runtime behavior
- Real GPU execution, utilization, MIG devices, and AMD ROCm GPUs
- CPU, memory, and device limits enforced through cgroups
- Site-specific modules, shared filesystems, and cluster policies
- High-speed interconnects and multi-node MPI launches

## Related Docs

- [Your first cluster job](quickstart.md)
- [Develop locally](development-workflow.md)
- [Cluster guides](cluster-profiles.md)
- [Submit a job](runbook.md)
- [Troubleshoot a run](troubleshooting.md)
