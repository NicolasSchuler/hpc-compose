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

From the repository root:

```bash
scripts/devcluster.sh up
scripts/devcluster.sh sinfo
scripts/devcluster.sh run dev-cluster/specs/hello.yaml
hpc-compose test --submit --dev-cluster -f dev-cluster/specs/_extra/test-pass.yaml
scripts/devcluster.sh down
```

`up` builds the image on first use, starts the three containers, and returns
once both compute nodes are idle. `down` removes the containers and their
volumes.

To smoke-test another project tree with the same cluster:

```bash
scripts/devcluster.sh up --project /path/to/project
scripts/devcluster.sh run compose.yaml
hpc-compose test --submit --dev-cluster -f compose.smoke.yaml
scripts/devcluster.sh down
```

`test --submit --dev-cluster` is a source-checkout convenience wrapper: it starts
the checked-in dev cluster with the current project mounted at `/workspace`, then
runs `hpc-compose test --submit` on the login node. It is useful on macOS for
a real local `sbatch` smoke test, but it does not make macOS a real runtime
execution host.

Specs run in the dev cluster should use `runtime.backend: host`. That keeps the
local loop tractable and avoids nesting Pyxis/Enroot or Apptainer inside
Docker/Podman. If your production spec uses a container backend, keep a small
host-backend smoke variant for local scheduler validation and revalidate the
container runtime on the real cluster.

## A Short Tour

Each step shows something a single-node toy scheduler cannot. The cluster stays
up between steps.

Two services on two nodes. The client reaches the server by node hostname, and
`stats` reports CPU use for both nodes:

```bash
scripts/devcluster.sh run dev-cluster/specs/multi-node.yaml
scripts/devcluster.sh exec hpc-compose stats -f dev-cluster/specs/multi-node.yaml
```

A job on the `gpu` partition that asks for both simulated GPUs and uses one.
The summary reports the idle GPU time of the over-requested device:

```bash
scripts/devcluster.sh run dev-cluster/specs/simulated-gpu.yaml
scripts/devcluster.sh exec hpc-compose stats -f dev-cluster/specs/simulated-gpu.yaml --summary
```

Site policy. Write the cluster profile next to the policy specs, then let
`validate` compare a request against it before anything is submitted; the
overlay asks for thirty minutes in a partition that allows five:

```bash
scripts/devcluster.sh exec hpc-compose doctor cluster-report \
  --out dev-cluster/specs/_policy/.hpc-compose/cluster.toml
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

**None of the numbers is a measurement.** A simulated GPU reports constants,
and it reads as busy only while a live process claims it:

```bash
echo "<gpu index> [<memory MiB> [<utilization %>]]" > /run/simgpu/claims/$$
```

(Defaults are `4096` MiB and `90` % when omitted.)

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

Use the opt-in case runner when changing scheduler behavior that the ordinary
fake-tool tests cannot prove:

```bash
just dev-cluster-cases
just dev-cluster-case preemption
just dev-cluster-case partition-preemption
just dev-cluster-case node-failure
just dev-cluster-case fs-probes
just dev-cluster-case remote-reads
```

These cases are local developer tools and are not part of CI. They cover a
signal/checkpoint/requeue/resume cycle driven by `scontrol requeue`, the same
cycle driven by Slurm itself when a job in a higher-priority partition preempts
`scavenger` work, a compute node that fails under a running job and returns,
the active shared-filesystem probe, and remote read commands over the SSH
login-node stand-in. The cluster stays up by default so consecutive cases reuse
it; set `DEVCLUSTER_E2E_DOWN=1` to tear it down after one case. Failed runs
retain diagnostics under `.tmp/devcluster-cases/` while successful runs clean
their temporary state.

## Automated Check

Maintainers can run the checked-in real-scheduler suite with:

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

The login node is also reachable over SSH (`sshd` + `rsync`, host port `2222`),
so two further harnesses exercise the laptop thin client:

```bash
just dev-cluster-remote-e2e   # scripts/devcluster_remote_e2e.sh
just dev-cluster-otp-e2e      # scripts/devcluster_otp_e2e.sh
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
- scheduler inter-job dependencies (`after_job` holds a consumer until the producer ends)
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
