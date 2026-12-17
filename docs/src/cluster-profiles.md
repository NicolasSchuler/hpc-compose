# Cluster guides and site onboarding

A **cluster profile** (`.hpc-compose/cluster.toml`) records what a Slurm cluster supports — partitions, GPU types, container runtimes, MPI stacks, and optional site policies — so `validate` and `preflight` can warn you early when a job does not fit the site. Cluster profiles are advisory snapshots; they never provision storage or modify your `compose.yaml`.

- **Available site guides:** [HAICORE at KIT](haicore-guide.md) (see `docs/site-guides/` in the repository to contribute a verified guide for another cluster).
- **Onboarding your own cluster:** Generate a profile on your login node below.

On the target login node, inspect the detected profile first. This queries
local tools and prints TOML without replacing a saved profile.

```bash
hpc-compose doctor cluster-report --out -
```

When ready, write or refresh the profile. The default destination is
`.hpc-compose/cluster.toml`. If a selected settings profile defines
`cluster_profile`, the command writes to that path.

```bash
hpc-compose doctor cluster-report
```

## What Gets Discovered

The profile generator uses available local tools and environment hints:

- Slurm partitions, limits, and MPI types (`sinfo`, `scontrol`, `srun --mpi=list`)
- Available container runtimes (Pyxis/Enroot, Apptainer, Singularity)
- Shared-storage environment hints
- Loaded MPI stacks from `PATH` and standard site variables (`MPI_HOME`, `MPI_DIR`, `I_MPI_ROOT`, EasyBuild `EBROOTOPENMPI`/`EBROOTMPICH`)

`[distributed]` is **not** auto-discovered; maintain it by hand when you want default rendezvous ports (`rdzv_port`, `rdzv_port_base`, `rdzv_port_span`) or distributed environment variables (`[distributed.env]`, such as `NCCL_DEBUG`) injected into multi-node services.

It does not run `module avail`. Module-only MPI installations can be added manually as `[[mpi_installations]]` entries with `manual = true` so subsequent profile refreshes preserve them and drift checks skip them.

## Site Policy Packs

Support teams can edit optional sections such as:

- `[site]`
- `[[software.modules]]`
- `[[filesystems]]`
- `[gpu]`
- `[network]`
- `[containers]`
- `[slurm.defaults]`
- `[slurm.required]`

Newly generated profiles omit empty table arrays (`filesystems`, `mpi_installations`, `software.modules`). If you are editing an older profile that still contains `filesystems = []`, `mpi_installations = []`, or `modules = []`, delete the `= []` line before appending `[[filesystems]]`, `[[mpi_installations]]`, or `[[software.modules]]` — TOML rejects defining the same key twice. Note that regenerating a profile rewrites the TOML cleanly and does not preserve inline `#` comments.

Example hand-maintained policy additions:

```toml
[distributed]
rdzv_port_base = 29500
rdzv_port_span = 1000

[distributed.env]
NCCL_DEBUG = "WARN"

[[filesystems]]
path = "/pfs/work7/workspace/scratch"
kind = "lustre"
description = "Shared scratch workspace visible on login and compute nodes"

[[software.modules]]
name = "compiler/gnu/12.1"

[containers]
approved_backends = ["pyxis", "apptainer"]

[slurm.defaults]
partition = "normal"

[slurm.required]
account = "my-project"
```

During `preflight`, `[containers].approved_backends`, `[slurm.defaults]`, and `[slurm.required]` emit advisory warnings when a spec disagrees (`validate` checks capability facts only, not policy packs; `[site]`, `[[software.modules]]`, `[[filesystems]]`, `[gpu]`, and `[network]` are recorded advisory facts). Policy sections never silently add modules, bind mounts, environment variables, or `#SBATCH` directives to user specs.

## Drift Checks and Multi-Cluster Profiles

After maintenance or a Slurm upgrade, compare the current login node with
the saved profile. This checks live capabilities without rewriting the profile.

```bash
hpc-compose doctor cluster-report --diff
```

For a check against a specific saved file, use `--check`.

```bash
hpc-compose doctor cluster-report --check --against .hpc-compose/haicore.toml
```

From a laptop, this alternative opens an SSH connection to the login host
in the `haicore` profile.

```bash
hpc-compose doctor cluster-report --remote --profile haicore --diff
```

- `--diff` prints capability changes (`slurm_version`, runtimes, partitions, MPI types/installations, GPU models, QOS) while ignoring volatile fields (`generated_at_unix`, partition drain/idle state, shared cache paths) unless `--include-volatile` is passed.
- `--check` exits non-zero when capability drift is detected, making it suitable for scheduled CI or pre-campaign checks.
- Re-running `hpc-compose doctor cluster-report` against an existing profile preserves all human-maintained policy sections (`[site]`, `[distributed]`, `[[software.modules]]`, `[[filesystems]]`, `[gpu]`, `[network]`, `[containers]`, `[slurm]`) by default; pass `--replace-policy` only when you intentionally want to discard hand-edited policy blocks.

When working across multiple HPC clusters from one repository, configure named profiles in `.hpc-compose/settings.toml` with per-profile `login_host`, `remote_dir`, `ssh_opts`, and `cluster_profile`:

```toml
version = 1

[profiles.haicore]
login_host = "haicore"
remote_dir = "/pfs/work7/workspace/scratch/user-stage"
ssh_opts = ["-o", "ServerAliveInterval=30"]
cluster_profile = ".hpc-compose/haicore.toml"

[profiles.juwels]
login_host = "juwels"
cluster_profile = ".hpc-compose/juwels.toml"
```

- Pass `--profile <name>` to select that cluster's profile and remote settings.
- Create each referenced `cluster_profile` file before running spec commands under that profile (for example `hpc-compose --profile juwels doctor cluster-report --remote`).
- Run `hpc-compose jobs list --all-profiles` to inspect tracked jobs across every configured cluster (`ok`, `unreachable`, or `version_skew`).
- Note that `doctor cluster-report --remote` runs directly on the login node (without staging the repository), requires a matching `hpc-compose` binary there, and does not accept `--remote-install`.

## Policy, Provisioning, and In-Allocation Setup

Keep these boundaries separate:

| Layer | What it does | What it does not do |
| --- | --- | --- |
| `.hpc-compose/cluster.toml` | Gives validation/preflight advisory facts and site hints | Grant account/QOS access, allocate storage, or alter the spec |
| `hpc-compose workspace status/allocate/extend/release` | Drives a configured site's shipped `ws_*` lifecycle and records observed path/expiry | Create cache/checkpoint/artifact subdirectories or move durable data before release |
| `modules`, `spack`, and `slurm.env` | Declaratively loads site modules / Spack views inside the allocation and validates module availability in `preflight` | Provision missing software stacks or install packages |
| `slurm.setup` | Runs explicit shell setup commands inside the started allocation | Repair missing submission-host paths or provision resources before `sbatch` |

`hpc-compose up` and `up --remote` deliberately do not provision accounts,
partitions, reservations, workspaces, or host directories. Remote mode stages
the repository; it does not create the cluster resources referenced by that
repository. Allocate/locate the workspace, create every host path, and verify
its lifetime before submission. See [Repo staging vs cluster workspace
provisioning](files-and-directories.md#repo-staging-vs-cluster-workspace-provisioning)
and [Manage Cluster Workspaces](workspaces.md).

## MPI Smoke Probe

Replace `trainer` with your MPI service. This writes a script to
`mpi-smoke.sbatch` without submitting it. Keep the script private as
it can contain resolved environment values.

```bash
hpc-compose doctor mpi-smoke -f compose.yaml --service trainer --script-out mpi-smoke.sbatch
```

Submit it only when you intentionally want to consume a Slurm allocation:

```bash
hpc-compose doctor mpi-smoke -f compose.yaml --service trainer --submit
```

The smoke plan keeps allocation and MPI launch settings but strips application workflow blocks such as setup, scratch staging, resume metadata, artifacts, and burst-buffer directives.

## Fabric Smoke Probe

For distributed GPU or fabric-sensitive services, preview a broader
probe. This writes `fabric-smoke.sbatch` without submitting it. Keep
the script private.

```bash
hpc-compose doctor fabric-smoke -f compose.yaml --service trainer --checks auto --script-out fabric-smoke.sbatch
```

`--checks auto` always includes the MPI rank probe, adds NCCL when the selected service requests GPU resources, and collects UCX, OFI, and InfiniBand diagnostics when the corresponding tools are available. Pass an explicit list such as `--checks mpi,nccl` when a missing tool should fail the probe instead of being reported as skipped; the accepted tokens are `mpi`, `nccl`, `ucx`, and `ofi` (InfiniBand link health is collected as part of `auto` diagnostics, not as a separate token).

## Try It Without a Site

The [Local Slurm Dev Cluster](local-slurm-dev-cluster.md) has partitions with
different nodes and time limits, an account, and QOS limits. From a source
checkout, `dev-cluster/cluster-profile.toml` is the profile generated from that
cluster, and `dev-cluster/specs/_policy/` holds a request that fits it plus
overlays exercising policy and scheduler checks (including rule-breaking
cases). Use them to see profile warnings, drift
checks, and the scheduler's own answer side by side before you onboard a real
site.

## Related Docs

- [HAICORE at KIT](haicore-guide.md)
- [Local Slurm cluster](local-slurm-dev-cluster.md)
- [Submit a job](runbook.md)
- [Troubleshoot a run](troubleshooting.md)
- [Choose a runtime](runtime-backends.md)
- [YAML fields: MPI](spec-reference.md#servicesnameslurmmpi)
