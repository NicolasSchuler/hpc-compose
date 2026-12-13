# Onboard a Cluster Site

Cluster profiles let `validate` and `preflight` compare a spec against
site-specific Slurm, runtime, MPI, storage, and policy hints. They are advisory
snapshots, not provisioning or authorization records.

For HAICORE-specific resource, workspace, and container notes, see [HAICORE Guide](haicore-guide.md).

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

- `sinfo`, `scontrol`, and `srun --mpi=list`
- selected runtime binaries
- shared-path environment hints
- loaded MPI stack hints from `PATH`, `MPI_HOME`, `MPI_DIR`, `I_MPI_ROOT`, `EBROOTOPENMPI`, and `EBROOTMPICH`

`[distributed]` is **not** auto-discovered; it is a hand-maintained section whose defaults (`rdzv_port`, `rdzv_port_base`, `rdzv_port_span`, and `[distributed.env]`) are injected into multi-node distributed services.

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

Newly generated profiles omit empty table arrays (`filesystems`, `mpi_installations`, `software.modules`). If you are editing an older profile that still contains `filesystems = []`, `mpi_installations = []`, or `modules = []`, delete the `= []` line before appending `[[filesystems]]`, `[[mpi_installations]]`, or `[[software.modules]]` — TOML rejects defining the same key twice. Note also that `doctor cluster-report` refreshes rewrite the file through `toml::to_string_pretty`, so inline `#` comments are not preserved.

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

The `--diff`, `--check` and `--remote` options here require `main`.
On 0.2.4, run `hpc-compose doctor cluster-report --out -` on the login
node and compare the printed TOML to your saved file.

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

Pass `--profile <name>` to bind that cluster's capability profile and remote staging settings — make sure each referenced `cluster_profile` file (such as `.hpc-compose/haicore.toml` and `.hpc-compose/juwels.toml`) exists before running spec commands under that profile (for example with `hpc-compose --profile juwels doctor cluster-report --remote`). Run `hpc-compose jobs list --all-profiles` to inspect tracked jobs across every configured remote profile with explicit `ok` / `unreachable` / `version_skew` status. Note that `doctor cluster-report --remote` runs on the login node directly (without a staged checkout), requires a matching `hpc-compose` binary on that host, and does not accept `--remote-install`.

## Policy, Provisioning, and In-Allocation Setup

Keep these boundaries separate:

| Layer | What it does | What it does not do |
| --- | --- | --- |
| `.hpc-compose/cluster.toml` | Gives validation/preflight advisory facts and site hints | Grant account/QOS access, allocate storage, or alter the spec |
| `hpc-compose workspace status/allocate/extend/release` | Drives a configured site's shipped `ws_*` lifecycle and records observed path/expiry | Create cache/checkpoint/artifact subdirectories or move durable data before release |
| `x-env` (`modules`, `spack`, `env`) | Declaratively loads site modules / Spack views inside the allocation and validates module availability in `preflight` | Provision missing software stacks or install packages |
| `x-slurm.setup` | Runs explicit shell setup commands inside the started allocation | Repair missing submission-host paths or provision resources before `sbatch` |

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

- [HAICORE@KIT Guide](haicore-guide.md)
- [Local Slurm Dev Cluster](local-slurm-dev-cluster.md)
- [Operate a Real Cluster Run](runbook.md)
- [Troubleshoot a Failed Run](troubleshooting.md)
- [Runtime Backends](runtime-backends.md)
- [Spec Reference](spec-reference.md#servicesnamex-slurmmpi)
