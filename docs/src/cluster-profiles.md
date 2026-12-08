# Onboard a Cluster Site

Cluster profiles let `validate` and `preflight` compare a spec against
site-specific Slurm, runtime, MPI, storage, and policy hints. They are advisory
snapshots, not provisioning or authorization records.

For HAICORE-specific resource, workspace, and container notes, see [HAICORE Guide](haicore-guide.md).

Generate a best-effort profile on the target login node:

```bash
hpc-compose doctor cluster-report
```

This writes `.hpc-compose/cluster.toml` by default. Use `--out -` to print TOML instead.

## What Gets Discovered

The profile generator uses available local tools and environment hints:

- `sinfo`, `scontrol`, and `srun --mpi=list`
- selected runtime binaries
- shared-path environment hints
- loaded MPI stack hints from `PATH`, `MPI_HOME`, `MPI_DIR`, `I_MPI_ROOT`, `EBROOTOPENMPI`, and `EBROOTMPICH`
- editable distributed defaults such as rendezvous port and `[distributed.env]`

It does not run `module avail`. Module-only MPI installations can be added manually to the generated `mpi_installations` list with `manual = true` so subsequent profile refreshes preserve them and drift checks skip them.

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

Policy sections warn and suggest snippets. They do not silently add modules, bind mounts, environment variables, or SBATCH directives to user specs.

## Drift Checks and Multi-Cluster Profiles

After maintenance windows or Slurm upgrades, compare the live cluster against the checked-in profile without mutating files:

```bash
hpc-compose doctor cluster-report --diff
hpc-compose doctor cluster-report --check --against .hpc-compose/haicore.toml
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

Pass `--profile <name>` to bind that cluster's capability profile and remote staging settings, or run `hpc-compose jobs list --all-profiles` to inspect tracked jobs across every configured remote profile with explicit `ok` / `unreachable` / `version_skew` status.

## Policy, Provisioning, and In-Allocation Setup

Keep these boundaries separate:

| Layer | What it does | What it does not do |
| --- | --- | --- |
| `.hpc-compose/cluster.toml` | Gives validation/preflight advisory facts and site hints | Grant account/QOS access, allocate storage, or alter the spec |
| `hpc-compose workspace status/allocate/extend/release` | Drives a configured site's shipped `ws_*` lifecycle and records observed path/expiry | Create cache/checkpoint/artifact subdirectories or move durable data before release |
| `x-slurm.setup` | Runs explicit module/environment commands inside the started allocation | Repair missing submission-host paths or provision resources before `sbatch` |

`hpc-compose up` and `up --remote` deliberately do not provision accounts,
partitions, reservations, workspaces, or host directories. Remote mode stages
the repository; it does not create the cluster resources referenced by that
repository. Allocate/locate the workspace, create every host path, and verify
its lifetime before submission. See [Repo staging vs cluster workspace
provisioning](files-and-directories.md#repo-staging-vs-cluster-workspace-provisioning)
and [Manage Cluster Workspaces](workspaces.md).

## MPI Smoke Probe

For MPI services, render a small rank-count probe against the service's real runtime path:

```bash
hpc-compose doctor mpi-smoke -f compose.yaml --service trainer --script-out mpi-smoke.sbatch
```

Submit it only when you intentionally want to consume a Slurm allocation:

```bash
hpc-compose doctor mpi-smoke -f compose.yaml --service trainer --submit
```

The smoke plan keeps allocation and MPI launch settings but strips application workflow blocks such as setup, scratch staging, resume metadata, artifacts, and burst-buffer directives.

## Fabric Smoke Probe

For distributed GPU or fabric-sensitive services, render a broader smoke probe:

```bash
hpc-compose doctor fabric-smoke -f compose.yaml --service trainer --checks auto --script-out fabric-smoke.sbatch
```

`--checks auto` always includes the MPI rank probe, adds NCCL when the selected service requests GPU resources, and collects UCX, OFI, and InfiniBand diagnostics when the corresponding tools are available. Pass an explicit list such as `--checks mpi,nccl` when a missing tool should fail the probe instead of being reported as skipped; the accepted tokens are `mpi`, `nccl`, `ucx`, and `ofi` (InfiniBand link health is collected as part of `auto` diagnostics, not as a separate token).

## Try It Without a Site

The [Local Slurm Dev Cluster](local-slurm-dev-cluster.md) has partitions with
different nodes and time limits, an account, and QOS limits. From a source
checkout, `dev-cluster/cluster-profile.toml` is the profile generated from that
cluster, and `dev-cluster/specs/_policy/` holds a request that fits it plus
overlays that each break one rule. Use them to see profile warnings, drift
checks, and the scheduler's own answer side by side before you onboard a real
site.

## Related Docs

- [HAICORE@KIT Guide](haicore-guide.md)
- [Local Slurm Dev Cluster](local-slurm-dev-cluster.md)
- [Operate a Real Cluster Run](runbook.md)
- [Troubleshoot a Failed Run](troubleshooting.md)
- [Runtime Backends](runtime-backends.md)
- [Spec Reference](spec-reference.md#servicesnamex-slurmmpi)
