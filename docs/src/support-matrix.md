# Support Matrix

This page separates what `hpc-compose` can build, what CI currently exercises, and what is officially supported for real workflows.

## Support levels

| Level | Meaning |
| --- | --- |
| Officially supported | Maintained target for user-facing workflows and issue triage |
| CI-tested | Exercised in the repository's automated checks today |
| Release-built | Prebuilt archive is published, but that is not a promise of full runtime support |

## Officially supported

| Platform | Scope | Notes |
| --- | --- | --- |
| Linux `x86_64` | Full CLI and runtime workflows | Requires Slurm client tools plus at least one supported runtime backend: Pyxis/Enroot, Apptainer, Singularity, or host software modules |
| Linux `arm64` | Full CLI and runtime workflows | Same cluster requirements as Linux `x86_64` |
| macOS `x86_64` | Authoring and local non-runtime commands | Suitable for project-local authoring flows such as `context`, `plan`, `validate`, `lint`, `inspect`, `render`, and `completions` (plus `--remote` thin-client workflows against a Linux Slurm login node); not for local Slurm/Enroot runtime execution |
| macOS `arm64` | Authoring and local non-runtime commands | Same scope as macOS `x86_64` |

## CI-tested

| Platform | What is tested today |
| --- | --- |
| Ubuntu 24.04 `x86_64` | formatting, clippy, unit/integration fake-tool tests, docs build, link/accessibility checks, installer smoke tests, coverage, and the three-node local Slurm dev-cluster suites (real Slurm 25.11, `runtime.backend: host` only, simulated GPUs, no container backend or MPI) |
| Ubuntu 24.04 `arm64` | native arm64 authoring-focused tests plus validate, render, and schema command smoke tests |
| macOS `arm64` | authoring-focused tests, validate/render/schema smoke tests, installer smoke tests, and Homebrew smoke tests |
| macOS `x86_64` | authoring-focused tests, validate/render/schema smoke tests, and Homebrew smoke tests |
| Windows `x86_64` | `cargo check` compile check (`--lib --bin hpc-compose`); no runtime tests |

## GPU and MPI support

| Capability | Support level | Notes |
| --- | --- | --- |
| NVIDIA GPUs (standard & MIG) | Officially supported (fake-tool + simulated-GPU CI) | Scheduling via `gpus`/`gpus_per_node`/`gpus_per_task`/`gres`, telemetry via `nvidia-smi` (including MIG enumeration, `[N/A]` memory tolerance, and physical-board power deduplication; per-process MIG attribution is out of scope). On Slurm `26.05+`, per-service cgroup GPU attribution requires `CgroupJobIdPaths=yes` in `cgroup.conf` (otherwise attribution safely stays `null`). |
| AMD ROCm GPUs | Officially supported (fake-tool CI) | Host facts (`host.json`), `doctor`, `preflight`, and the runtime GPU collector support `amd-smi` with `rocm-smi` fallback into the same normalized `gpu.jsonl` schema. |
| MPI (`srun --mpi`, OpenMPI / MPICH / Intel MPI) | Officially supported (fake-tool CI; no real multi-node MPI CI lane) | `x-slurm.mpi` validates launch settings, host-MPI bind paths, and expected ranks; verify on the target cluster with `doctor mpi-smoke --submit` and `doctor fabric-smoke --submit`. |

### Linux arm64 evidence limits

Linux arm64 remains officially supported and has two concrete distribution
signals: a native `linux-arm64-authoring` CI job runs on `ubuntu-24.04-arm`, and
the release workflow builds a Linux arm64 archive. Runtime behavior is
principally exercised through the portable fake-tool suites used across the
project. There is currently **no real arm64 Slurm/backend end-to-end CI lane**;
the local Slurm dev-cluster lane runs on Linux x86_64. Do not cite
the authoring job or release archive as evidence of real arm64 cluster runtime
coverage.

Current CI validates fake-tool runtime paths plus real-Slurm `host`-backend
dev-cluster workflows (with simulated GPUs, no container backend or MPI) on
Ubuntu x86_64, authoring-focused behavior on Linux arm64, authoring/distribution
behavior on macOS, and compilation on Windows. Container backends
(Pyxis/Enroot, Apptainer, Singularity), real hardware GPUs, and MPI fabrics are
verified on real clusters rather than GitHub-hosted runners.

## Release-built

| Platform | Status |
| --- | --- |
| Linux `x86_64` | Release archive published |
| Linux `arm64` | Release archive published |
| macOS `x86_64` | Release archive published |
| macOS `arm64` | Release archive published |
| Windows `x86_64` | Release archive published, but runtime workflows are not officially supported |

## Windows status

Windows archives are published so users can inspect the CLI surface or experiment with non-runtime commands, but Windows is currently **release-built only**:

- Slurm plus HPC runtime workflows are not an officially supported Windows target.
- Issues that are specific to Windows runtime execution may be closed as out of scope until the support policy changes.

## Cluster assumptions for full support

For full runtime support on Linux, the target environment should provide:

- `sbatch`, `srun`, and related Slurm client tools on the submission host
- one supported runtime path:
  - Pyxis container support in `srun` plus Enroot on the submission host,
  - Apptainer on the submission host and compute nodes,
  - Singularity on the submission host and compute nodes,
  - or module/vendor software available on the host runtime path
- shared storage for the resolved cache directory

Use [Runtime Backends](runtime-backends.md), [Runbook](runbook.md), and [Execution Model](execution-model.md) before adapting a real workload to a cluster.

## Related Docs

- [Installation](installation.md)
- [Quickstart](quickstart.md)
- [Why hpc-compose](why-hpc-compose.md)
- [Runtime Backends](runtime-backends.md)
- [Runbook](runbook.md)
