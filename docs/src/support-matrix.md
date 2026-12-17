# Supported platforms

Check this page to see what `hpc-compose` can do on your laptop and what your Slurm cluster needs in order to run jobs.

## Can I use `hpc-compose` on my machine?

| Machine | What works | Recommended workflow |
| --- | --- | --- |
| **Linux Slurm cluster** (`x86_64` or `arm64`) | Full CLI and cluster execution | Install on the login node and run `plan`, `preflight`, `up`, `watch`, and `stats` directly. |
| **Linux workstation** (`x86_64` or `arm64`) | Authoring, remote submission, and local mode | Preview offline, [submit remotely](remote-submission.md) to a Slurm cluster, or run containers locally with `up --local` (Pyxis/Enroot or Apptainer). |
| **macOS laptop** (`arm64` or `x86_64`) | Authoring and remote submission | Write, validate, lint, and preview specs offline, and [submit remotely](remote-submission.md) to a Linux Slurm login node with `--remote`. Local Slurm/Enroot execution is not supported on macOS. |
| **Windows laptop** (`x86_64`) | Preview/inspection via release ZIP, or full workflow via WSL2/SSH | Use **WSL2** (Ubuntu) or SSH into your Linux login node to follow the guides. Native Windows execution is release-built only (not officially supported for Slurm runtime workflows). |

## What your Linux cluster needs

To submit and run real jobs on a Linux Slurm login node, your cluster needs three things:

1. **Slurm client commands** (`sbatch`, `srun`, `squeue`, `sacct`) on the login node.
2. **One supported runtime** (see [Choose a runtime](runtime-backends.md)):
   - Pyxis (`srun --container-image`) plus Enroot on the login node (default), **or**
   - Apptainer or Singularity on login and compute nodes, **or**
   - Preinstalled host software / `module load` / Spack (`runtime.backend: host`, no containers needed).
3. **Shared storage** visible from both login and compute nodes for `slurm.cache_dir` (when using containers) and mounted data paths.

Quick check on your login node:

```bash
uname -m
srun --version
hpc-compose doctor
```

## GPU and MPI support

| Hardware / feature | Support status | Notes |
| --- | --- | --- |
| **NVIDIA GPUs** (standard and [MIG](glossary.md#mig) slices) | Officially supported | Request with `slurm.gpus`, `slurm.gpus_per_node`, `slurm.gpus_per_task`, or `slurm.gres`. Live metrics use `nvidia-smi`. On Slurm `26.05+`, per-service cgroup GPU attribution needs `CgroupJobIdPaths=yes` in `cgroup.conf` (otherwise attribution safely stays empty). |
| **AMD ROCm GPUs** | Officially supported | Hardware detection (`host.json`), `doctor`, `preflight`, and runtime metrics support `amd-smi` with `rocm-smi` fallback. |
| **MPI** (`srun --mpi`, OpenMPI, MPICH, Intel MPI) | Officially supported | Configured via `slurm.mpi`; verify your site's MPI and network fabric with `hpc-compose doctor mpi-smoke --submit` and `hpc-compose doctor fabric-smoke --submit`. |

## Windows status

Windows `x86_64` archives are published so users can inspect the CLI or run offline authoring commands, but Windows is **release-built only**:

- Slurm and container runtime workflows are not supported natively on Windows.
- For daily work from a Windows laptop, use **WSL2** with Linux `hpc-compose` (and `--remote` over SSH) or SSH directly into your cluster login node.

---

## CI and testing coverage

This section documents what automated CI checks exercise on every change versus what is verified on real clusters.

| Level | Meaning |
| --- | --- |
| **Officially supported** | Maintained target for user-facing workflows and issue triage |
| **CI-tested** | Exercised in the repository's automated checks today |
| **Release-built** | Prebuilt archive is published, without implying full runtime support |

| Platform | Automated CI checks | Release archive |
| --- | --- | --- |
| Ubuntu 24.04 `x86_64` | Formatting, clippy, unit/integration fake-tool tests, docs build, link/accessibility checks, installer smoke tests, coverage, and the three-node local Slurm dev-cluster suites (real Slurm 25.11, `runtime.backend: host` only, simulated GPUs, no container backend or MPI) | Published |
| Ubuntu 24.04 `arm64` | Native arm64 authoring-focused tests plus validate, render, and schema smoke tests | Published |
| macOS `arm64` | Authoring-focused tests, validate/render/schema smoke tests, installer smoke tests, and Homebrew smoke tests | Published |
| macOS `x86_64` | Authoring-focused tests, validate/render/schema smoke tests, and Homebrew smoke tests | Published |
| Windows `x86_64` | `cargo check` compile check (`--lib --bin hpc-compose`); no runtime tests | Published (not runtime-supported) |

### Linux arm64 evidence limits

Linux arm64 is officially supported: a native `linux-arm64-authoring` CI job runs on `ubuntu-24.04-arm`, and the release workflow builds a Linux arm64 archive. Runtime behavior is exercised through the portable fake-tool suites used across the project. There is currently **no real arm64 Slurm/backend end-to-end CI lane**; the local Slurm dev-cluster lane runs on Linux x86_64.

Container backends (Pyxis/Enroot, Apptainer, Singularity), real NVIDIA/AMD GPUs (including MIG enumeration, `[N/A]` memory tolerance, and physical-board power deduplication), and MPI fabrics are verified on real clusters rather than GitHub-hosted runners.

## Related Docs

- [Install the CLI](installation.md)
- [Your first cluster job](quickstart.md)
- [Choose a runtime](runtime-backends.md)
- [Submit remotely](remote-submission.md)
- [Submit a job](runbook.md)
