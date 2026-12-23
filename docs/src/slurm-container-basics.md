# Slurm and container basics

This page is for users who know shell scripts, Python jobs, or Docker images, but are new to Slurm and HPC container runtimes.

It is not a Slurm administration guide. The goal is to explain the vocabulary you will see in generated `hpc-compose` scripts and in cluster error messages.

## The short mental model

<a class="diagram-link" href="images/where-things-run-light.svg">
<picture class="diagram">
  <source media="(prefers-color-scheme: dark)" srcset="images/where-things-run-dark.svg">
  <img src="images/where-things-run-light.svg" width="960" height="416" alt="You run hpc-compose on the login node, where it checks the plan, prepares images and submits one Slurm job. The services run later on compute nodes inside that job. Shared storage is visible to the login node and the compute nodes; a laptop is optional and reaches the login node over SSH.">
</picture>
<small>Open full-size diagram</small>
</a>

You work on the login node. Your services run later, on compute nodes, inside one Slurm job. Anything both sides need, such as prepared images and job state, has to live on storage that both can see.

`hpc-compose` does not replace Slurm. It writes one inspectable Slurm batch script and uses Slurm to run the planned services inside one allocation. For the full spec-to-`sbatch`-to-`srun` pipeline, see [How it works](execution-model.md).

## Slurm terms in plain language

| Term | Meaning for `hpc-compose` users |
| --- | --- |
| Login node | The machine where you edit files, run `plan`, run `preflight`, and submit jobs. Do not run long compute work here. |
| Compute node | A worker machine where Slurm runs your job after it starts. |
| Partition | A named queue or resource pool. Sites often use partitions to separate CPU, GPU, debug, and large jobs. |
| Job | A submitted unit of work managed by Slurm. `hpc-compose up` submits one job. |
| Allocation | The nodes, CPUs, memory, GPUs, and wall time reserved for a job. |
| Batch script | A shell script submitted with `sbatch`. It contains `#SBATCH` directives and normal shell commands. |
| Job step | A launched process group inside the allocation. `hpc-compose` launches services as `srun` steps. |
| Task | Usually one process or rank. More `ntasks` means more processes, not more CPU threads per process. |
| `cpus_per_task` | CPU threads requested for each task. Common for multithreaded Python, C/C++ (OpenMP), or data-loader-heavy jobs. |
| `gres` | Slurm's generic resource request field, commonly used for GPUs (for example `gpu:1`). |

If you only remember one distinction: `sbatch` gets the allocation; `srun` starts work inside it.

## A minimal `sbatch` script

Save this example as `hello.sbatch`. It uses the site's default partition
and assumes Python is available on the compute node. If your site requires
an explicit partition or account, add the appropriate `#SBATCH` directives.

```bash
#!/usr/bin/env bash
#SBATCH --job-name=hello-slurm
#SBATCH --time=00:10:00
#SBATCH --cpus-per-task=2
#SBATCH --mem=4G

set -euo pipefail

hostname
python -c 'print("hello from a Slurm job")'
```

**Optional submission.** Run this from a Slurm login node only when you
intend to spend allocation time on the script. Skip it if you're trying
the hpc-compose version below.

```bash
sbatch hello.sbatch
```

`sbatch` returns a job id. The job may wait in the queue before it starts, and Slurm normally writes batch output to a file such as `slurm-<job-id>.out` unless the script or site policy sets another output path.

## Where `hpc-compose` fits

For the container version, save this as `compose.yaml`. It also uses the
site's default partition. Add `slurm.partition` and `slurm.account`
if your site requires them.

```yaml
name: hello-slurm

slurm:
  job_name: hello-slurm
  time: "00:10:00"
  cpus_per_task: 2
  mem: 4G

services:
  app:
    image: python:3.11-slim
    command: python -c "import socket; print('hello from', socket.gethostname())"
```

Check the plan and the generated time limit offline.

```bash
hpc-compose --offline plan -f compose.yaml --tree --quiet
hpc-compose --offline explain -f compose.yaml --field slurm.time
```

**Optional submission.** This submits a separate job and can consume
quota. First check [runtime support](runtime-backends.md) and configure
a [shared cache](cache-management.md) on the login node.

```bash
hpc-compose up -f compose.yaml
```

`up` runs preflight checks, prepares missing runtime artifacts, renders the batch script, calls `sbatch`, records tracked job metadata, and follows scheduler/log output.

## How YAML maps to Slurm

`hpc-compose` translates top-level and service `slurm` fields into `#SBATCH` directives and `srun` arguments. For the exact field-by-field mapping and the full list of commands, see [YAML fields](spec-reference.md) and [CLI commands](cli-reference.md). Prefer built-in YAML fields when they exist; use raw `submit_args` or `extra_srun_args` only for site-specific Slurm flags that `hpc-compose` does not model directly.

For a complete script preview, use a private terminal. The script can
contain [resolved secrets](secrets.md#secrets-at-rest).

```bash
hpc-compose --offline plan --show-script -f compose.yaml
```

If a job was submitted but failed before service logs appeared, inspect Slurm state and batch output through:

```bash
hpc-compose debug -f compose.yaml
```

## Pyxis and Enroot basics

Slurm itself is the scheduler. Container support depends on what the cluster installed. The default `runtime.backend: pyxis` path uses the [Pyxis](glossary.md#pyxis) Slurm plugin plus [Enroot](glossary.md#enroot) (a rootless container tool that needs no Docker daemon), and `hpc-compose` turns each service into a generated `srun --container-*` step.

For how to check whether your cluster has Pyxis, Apptainer, Singularity, or host-only software, see [Choose a runtime](runtime-backends.md).

## Why shared storage matters

`hpc-compose prepare` downloads and packs container images on the login node before the Slurm job starts, while services run later on compute nodes. Because those are different machines, the cache directory must live on shared storage visible from both places. See [How it works](execution-model.md) and [Manage storage](cache-management.md).

The same rule applies to host paths mounted through `volumes`: the compute node must be able to read the path when the service starts.

## Small checks that explain a lot

Inside a smoke test, check the host, job ID and operating system.

```bash
hostname
printf 'Slurm job ID: %s\n' "${SLURM_JOB_ID:-unset}"
python -c 'import socket; print(socket.gethostname())'
cat /etc/os-release
```

Inside a container, `cat /etc/os-release` should describe the container image. Outside the container, it describes the host. That simple distinction helps diagnose whether a command is running where you expect.

## Common beginner mistakes

| Symptom | Likely misunderstanding | Next step |
| --- | --- | --- |
| `plan` looks fine but `up` fails immediately | Static validation cannot check the cluster. | On the login node, run `hpc-compose preflight -f compose.yaml` (or `hpc-compose debug -f compose.yaml --preflight`) to verify tools, runtime, and cache access. |
| `srun` does not accept `--container-image` | Pyxis is not available or not loaded in Slurm. | Read [Choose a runtime](runtime-backends.md) and switch to Apptainer, Singularity, or `host`. |
| Cache warnings mention local paths | The cache path is not shared between login and compute nodes. | Set `slurm.cache_dir` in `compose.yaml` (or configure a shared path in a [settings profile](files-and-directories.md#cache-directory)). |
| A GPU job waits longer than expected | The request may be larger than available idle resources. | Check site queue policy and start with the smallest useful request. |
| More CPUs were requested but only one process appears | `cpus_per_task` adds threads per task; it does not create more tasks. | Use `ntasks` for more processes/ranks, and make the application use them. |
| Docker Compose `ports` or service DNS do not work | This is one Slurm allocation, not a Docker Compose network. | Services on one node talk over `127.0.0.1`; see [Adapt Docker Compose](docker-compose-migration.md). |

## Further reading

- [Slurm Quick Start User Guide](https://slurm.schedmd.com/quickstart.html)
- [Slurm `sbatch` reference](https://slurm.schedmd.com/sbatch.html)
- [Slurm job launch design notes](https://slurm.schedmd.com/job_launch.html)
- [Slurm containers guide](https://slurm.schedmd.com/containers.html)
- [NVIDIA Pyxis](https://github.com/NVIDIA/pyxis)
- [NVIDIA Enroot](https://github.com/NVIDIA/enroot)

## Read Next

- [Why hpc-compose](why-hpc-compose.md)
- [Choose a runtime](runtime-backends.md)
- [How it works](execution-model.md)
- [Supported Slurm features](slurm-capability-scope.md)
