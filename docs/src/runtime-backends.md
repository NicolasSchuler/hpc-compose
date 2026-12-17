# Choose a runtime

`runtime.backend` tells `hpc-compose` how to launch each service inside your Slurm job. The default is `pyxis`.

New to HPC containers? Read [Slurm and container basics](slurm-container-basics.md) first.

## Check what your cluster supports

Run `hpc-compose doctor` on your login node, or check each option directly:

```bash
srun --help | grep container-image   # Pyxis container support in Slurm
command -v enroot                    # Enroot (needed alongside Pyxis)
command -v apptainer singularity     # Apptainer / Singularity
module avail 2>&1 | head -n 5        # Host software modules (no containers)
```

## Backend comparison

| Backend | How it runs | Required cluster tools | Image format | Good for |
| --- | --- | --- | --- | --- |
| `pyxis` (default) | `srun --container-*` | Slurm with Pyxis plugin + Enroot on login node | Registry images or local `.sqsh` | Default container workflow; also supports Linux local mode. |
| `apptainer` | `srun` + `apptainer exec/run` | `apptainer` on login and compute nodes | Registry images cached as `.sif`, or local `.sif` | Clusters standardized on Apptainer; also supports Linux local mode. |
| `singularity` | `srun` + `singularity exec/run` | `singularity` on login and compute nodes | Registry images cached as `.sif`, or local `.sif` | Clusters that still install Singularity instead of Apptainer. |
| `host` | Direct `srun` command | Slurm + site software (`module load`, Conda, Spack) | None (no container) | Running cluster-installed software without containers. |

Verify your chosen backend on the login node before submitting (this checks tools and cache access without submitting a job):

```bash
hpc-compose preflight -f compose.yaml
```

## Minimal YAML per backend

### Pyxis / Enroot (default)

```yaml
runtime:
  backend: pyxis

services:
  app:
    image: python:3.11-slim
    command: python -c "print('hello from pyxis')"
```

### Apptainer or Singularity

Switch `backend:` to `apptainer` (or `singularity`). Images are pulled once on the login node and saved as `.sif` files in your shared `slurm.cache_dir`:

```yaml
runtime:
  backend: apptainer

services:
  app:
    image: python:3.11-slim
    command: python -c "print('hello from apptainer')"
```

<a name="host-runtime-notes"></a>

### Host software (no containers)

`runtime.backend: host` runs service commands directly under `srun` using software already installed on compute nodes (modules, Spack views, or Conda/venv environments):

```yaml
runtime:
  backend: host

modules:
  - python/3.11

services:
  app:
    command: python -c "print('hello from the host')"
```

Because there is no container:

- Omit `image:` (it is optional and unused on `host`).
- `services.<name>.volumes` and `services.<name>.prepare` are rejected.
- Container-only security/MPI fields (`read_only`, `runtime.verify`, `runtime.isolation`, `slurm.mpi.host_mpi.bind_paths`) are rejected.
- Use top-level or service-level `modules`, `spack`, and `slurm.env` to set up your software environment.

## Pyxis and Enroot preparation tips

- **First run takes longer:** On the first run, `prepare` downloads, extracts, and packs the image into a `.sqsh` file in your shared cache (often several minutes for large ML images). Later runs reuse the cached `.sqsh` automatically.
- **Avoid slow or flaky imports on network filesystems:** Enroot's temporary extraction folder defaults to `<cache_dir>/enroot/tmp`. On NFS, Lustre, or GPFS, that can be slow or cause `Stale file handle` errors. Redirect temporary extraction to node-local scratch with `slurm.enroot_temp_dir` (or `cache.enroot_temp_dir` in `.hpc-compose/settings.toml`) while keeping the final `.sqsh` on shared storage. See [Files and directories](files-and-directories.md#cache-directory).
- **Keep `prepare` dependency-only:** Install slow-changing packages (`pip install`, `uv pip install`) in `prepare.commands`, and mount fast-changing source code at runtime with `services.<name>.volumes` rather than `prepare.mounts`. This keeps image builds fast and avoids login-node filesystem hiccups (see `examples/dev-python-app.yaml`).

## Installing Python packages (PEP 668 / Ubuntu & CUDA images)

How you install Python packages inside `prepare.commands` depends on the base image:

- **Official `python:*` and `pytorch/pytorch:*` images:** Plain `pip install --no-cache-dir <packages>` works directly.
- **Ubuntu, Debian, and `nvidia/cuda:*-ubuntu*` images:** System Python ships a PEP 668 `EXTERNALLY-MANAGED` marker that blocks global `pip install`.

On externally managed images, create a virtual environment during `prepare` and run your command with its interpreter. The example below uses `--system-site-packages` so preinstalled packages (such as a CUDA-matched PyTorch) stay visible inside `/opt/venv`:

```yaml
services:
  trainer:
    image: python:3.11-slim
    prepare:
      commands:
        - python3 -m venv --system-site-packages /opt/venv
        - /opt/venv/bin/pip install --no-cache-dir numpy
    command: ["/opt/venv/bin/python", "-c", "import numpy; print(numpy.__version__)"]
```

If your base image includes `uv`, you can swap the `prepare:` block for the faster `uv` equivalent:

```yaml
prepare:
  commands:
    - uv venv --system-site-packages /opt/venv
    - uv pip install --python /opt/venv/bin/python --no-cache numpy
```

## Local mode

`up --local`, `test --local`, and `dev` run a single-host container plan directly on a Linux workstation without Slurm. Local mode supports:

- Linux only (macOS users should use [remote submission](remote-submission.md) or the [local Slurm cluster](local-slurm-dev-cluster.md) from a source checkout)
- `runtime.backend: pyxis` (with local Enroot) or `runtime.backend: apptainer` (not `singularity` or `host`)
- Single-node specs only (no distributed placement, `slurm.extra_srun_args`, MPI, Slurm arrays, or job dependencies)

See [Develop locally](development-workflow.md) for hot-reload workflows with `dev` and `logs --tmux`.

## Related Docs

- [Supported platforms](support-matrix.md)
- [Slurm and container basics](slurm-container-basics.md)
- [Develop locally](development-workflow.md)
- [YAML fields](spec-reference.md#runtime)
- [CLI commands](cli-reference.md#up-options)
