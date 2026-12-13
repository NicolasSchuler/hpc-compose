# Runtime Backends

`runtime.backend` selects how each service is launched inside the Slurm step. The default is `pyxis`.

For a beginner explanation of Slurm steps, Pyxis, Enroot, and shared runtime caches, start with [Slurm And Container Basics](slurm-container-basics.md).

```yaml
runtime:
  backend: pyxis
```

## Backend Summary

| Backend | Launch shape | Required tools | Image/artifact shape | Notes |
| --- | --- | --- | --- | --- |
| `pyxis` | `srun --container-*` | Slurm with Pyxis support plus Enroot on the submission host | remote images or local `.sqsh` / `.squashfs` | Default path; supported by Linux local mode. |
| `apptainer` | `srun` plus `apptainer exec/run` | `apptainer` on submission and compute nodes | remote images prepared or reused as `.sif`; local `.sif` accepted | Use when the site standardizes on Apptainer instead of Pyxis; supported by Linux local mode. |
| `singularity` | `srun` plus `singularity exec/run` | `singularity` on submission and compute nodes | remote images prepared or reused as `.sif`; local `.sif` accepted | Similar to Apptainer for sites that still use Singularity. |
| `host` | direct `srun` command | Slurm client tools and host software/modules | no container image | Services must set `command` or `entrypoint`; image prepare and container bind mounts are not applied. |

For Pyxis, check support with:

```bash
srun --help | grep container-image
```

For all backends, `preflight` checks the selected tools on the login node.
It may query Slurm, create the cache directory and write a temporary test
file. The following check submits no job.

```bash
hpc-compose preflight -f compose.yaml
```

On the first `pyxis`/Enroot run, `prepare` imports the image with enroot — download, extract, then squashfs build — which can take several minutes for a multi-GB image; later runs reuse the cached `.sqsh`. The extraction scratch defaults to the shared cache (`<cache_dir>/enroot/tmp`); on shared NFS/Lustre/GPFS storage you can redirect it to node-local storage with `x-slurm.enroot_temp_dir` (or `cache.enroot_temp_dir`) to avoid slow imports and `Stale file handle` errors, while the layer cache and final `.sqsh` stay on the shared cache. See [Files and Directories](files-and-directories.md#cache-directory).

When the prepare scratch is node-local, also watch prepare-time bind mounts: `x-runtime.prepare.mounts` (and enroot prepare-hook mounts) run on the login node, so a mount whose **source** is on a network/shared filesystem can become a new failure point during prepare. Prefer a **dependency-only prepare** — install dependencies into the image during prepare (`pip install -r requirements.txt`, `uv pip install`, …) and mount your source tree as a **runtime** volume (`services.<name>.volumes`) rather than a `prepare.mounts` entry — so prepare stays independent of network-FS mounts. `examples/dev-python-app.yaml` shows source-mounted-at-runtime with deps baked in during prepare. `preflight` checks prepare mount sources (an absolute source is hinted as a possible cluster-workspace/site-storage path needing provisioning), and a prepare command that fails with bind mounts active lists the active mounts and suggests this pattern.

### Installing Python packages (PEP 668 / externally-managed images)

How you install dependencies in `prepare` depends on the base image's Python:

- **`pip install` works** on the official `python:*`/`python:*-slim` images (Python from python.org, installed under `/usr/local`) and on Conda-based images such as `pytorch/pytorch:*`. The shipped Python examples use these, so a plain `pip install --no-cache-dir <pkgs>` is fine.
- **`pip install` is blocked** on images whose Python comes from the distribution package manager — e.g. `apt install python3` on an `ubuntu`/`debian` or `nvidia/cuda:*-ubuntu*` base. These ship an `EXTERNALLY-MANAGED` marker (PEP 668), so `python -m pip install …` fails with *"externally managed environment"*.

For an externally managed image, create a virtual environment inside
the service's `x-runtime.prepare` block. The following complete example
uses an image with `python3`, `venv` and `pip`. Substitute your own image
with those tools and the packages you need.

```yaml
services:
  trainer:
    image: python:3.11-slim
    x-runtime:
      prepare:
        commands:
          - python3 -m venv --system-site-packages /opt/venv
          - /opt/venv/bin/pip install --no-cache-dir numpy
    command: ["/opt/venv/bin/python", "-c", "import numpy; print(numpy.__version__)"]
```

`--system-site-packages` keeps the image’s existing framework packages,
such as a CUDA-matched PyTorch, visible inside the virtual environment.
Run your own training script with `/opt/venv/bin/python train.py` once
the script is available inside the container.

If your base image already includes `uv`, replace just the `x-runtime`
block under `services.trainer` with this alternative. Both approaches
use the same interpreter path and leave the system Python untouched.

```yaml
x-runtime:
  prepare:
    commands:
      - uv venv --system-site-packages /opt/venv
      - uv pip install --python /opt/venv/bin/python --no-cache numpy
```

## Local Mode

`up --local`, `test --local`, and `dev` are intentionally narrow:

- Linux only
- `runtime.backend: pyxis` or `runtime.backend: apptainer`
- Pyxis-compatible Enroot tooling on the host for Pyxis, or `apptainer` for Apptainer
- single-host specs only
- no distributed or partitioned placement
- no service-level `x-slurm.extra_srun_args`
- no service-level MPI
- no Slurm arrays or scheduler dependencies

Use local mode to inspect and debug a single-host Pyxis/Enroot or Apptainer launch path. `dev` adds file-change restart requests to the local supervisor, and `logs --tmux` tails tracked service logs in local panes. Neither command changes the process-supervision model, and local mode is not a replacement for Slurm distributed execution. macOS is supported for authoring commands and the source-checkout dev-cluster smoke path, not for real local runtime execution.

## Host Runtime Notes

`runtime.backend: host` runs service commands directly under `srun`. It is useful for module-based workflows or nested schedulers that already manage their own software environment.

Because there is no container:

- `image` is optional
- service `volumes` are rejected
- `x-runtime.prepare` and `x-enroot.prepare` are rejected
- `x-slurm.mpi.host_mpi.bind_paths` is rejected

Use top-level or service-level `x-env` for host modules, Spack views, and environment variables.

## Related Docs

- [Support Matrix](support-matrix.md)
- [Slurm And Container Basics](slurm-container-basics.md)
- [Execution Model](execution-model.md)
- [Spec Reference](spec-reference.md#runtime)
- [CLI Reference](cli-reference.md#up-options)
