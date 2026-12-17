# Plan your workflow

Start with the software your cluster provides, then pick the simplest shape that fits your job inside one Slurm [allocation](glossary.md#allocation).

> **New to Slurm or containers?** Read [Slurm and container basics](slurm-container-basics.md) first, or try [your first cluster job](quickstart.md) with a tiny CPU example.

## 1. Choose the runtime backend

Run `hpc-compose doctor` on your login node to see which runtimes are available, then set `runtime.backend` in `compose.yaml`:

- **Pyxis and Enroot (`pyxis`, default):** Use this when `srun --help` lists `--container-image` and `enroot` is installed on the login node. Enroot alone is not enough without Pyxis in Slurm.
- **Apptainer or Singularity (`apptainer` / `singularity`):** Use this when your cluster standardizes on `.sif` containers. Make sure the tool is installed on both login and compute nodes.
- **Host software (`host`):** Use this when your job relies on preinstalled software, Conda/venv, Spack, or `module load` rather than containers. Omit `image:` and check that your command and modules work on compute nodes. See [Host runtime notes](runtime-backends.md#host-runtime-notes).

For detection commands and minimal YAML snippets for each backend, see [Choose a runtime](runtime-backends.md).

## 2. Choose the node layout (topology)

- **One node (start here):** Run [one service](example-source.md#minimal-batch) or [several cooperating services](examples.md#app-redis-workeryaml) on the same machine. Services on one node talk over `127.0.0.1`; add a [readiness](glossary.md#readiness) check when one service must wait for another.
- **Several nodes (distributed training or MPI):** Use a distributed launcher such as [PyTorch `torchrun`](example-source.md#multi-node-torchrun) or [MPI](example-source.md#multi-node-mpi). `hpc-compose` provides the node list and rank metadata. See [Distributed workloads](examples.md#distributed-workloads) for DeepSpeed, Accelerate, Horovod, JAX, Ray, Dask, and Spark.
- **Specific services on specific nodes:** If you know the layout in advance, assign explicit [node indices](example-source.md#multi-node-partitioned) with `slurm.placement`. All services still live in one Slurm allocation.

Before running a multi-node MPI or GPU-interconnect job on a new cluster, check the setup with `hpc-compose doctor mpi-smoke` or `hpc-compose doctor fabric-smoke` (preview only by default; adding `--submit` requests a short Slurm allocation).

## 3. Choose how you want to run

- **Normal batch job (`up`):** Submit a job, watch its progress, and collect logs/outputs. Use `hpc-compose test --submit` for a short automated smoke test.
- **Interactive debugging ([`alloc`, `run`, `shell`](interactive.md)):** Hold a live allocation for quick iterations. Remember that an open allocation uses compute quota even while idle.
- **Notebook or IDE ([`notebook`](notebook.md)):** Start a tracked JupyterLab or VS Code server on a compute node. Once your notebook works, convert it into a reproducible batch spec with `hpc-compose notebook promote`.
- **Local iteration ([`dev`](development-workflow.md)):** On a Linux machine with Pyxis/Enroot or Apptainer, hot-reload single-node specs locally before moving to the cluster.

## 4. One job or a parameter sweep?

For a single configuration, submit a normal job. To run many independent copies of the same script with different inputs or seeds, use a Slurm job array (`slurm.array`) and read `SLURM_ARRAY_TASK_ID` inside your script. Preview the range first — each array task consumes its own compute quota.

## 5. Decide where you run `hpc-compose`

- **On a cluster login node:** Run `validate`, `lint`, `plan`, `preflight`, and `up` directly. Keep actual computation on compute nodes.
- **From your laptop:** Use [remote submission](remote-submission.md) (`up --remote`) to sync your project over SSH and submit on the login node with single-OTP [ControlMaster](glossary.md#controlmaster) reuse. Your cluster account and shared cache directory must already exist.
- **On a local Linux machine:** Use `up --local`, `test --local`, or `dev` (supports `pyxis` and `apptainer` backends on a single host; not `host` or `singularity`). To try a throwaway Slurm scheduler in Docker from a source checkout, see [Local Slurm cluster](local-slurm-dev-cluster.md).

## Related Docs

- [Choose a runtime](runtime-backends.md)
- [Choose an example](examples.md)
- [Your first cluster job](quickstart.md)
- [Adapt Docker Compose](docker-compose-migration.md)
- [How it works](execution-model.md)
- [Supported Slurm features](slurm-capability-scope.md)
- [Glossary](glossary.md)
