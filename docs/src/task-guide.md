# Plan your workflow

Start with the software available on your cluster, then choose how your work
fits into one Slurm allocation. If you already know the runtime and want to
try a small job, go straight to [your first cluster job](quickstart.md).

## 1. Choose the runtime backend

Use the runtime your cluster supports for your software and interconnect.

- **Pyxis and Enroot** are the default. Check that `srun --help` lists
  `--container-image` and that the submission host has Enroot. Enroot alone
  does not establish Pyxis support.
- **Apptainer** and **Singularity** run containers through their own tools.
  Check that the selected tool exists on both the login and compute nodes.
  Verify the image format and bind mounts with a small allocation.
- **Host software** works for installed applications or site modules. Remove
  the container image and check that the command and required modules work
  inside the allocation. See [host runtime notes](runtime-backends.md#host-runtime-notes).

Choose `runtime.backend` in the YAML. The [runtime guide](runtime-backends.md)
covers the tools, image formats and settings for each option.

## 2. Choose the topology

**One node.** Start with [one command](example-source.md#minimal-batch) or
[several cooperating services](examples.md#app-redis-workeryaml). Use a
readiness check when one service needs another to accept connections.

**Several nodes.** Use a distributed launcher such as
[torchrun](example-source.md#multi-node-torchrun) or
[MPI](example-source.md#multi-node-mpi). hpc-compose provides the node and
rank information. For DeepSpeed, Accelerate, Horovod, JAX, Ray, Dask and
Spark, see the [framework examples](examples.md).

**Different services on different nodes.** If the mapping is known in
advance, assign explicit [node indices](example-source.md#multi-node-partitioned)
with `x-slurm.placement`. The mapping stays fixed within the allocation.
Independent scheduling of services across arbitrary nodes is outside this model.

For an unfamiliar MPI or network setup, preview `doctor mpi-smoke` or
`doctor fabric-smoke` first. Adding `--submit` requests an allocation.

## 3. Choose batch, interactive, or notebook execution

- **Batch** runs a finite workload with `up`. For a finite test, use
  `test --submit`. Both submit to Slurm.
- **Interactive** work uses `alloc`, then `run SERVICE -- ...` inside the held
  allocation. The allocation consumes quota even when idle.
- **JupyterLab or VS Code** runs as a [tracked notebook session](notebook.md).
  Decide when to stop the job. Use `notebook promote` to turn a working
  session into a batch spec.
- **Local development** lets you iterate on a supported Linux host with
  [`dev` and `logs --tmux`](development-workflow.md). Check the cluster
  separately before relying on its runtime or interconnect.

## 4. Choose one run or an array

For one configuration, use an ordinary job. For many independent variations
of the same script, consider a Slurm array. Set `x-slurm.array` and use
`SLURM_ARRAY_TASK_ID` to select the input for each task. Preview the range
before submitting. Each task can consume a separate allocation.

## 5. Choose where the command runs

On a **login node**, check the plan, run preflight and submit the job.
Leave sustained computation to the compute nodes.

From a **laptop**, [remote submission](runbook.md) with `up --remote` stages
the repository and delegates to a configured login host over SSH. The
[cluster profile](cluster-profiles.md) describes the site. Your account,
workspace and shared storage must already exist.

On a **local Linux machine**, `up --local`, `test --local` and `dev` execute
workload code on that machine. To exercise a real scheduler from a checkout,
try the [local Slurm cluster](local-slurm-dev-cluster.md). Its simulated
hardware and host runtime cannot establish production performance.

## Related Docs

- [Try the first cluster job](quickstart.md)
- [Choose an example](examples.md)
- [Adapt a Docker Compose file](docker-compose-migration.md)
- [How the execution model works](execution-model.md)
- [Check supported Slurm features](slurm-capability-scope.md)
