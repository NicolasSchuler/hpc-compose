# Why hpc-compose

This is the canonical explainer for `hpc-compose`.

`hpc-compose` exists because two common approaches leave a gap:

- plain `sbatch` scripts give you control, but multi-service coordination, startup ordering, and repeatability stay ad hoc
- Docker Compose is familiar, but its networking and orchestration assumptions do not map cleanly to one Slurm allocation

`hpc-compose` takes the narrow path between them: a Compose-like authoring model that still produces one inspectable Slurm job.

## The Pain in Current Slurm Workflows

Once a job stops being a single process, the friction climbs quickly:

- helper services need explicit startup ordering
- cluster-specific environment setup gets mixed into hand-written shell
- debugging starts from generated state you never inspected beforehand
- repeated workflows drift because the real behavior lives across scripts, notes, and local conventions

This is especially common in research ML and HPC-adjacent work where one job may need:

- a serving process plus a client
- a database plus a worker
- a training step plus checkpoint export and resume handling

## Why Docker Compose Does Not Fit Slurm Directly

Docker Compose is good at expressing a small multi-service application on one machine. Slurm solves a different problem: scheduling one batch allocation onto shared cluster resources.

That mismatch is why `hpc-compose` leaves several Compose features out by design. See [Slurm Capability Scope](slurm-capability-scope.md) for the exact unsupported-features list.

The omissions are deliberate. The point is not to emulate all of Compose on a cluster. The point is to keep a familiar authoring shape for the subset that maps cleanly to one Slurm job.

## The Narrow Execution Model

`hpc-compose` keeps the execution model explicit: a compose-like spec is planned and rendered on the submission host into one batch script, which Slurm runs as one allocation. See [Execution Model](execution-model.md) for the full spec->sbatch->srun pipeline.

That explicitness gives you a few important properties:

- one inspectable unit of submission
- one obvious place to look when the job fails
- one explicit product boundary instead of hidden orchestration behavior

## One Real Example

[`app-redis-worker.yaml`](example-source.md#app-redis-worker) is a good example of the intended shape:

- one Redis service
- one dependent worker service
- TCP readiness gating before the worker starts
- both services living inside the same allocation

That is awkward to hand-roll repeatedly with cluster scripts alone, but it does not justify a full orchestrator. This is the exact middle ground `hpc-compose` targets.

If you want the smallest possible first run, start with [`minimal-batch.yaml`](example-source.md#minimal-batch). If you want the smallest concrete inference flow, start with [`llm-curl-workflow-workdir.yaml`](example-source.md#llm-curl-workflow-workdir).

## Why the Inspectable Path Matters

Check service order and trace a time limit to its Slurm directive before
you launch. Both commands work offline. The second assumes you've set
`x-slurm.time` in the spec.

```bash
hpc-compose --offline plan -f compose.yaml --tree --quiet
hpc-compose --offline explain -f compose.yaml --field x-slurm.time
```

Omit `--tree` to see image and cache details. If you need the full script,
use `plan --show-script` in a private terminal. The
[script preview](execution-model.md) can contain resolved secrets and
uses portable paths that are resolved at submission.

## When Not To Use `hpc-compose`

Do not use `hpc-compose` when you need:

- custom container networking
- broad Docker Compose compatibility
- a long-running orchestration control plane
- dynamic cross-node scheduling instead of explicit `x-slurm.placement` node selectors

If that list rules out your workload, that is not a failure of the tool. It is the intended product boundary.

## Read Next

- [Slurm and Container Basics](slurm-container-basics.md)
- [Runtime Backends](runtime-backends.md)
- [Execution Model](execution-model.md)
- [Slurm Capability Scope](slurm-capability-scope.md)
