# Why hpc-compose

Many cluster jobs are really two or three programs that must cooperate. In a plain `sbatch` script you write the start order, the wait-until-ready loop and the clean-up yourself, in every project. Docker Compose describes such setups well, but it needs a Docker daemon and its own network, which clusters don't provide. `hpc-compose` keeps the Compose way of describing services and turns it into one ordinary Slurm job that you can read before you submit it.

## The pain in current Slurm workflows

Once a job stops being a single process, the friction climbs quickly:

- helper services need explicit startup ordering
- cluster-specific environment setup gets mixed into hand-written shell
- debugging starts from generated state you never inspected beforehand
- repeated workflows drift because the real behavior lives across scripts, notes, and local conventions

This is especially common in research ML and HPC-adjacent work where one job may need:

- a serving process plus a client
- a database plus a worker
- a training step plus checkpoint export and resume handling

## Compared with a hand-written sbatch script

Here is the same job written twice: Redis starts, and a worker connects once Redis answers.

**By hand**, for a cluster with Pyxis/Enroot:

```bash
#!/bin/bash
#SBATCH --job-name=redis-demo
#SBATCH --time=00:15:00
#SBATCH --mem=8G
#SBATCH --cpus-per-task=2
set -euo pipefail

image=/cluster/shared/containers/redis-7.sqsh
[[ -f "$image" ]] || enroot import -o "$image" docker://redis:7
mkdir -p logs

srun --overlap --ntasks=1 --cpus-per-task=1 --container-image="$image" \
  redis-server --save "" --appendonly no > logs/redis.log 2>&1 &
redis_pid=$!
trap 'kill "$redis_pid" 2>/dev/null || true' EXIT

deadline=$((SECONDS + 30))
until (exec 3<>/dev/tcp/127.0.0.1/6379) 2>/dev/null; do
  kill -0 "$redis_pid" 2>/dev/null || { echo "redis exited early" >&2; exit 1; }
  ((SECONDS < deadline)) || { echo "redis not ready after 30s" >&2; exit 1; }
  sleep 1
done

srun --overlap --ntasks=1 --cpus-per-task=1 --container-image="$image" bash -c '
  redis-cli -h 127.0.0.1 ping
  while true; do redis-cli -h 127.0.0.1 incr jobs; sleep 2; done
' > logs/worker.log 2>&1
```

**With hpc-compose**, as [`app-redis-worker.yaml`](example-source.md#app-redis-worker):

```yaml
name: redis-demo
services:
  redis:
    image: redis:7
    command: redis-server --save "" --appendonly no
    readiness:
      type: tcp
      host: 127.0.0.1
      port: 6379
      timeout: 30s
    slurm:
      cpus_per_task: 1
  worker:
    image: redis:7
    depends_on:
      redis:
        condition: service_healthy
    slurm:
      cpus_per_task: 1
    script: |
      redis-cli -h 127.0.0.1 ping
      while true; do
        redis-cli -h 127.0.0.1 incr jobs
        sleep 2
      done
slurm:
  job_name: redis-demo
  time: 00:15:00
  mem: 8G
  cpus_per_task: 2
  cache_dir: ${CACHE_DIR:-/cluster/shared/hpc-compose-cache}
```

| In the script | In the YAML |
| --- | --- |
| `enroot import` to shared storage | `image:` (imported on the login node, before the job is submitted) |
| `srun --overlap … &` | one entry under `services:` |
| `/dev/tcp` loop with a deadline and a liveness check | `readiness:` and `depends_on` with `condition: service_healthy` |
| `trap 'kill …' EXIT` | nothing to write: services are stopped when the job ends |
| `> logs/redis.log 2>&1` | nothing to write: every service gets its own log |

*About 25 lines of fragile shell you maintain per project vs. about 30 lines of declarative YAML — plus live `watch`, per-service logs, a run receipt, and `diff` between runs for free.*

If the main program finishes by itself, add [`slurm.complete_on`](spec-reference.md#slurmcomplete_on) so that the job ends with it instead of waiting for the helpers. [Move from an sbatch script](sbatch-migration.md) shows this and maps each `#SBATCH` option to its field.

A script is still the simpler choice for a job with one program and no helpers.

## Why Docker Compose does not fit Slurm directly

Docker Compose is good at expressing a small multi-service application on one machine. Slurm solves a different problem: scheduling one batch allocation onto shared cluster resources.

That mismatch is why `hpc-compose` leaves several Compose features out by design. The point is not to emulate all of Compose on a cluster, but to keep a familiar way of writing the part that maps cleanly to one Slurm job. See [Supported Slurm features](slurm-capability-scope.md) for the exact list.

## What happens to your file

`hpc-compose` reads your YAML on the login node, prepares the images and writes one batch script. Slurm runs that script as one allocation. See [How it works](execution-model.md) for the full path from YAML to `srun`.

This gives you:

- one batch script to read before you submit
- one place to look when the job fails
- no hidden service that keeps running on the cluster

## Why the inspectable path matters

Check service order and trace a time limit to its Slurm directive before
you launch. Both commands work offline. The second assumes you've set
`slurm.time` in the spec.

```bash
hpc-compose --offline plan -f compose.yaml --tree --quiet
hpc-compose --offline explain -f compose.yaml --field slurm.time
```

Omit `--tree` to see image and cache details.

**The full script is long.** Even a hello-world job renders to more than 2,000 lines. The `#SBATCH` header that Slurm reads is in about the first ten lines. The rest is generated runtime code for start order, readiness checks, clean-up, logging and telemetry. You don't have to read it from top to bottom: `explain --field` above prints only the lines that one setting controls, and `render --annotate` labels them in the full script.

```bash
hpc-compose render -f compose.yaml --annotate
```

Run `render` in a private terminal. The [full script](execution-model.md#explain-the-generated-script) can contain resolved secrets and uses portable paths that are resolved at submission.

## When not to use `hpc-compose`

Do not use `hpc-compose` when you need:

- custom container networking
- broad Docker Compose compatibility
- a long-running orchestration control plane
- dynamic cross-node scheduling instead of explicit `slurm.placement` node selectors

If you want to chain many separate jobs, use a workflow manager. The [FAQ](faq.md#should-i-use-hpc-compose-instead-of-snakemake-nextflow-or-submitit) explains how the two fit together.

## Read Next

- [Move from an sbatch script](sbatch-migration.md)
- [Preview a job offline](offline-preview.md)
- [Slurm and container basics](slurm-container-basics.md)
- [Choose a runtime](runtime-backends.md)
- [How it works](execution-model.md)
- [Supported Slurm features](slurm-capability-scope.md)
