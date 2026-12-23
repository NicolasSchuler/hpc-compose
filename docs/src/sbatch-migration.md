# Move from an sbatch script

You already have a script that works. This page shows where each part of it
goes in a `compose.yaml`, then converts a complete two-program job.

> **Before you start** · Keep your original script. The checks on this page
> use `--offline`: they read your YAML locally, never contact Slurm and
> don't use compute quota. You can run them on a laptop with
> [the CLI installed](installation.md).

If your script starts a single program and you're happy with it, there is
little to gain. The move pays off when one job starts several programs that
wait for each other.

## Quick mapping

### `#SBATCH` options

| In your script | In `compose.yaml` |
| --- | --- |
| `--job-name` | `name` (or `slurm.job_name`) |
| `--time` | `slurm.time` |
| `--mem` | `slurm.mem` |
| `--mem-per-cpu` | no field of its own: `slurm.submit_args: ["--mem-per-cpu=2G"]`, without `slurm.mem` |
| `--nodes` | `slurm.nodes` |
| `--cpus-per-task` | `slurm.cpus_per_task` for the job, `services.<name>.slurm.cpus_per_task` for one program |
| `--ntasks` | `slurm.ntasks` for the job, `services.<name>.slurm.ntasks` for one program |
| `--gpus`, `--gres` | `slurm.gpus` or `slurm.gres` (not both for GPUs) |
| `--account`, `--partition`, `--qos` | `slurm.account`, `slurm.partition`, `slurm.qos` |
| `--array` | [`slurm.array`](spec-reference.md#slurmarray), submitted with `up --detach` |
| `--signal`, `--requeue` | [`slurm.signal`](spec-reference.md#slurmsignal), [`slurm.requeue`](spec-reference.md#slurmrequeue) |
| `--dependency` | [`slurm.dependency`](spec-reference.md#slurmdependency) |
| `--output`, `--error` | `slurm.output`, `slurm.error` (batch script only; services have their own logs) |

### Shell code

| In your script | In `compose.yaml` |
| --- | --- |
| `module load …` | `services.<name>.modules`, usually with `runtime.backend: host` |
| `source venv/bin/activate` | `runtime.backend: host`, with the activation line in the service's `script:` |
| `enroot import …`, `apptainer pull …` | `image:` (prepared on the login node before submission) |
| `srun … &` | one entry under `services:` with `command:` or `script:` |
| `sleep 30` or a `/dev/tcp` wait loop | `readiness:` on the server and `depends_on: { <server>: { condition: service_healthy } }` on the client |
| `trap 'kill …' EXIT` | `slurm.complete_on: [<main-service>]` |
| `> service.log 2>&1` | automatic; read it with `hpc-compose logs --service <name>` |

For software installed on the cluster, see the
[host runtime](runtime-backends.md#host-runtime-notes).

## Convert a two-program job

### The script

This job starts Redis, waits until it answers, runs a benchmark against it
and stops Redis at the end.

```bash
#!/bin/bash
#SBATCH --job-name=redis-bench
#SBATCH --time=00:20:00
#SBATCH --mem=8G
#SBATCH --cpus-per-task=4
#SBATCH --account=my-project
#SBATCH --partition=cpu
set -euo pipefail

image=/cluster/shared/containers/redis-7.sqsh
mkdir -p logs

srun --overlap --ntasks=1 --cpus-per-task=2 --container-image="$image" \
  redis-server --save "" --appendonly no > logs/redis.log 2>&1 &
redis_pid=$!
trap 'kill "$redis_pid" 2>/dev/null || true' EXIT

for _ in $(seq 30); do
  (exec 3<>/dev/tcp/127.0.0.1/6379) 2>/dev/null && break
  sleep 1
done

srun --overlap --ntasks=1 --cpus-per-task=2 --container-image="$image" \
  redis-benchmark -h 127.0.0.1 -n 1000000 -c 50 --csv > logs/bench.log 2>&1
```

The wait loop has a common bug: after 30 failed attempts it carries on and
starts the benchmark anyway.

### The same job as YAML

Save this as `compose.yaml` in a new folder. Before you submit it, replace the
account, partition and cache directory with your own.

```yaml
version: "2"
name: redis-bench

slurm:
  time: "00:20:00"
  mem: 8G
  cpus_per_task: 4
  account: my-project
  partition: cpu
  cache_dir: /cluster/shared/your-project/hpc-compose-cache
  complete_on: [bench]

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
      cpus_per_task: 2

  bench:
    image: redis:7
    command: redis-benchmark -h 127.0.0.1 -n 1000000 -c 50 --csv
    depends_on:
      redis:
        condition: service_healthy
    slurm:
      cpus_per_task: 2
```

If Redis isn't ready after 30 seconds, the benchmark doesn't start and the
job fails.

### Check the start order

```bash
hpc-compose --offline validate -f compose.yaml --quiet
hpc-compose --offline plan -f compose.yaml --tree --quiet
```

```text
spec is valid
redis cache miss
    ├── readiness: tcp 127.0.0.1:6379 (timeout 30s)
    └── bench cache miss
        └── depends_on: redis [service_healthy]
```

A [`cache miss`](glossary.md#cache-miss) is normal here. It means the image
hasn't been prepared yet.

### Check each mapping

`explain` prints the lines of the generated batch script that one field
controls. Start with an `#SBATCH` option:

```bash
hpc-compose --offline explain -f compose.yaml --field slurm.time
```

```text
slurm.time (line 9)
      9  #SBATCH --time=00:20:00
```

The wait loop became a readiness check with a 30-second limit:

```bash
hpc-compose --offline explain -f compose.yaml --field services.redis.readiness
```

```text
services.redis.readiness.tcp (lines 2258-2262)
   2258  wait_until_redis_ready() {
   2259    local pid=$1
   2260    local name=$2
   2261    wait_for_tcp "$pid" "$name" '127.0.0.1' 6379 30
   2262  }
```

And the benchmark waits for that check:

```bash
hpc-compose --offline explain -f compose.yaml --field services.bench.depends_on
```

```text
services.bench.depends_on[redis].condition (line 2434)
   2434  wait_for_service_healthy 'redis' 'bench' wait_until_redis_ready
```

Line numbers can differ between versions. `slurm.complete_on` has no single
line to show, because the code that supervises all services handles it: when
`bench` exits successfully, Redis is stopped and the job ends.

When the plan looks right, continue with
[checking the cluster](quickstart.md#3-check-the-cluster) and submit from there.

## Options without a field

You can keep `#SBATCH` and `srun` options that hpc-compose doesn't model. Pass
them through unchanged:

```yaml
slurm:
  submit_args:
    - "--exclude=node-07"
    - "--comment=ablation-3"
services:
  bench:
    image: redis:7
    command: redis-benchmark -h 127.0.0.1
    slurm:
      extra_srun_args:
        - "--kill-on-bad-exit=1"
```

- **What you keep:** each `slurm.submit_args` item becomes one `#SBATCH` line,
  and each `extra_srun_args` item becomes one argument of that service's `srun`.
- **What you lose:** hpc-compose passes these options on but can't tell you
  whether they fit the rest of the request.
- **What is rejected:** an option that has its own field, such as
  `--partition`. The error names the field to use.

Some Slurm features, such as heterogeneous jobs, are left out on purpose. See
[Supported Slurm features](slurm-capability-scope.md).

## Read Next

- [Choose an example](examples.md)
- [Choose a runtime](runtime-backends.md)
- [YAML fields](spec-reference.md)
- [Preview a job offline](offline-preview.md)
- [Why hpc-compose](why-hpc-compose.md)
