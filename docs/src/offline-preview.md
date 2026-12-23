# Preview a job offline

If a worker connects while Redis is starting, its first request can fail.
Use the offline preview to check when the worker can start, then trace
a time limit from your YAML to the Slurm batch script.

> **Before you start** · Use [hpc-compose 0.5.0 or later](installation.md)
> on Linux or macOS. You won’t need a cluster account, a container runtime
> or any compute quota.
>
> **New to Slurm?** · Read [Slurm and container basics](slurm-container-basics.md),
> a 5-minute introduction.

## Save the example

Download the example as `compose.yaml` into a new folder:

```bash
mkdir redis-demo && cd redis-demo
curl -fsSLo compose.yaml https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/v0.5.3/examples/app-redis-worker.yaml
```

Stay in that folder for the commands below. You can also copy the complete
file instead.

<details>
<summary>View the complete YAML</summary>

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

</details>

## Check the service order

```bash
hpc-compose --offline plan \
  -f compose.yaml --tree --quiet
```

Look for `spec is valid`, then read the tree from the top. Both services
share one Slurm [allocation](glossary.md#allocation).

```text
spec is valid
redis cache miss
    ├── readiness: tcp 127.0.0.1:6379 (timeout 30s)
    └── worker cache miss
        └── depends_on: redis [service_healthy]
```

A [`cache miss`](glossary.md#cache-miss) means the
[image](glossary.md#image) needs preparation before the job runs.
It’s normal during this preview. Some terminals use plain lines such as
`|--` to draw the tree.

<details>
<summary>Can’t find the file?</summary>

Make sure your terminal is in the folder where you saved `compose.yaml`.
From a repository checkout, you can also replace `-f compose.yaml` with
`-f examples/app-redis-worker.yaml` in both commands.

</details>

## See what the worker waits for

- **Redis** gets up to 30 seconds to accept a TCP connection on `127.0.0.1:6379`.
  This is its [readiness](glossary.md#readiness) check.
- **The worker** waits for that check to succeed because its `depends_on`
  entry specifies [`service_healthy`](glossary.md#service-healthy). Once started, it sends `PING` to check
  that Redis can answer a request.

Try changing `service_healthy` to `service_started` in your copy and preview
it again. The worker now waits only for startup. Restore `service_healthy`
before continuing.

## Find the time limit in the batch script

The YAML requests a 15-minute [time limit](glossary.md#time-limit) under
`slurm.time`. Ask the CLI which part of the
[batch script](glossary.md#batch-script) that field controls.

```bash
hpc-compose --offline explain \
  -f compose.yaml --field slurm.time
```

Look for `#SBATCH --time=00:15:00`. Slurm applies this limit to the whole
job, so both services share the same 15 minutes.

## What the preview establishes

The CLI read the file and resolved a plan. It did not download images, open a
connection to Redis, start a process on a [compute node](glossary.md#compute-node)
or submit a job.
The example’s shared cache path is a placeholder. Before running a workload,
choose [a runtime](runtime-backends.md) and storage that your site supports.

Ready to check the cluster? Use [your first cluster job](quickstart.md) in a
**separate folder**. It runs one short Python command and exits. The Redis
worker keeps running until stopped or until the job reaches its time limit.

## Related Docs

- [Choose an example](examples.md)
- [Plan your workflow](task-guide.md)
- [YAML fields](spec-reference.md)
- [Adapt Docker Compose](docker-compose-migration.md)
- [Glossary](glossary.md)
