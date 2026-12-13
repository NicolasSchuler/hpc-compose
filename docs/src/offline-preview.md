# Preview a job offline

If a worker connects while Redis is starting, its first request can fail.
Use the offline preview to check when the worker can start, then trace
a time limit from your YAML to the Slurm batch script.

> **Before you start** · Use [hpc-compose 0.2.1 or later](installation.md)
> on Linux or macOS. You won’t need a cluster account, a container runtime
> or any compute quota.

## Save the example

Save [app-redis-worker.yaml](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/examples/app-redis-worker.yaml)
as `compose.yaml` in an empty folder. Open a terminal in that folder.
You can also copy the complete file below.

<details>
<summary>View the complete YAML</summary>

```yaml
name: redis-demo

x-slurm:
  job_name: redis-demo
  time: "00:15:00"
  mem: 8G
  cpus_per_task: 2
  cache_dir: ${CACHE_DIR:-/cluster/shared/hpc-compose-cache}

services:
  redis:
    image: redis:7
    command: redis-server --save "" --appendonly no
    readiness:
      type: tcp
      host: 127.0.0.1
      port: 6379
      timeout_seconds: 30
    x-slurm:
      cpus_per_task: 1

  worker:
    image: redis:7
    depends_on:
      redis:
        condition: service_healthy
    command:
      - /bin/sh
      - -lc
      - |
        redis-cli -h 127.0.0.1 ping
        while true; do
          redis-cli -h 127.0.0.1 incr jobs
          sleep 2
        done
    x-slurm:
      cpus_per_task: 1
```

</details>

## Check the service order

```bash
hpc-compose --offline plan \
  -f compose.yaml --tree --quiet
```

Look for `spec is valid`, then read the tree from the top. Both services
share one Slurm allocation.

```text
spec is valid
redis cache miss
    ├── readiness: tcp 127.0.0.1:6379 (timeout 30s)
    └── worker cache miss
        └── depends_on: redis [service_healthy]
```

A `cache miss` means the image needs preparation before the job runs.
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
- **The worker** waits for that check to succeed because its `depends_on`
  entry specifies `service_healthy`. Once started, it sends `PING` to check
  that Redis can answer a request.

Try changing `service_healthy` to `service_started` in your copy and preview
it again. The worker now waits only for startup. Restore `service_healthy`
before continuing.

## Find the time limit in the batch script

The YAML requests 15 minutes under `x-slurm.time`. Ask the CLI which part of
the script that field controls.

```bash
hpc-compose --offline explain \
  -f compose.yaml --field x-slurm.time
```

Look for `#SBATCH --time=00:15:00`. Slurm applies this limit to the whole
job, so both services share the same 15 minutes.

## What the preview establishes

The CLI read the file and resolved a plan. It did not download images, open a
connection to Redis, start a process on a compute node or submit a job.
The example’s shared cache path is a placeholder. Before running a workload,
choose [a runtime](runtime-backends.md) and storage that your site supports.

Ready to check the cluster? Use [your first cluster job](quickstart.md) in a
**separate folder**. It runs one short Python command and exits. The Redis
worker keeps running until stopped or until the job reaches its time limit.

## Related Docs

- [Choose an example](examples.md)
- [Plan your workflow](task-guide.md)
- [YAML fields](spec-reference.md)
- [Adapt a Docker Compose file](docker-compose-migration.md)
