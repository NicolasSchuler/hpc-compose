# Preview a job offline

Start with two services. Redis accepts connections and a worker sends it
commands. If the worker starts too early, its first request can fail. The
plan shows how hpc-compose orders the services and what it waits for.

You can follow this guide on Linux or macOS with
[hpc-compose 0.2.1 or later](installation.md). You won’t need an account
on a cluster, a container runtime or any compute quota.

## Save the example

Save [app-redis-worker.yaml](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/examples/app-redis-worker.yaml)
as `compose.yaml` in an empty folder. Open a terminal in that folder.
If you already have the repository, you can use the copy under `examples/`.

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
hpc-compose --offline plan -f compose.yaml
```

Look for `redis -> worker` on the `service order` line. Both services share a single Slurm
allocation. The plan lists their images and reports whether they are cached.
A `cache miss` means the image would need preparation before the job runs.
Skip any commands under **Next**. This walkthrough stays offline.

If the command cannot find the file, check the current folder and the filename.
From the root of a source checkout, use
`hpc-compose --offline plan -f examples/app-redis-worker.yaml` instead.

## See what the worker waits for

```bash
hpc-compose --offline plan -f compose.yaml --tree
```

The tree connects two parts of the YAML.

- Redis defines a TCP readiness check on `127.0.0.1:6379` with a 30-second timeout.
- The worker’s `depends_on` entry sets `condition: service_healthy`. At runtime
  the worker waits for the TCP check to succeed. A listening port establishes
  that Redis accepts connections. A successful application request is a separate check.

For comparison, change `service_healthy` to `service_started` in your copy and
preview it again. The worker now waits only for startup. Restore
`service_healthy` before using the example on a cluster.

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
