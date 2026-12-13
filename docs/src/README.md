# Run multiple services in one Slurm job

Define your services in Compose-style YAML. Inspect the batch script before
you submit, then follow each service’s logs.

[Install the CLI](installation.md) [First cluster job](quickstart.md)

## Preview a job offline

Save [the Redis example](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/examples/app-redis-worker.yaml)
as `compose.yaml` in a new folder. Run the command there to see why the worker
waits for Redis to accept connections on port 6379.

A `cache miss` is normal. This preview won’t download images or contact Slurm.

[Read the plan](offline-preview.md)

> **Plan excerpt** *Offline*
>
> ```bash
> hpc-compose --offline plan -f compose.yaml --tree
> ```
>
> ```text
> spec is valid
> redis cache miss
>     ├── readiness: tcp 127.0.0.1:6379 (timeout 30s)
>     └── worker cache miss
>         └── depends_on: redis [service_healthy]
> ```

## Explore by task

[All examples](examples.md)

- [Coordinate services](examples.md#app-redis-workeryaml)
  Wait for Redis before starting a worker.
- [Train across nodes](examples.md#distributed-workloads)
  Adapt a PyTorch launch with torchrun.
- [Start a notebook](notebook.md)
  Connect to JupyterLab on a compute node.
- [Compare runs](runtime-observability.md#n-way-comparison-matrix--offline-htmlsvg-reports)
  Review metrics in an offline HTML report.

[CLI reference](cli-reference.md) · [YAML reference](spec-reference.md) ·
[Troubleshooting](troubleshooting.md) · [For AI agents](ai-agent-setup.md) ·
[llms.txt](https://nicolasschuler.github.io/hpc-compose/llms.txt)
