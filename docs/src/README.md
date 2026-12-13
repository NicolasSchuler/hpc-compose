# Run multiple services in one Slurm job

Describe your services in Compose-style YAML. Inspect the batch script
before you submit, then follow each service’s logs.

[Install the CLI](installation.md) [First cluster job](quickstart.md)

<a name="preview-a-job-offline"></a>

## Try it without a cluster

Save [the Redis example](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/examples/app-redis-worker.yaml)
as `compose.yaml` in a new folder. Run the command there with hpc-compose
0.2.1 or later. The worker waits for Redis to accept connections on port 6379.

A `cache miss` is normal. This preview won’t download images or contact Slurm.

[Read the plan](offline-preview.md)

> **Service plan** *Offline*
>
> ```bash
> hpc-compose --offline plan \
>   -f compose.yaml --tree --quiet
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
- [Compare runs](compare-runs.md)
  Check what changed between two jobs.

[CLI reference](cli-reference.md) · [YAML reference](spec-reference.md) ·
[Troubleshooting](troubleshooting.md) · [For AI agents](ai-agent-setup.md) ·
[llms.txt](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/llms.txt)
