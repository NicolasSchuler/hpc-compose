<h1 align="center">
  <img src="docs/brand/hpc-compose-mark.png" width="60" height="60" alt="" align="absmiddle">
  hpc-compose
</h1>

<p align="center">
  <strong>Run multiple services in one Slurm job.</strong><br>
  Write one Compose-style YAML file.<br>
  Inspect the batch script before you submit, then follow logs and compare runs.
</p>

<p align="center">
  <a href="docs/src/installation.md"><strong>Install</strong></a> &nbsp;·&nbsp;
  <a href="https://nicolasschuler.github.io/hpc-compose/"><strong>Docs</strong></a> &nbsp;·&nbsp;
  <a href="examples/README.md"><strong>Examples</strong></a> &nbsp;·&nbsp;
  <a href="docs/src/ai-agent-setup.md"><strong>AI agents</strong></a>
</p>

## Try it without a cluster

Starting Redis first doesn’t guarantee it’s ready. In the
[Redis and worker example](examples/app-redis-worker.yaml), hpc-compose
starts the worker only after Redis accepts a connection on port 6379.

```yaml
# From the worker service
depends_on:
  redis:
    condition: service_healthy
```

[Install the CLI](docs/src/installation.md) and save the
[full example](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/examples/app-redis-worker.yaml)
as `compose.yaml` in a new folder. Run this command there with hpc-compose
0.2.1 or later.

```bash
hpc-compose --offline plan -f compose.yaml
```

Look for `redis -> worker` in the service order. Add `--tree` to see the
readiness check. Both previews run locally without contacting Slurm,
downloading images or starting either service. Stop before any suggested
submission commands.

## Run on a cluster

Follow the [first job guide](docs/src/quickstart.md) to check your setup
with a small CPU job. Submitting it can use compute quota. When the job
reaches `COMPLETED`, look for `[app] Hello from Slurm!` in the log.

- [Adapt a Docker Compose file](docs/src/docker-compose-migration.md) or
  [pair a model server with a client](examples/llm-curl-workflow-workdir.yaml).
- [Adapt a distributed training example](docs/src/examples.md#distributed-workloads) or
  [start a notebook](docs/src/notebook.md).
- [Watch a job](docs/src/runtime-observability.md#watch-ui),
  [diagnose a failure](docs/src/troubleshooting.md) or
  [compare runs](docs/src/runtime-observability.md#n-way-comparison-matrix--offline-htmlsvg-reports).

## Will it fit my cluster?

Preview jobs on Linux or macOS. Submit from a Linux Slurm host with shared
storage and Pyxis/Enroot, Apptainer, Singularity or host software.
See [supported configurations](docs/src/support-matrix.md).

The services share one Slurm allocation. If you rely on Docker networks,
published ports or image builds, check the
[migration guide](docs/src/docker-compose-migration.md) before adapting your file.

## Project

[Manual source](docs/src/SUMMARY.md) · [AI setup](docs/src/ai-agent-setup.md) ·
[llms.txt](llms.txt) · [Releases](https://github.com/NicolasSchuler/hpc-compose/releases) ·
[Get help](docs/src/faq.md) · [Contribute](CONTRIBUTING.md) ·
[MIT license](LICENSE) · [Security](SECURITY.md) ·
[Batch the lynx and brand assets](docs/src/brand-assets.md)

<details>
<summary>Cite hpc-compose</summary>

If you use `hpc-compose` in research, please cite the software. GitHub also exposes the same metadata through the repository citation UI via [`CITATION.cff`](CITATION.cff).

```bibtex
@software{schuler_hpc_compose_2026,
  author = {Schuler, Nicolas},
  title = {hpc-compose},
  version = {0.4.0},
  year = {2026},
  publisher = {Karlsruhe Institute of Technology (KIT)},
  url = {https://github.com/NicolasSchuler/hpc-compose}
}
```

</details>
