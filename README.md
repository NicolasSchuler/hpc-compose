<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/brand/hpc-compose-wordmark-on-dark.png">
    <img src="docs/brand/hpc-compose-wordmark-on-light.png" width="370" alt="hpc-compose">
  </picture>
</h1>

<p align="center">
  <strong>Run multiple services in one&nbsp;Slurm&nbsp;job.</strong><br>
  Turn Compose-style YAML into a batch script you can inspect before submitting.
</p>

<p align="center">
  <a href="docs/src/installation.md"><strong>Install</strong></a> ·
  <a href="https://nicolasschuler.github.io/hpc-compose/"><strong>Docs</strong></a> ·
  <a href="docs/src/examples.md"><strong>Examples</strong></a> ·
  <a href="docs/src/ai-agent-setup.md"><strong>AI&nbsp;guide</strong></a>
</p>

<p align="center">
  <a href="docs/src/run-receipt.md">
    <picture>
      <source media="(max-width: 600px)" srcset="docs/brand/hpc-compose-hero-narrow.png">
      <img src="docs/brand/hpc-compose-hero.png" width="880" alt="Every job leaves a receipt. Describe your services in YAML, get one Slurm job and a record of what it did. On the left, a 17-line compose.yaml defines a vllm service with an HTTP readiness check, a client that waits until vllm is healthy, and one GPU with metrics on. An arrow labelled one Slurm job points to the run receipt for job 205: vllm was stopped after 2m 07s and client ran 1m 05s; wall time 2m 07s, GPU energy 6.14 Wh, GPU idle 45s of which 37s were expected; telemetry uptime 96.8%.">
    </picture>
  </a>
</p>

<p align="center">
  <sub>The receipt is the tool’s own output for a recorded GPU run. The YAML is a shortened version of that run’s spec.
  <a href="docs/src/run-receipt.md">Read the run receipt →</a></sub>
</p>

## Try it without a cluster

A worker can fail if it connects while Redis is still starting. You can
check what the worker waits for before running either service.

[Install the CLI](docs/src/installation.md) (0.5.0 or later) on Linux or macOS
(for example with `brew install NicolasSchuler/tap/hpc-compose`).
Save the [Redis example](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/examples/app-redis-worker.yaml)
as `compose.yaml` in an empty folder and run the preview there.

```bash
hpc-compose --offline plan \
  -f compose.yaml \
  --tree --quiet
```

- **Redis** has up to 30 seconds to accept a TCP connection on port `6379`.
- **The worker** starts only after that check passes (`service_healthy`).

<details>
<summary>See the expected plan</summary>

```text
spec is valid
redis cache miss
    ├── readiness: tcp 127.0.0.1:6379 (timeout 30s)
    └── worker cache miss
        └── depends_on: redis [service_healthy]
```

A `cache miss` means the image still needs to be prepared. You can continue
the preview without it.

</details>

The preview reads your YAML locally. It won’t contact Slurm, download
images or start services.

**[Read the plan step by step →](docs/src/offline-preview.md)**

## Run on a cluster

[Start with a short CPU job](docs/src/quickstart.md) that prints
`Hello from Slurm!` and exits. Submission can use compute quota.

- [Adapt a Docker Compose file](docs/src/docker-compose-migration.md) to your cluster.
- [Choose a workload](docs/src/examples.md) such as model serving, distributed
  training or a notebook.
- [Watch a job](docs/src/watch.md),
  [diagnose a failure](docs/src/troubleshooting.md) or
  [compare two runs](docs/src/compare-runs.md).

## Will it fit my cluster?

Submit from a Linux Slurm host with shared storage and
[Pyxis/Enroot, Apptainer, Singularity or host software](docs/src/support-matrix.md).
Services share one allocation. If you use Docker builds, published ports or
custom networks, check the [migration guide](docs/src/docker-compose-migration.md) first.

## Project

[Get help](docs/src/faq.md) · [Manual for this checkout](docs/src/SUMMARY.md) ·
[llms.txt](llms.txt) ·
[Releases](https://github.com/NicolasSchuler/hpc-compose/releases) ·
[Contribute](CONTRIBUTING.md) · [Security](SECURITY.md) ·
[MIT license](LICENSE) · [Brand assets](docs/src/brand-assets.md)

<details>
<summary>Cite hpc-compose</summary>

If you use hpc-compose in research, please cite the version you ran.
GitHub’s **Cite this repository** menu uses [`CITATION.cff`](CITATION.cff).

```bibtex
@software{schuler_hpc_compose_2026,
  author = {Schuler, Nicolas and Scotti, Vincenzo and Mirandola, Raffaela},
  title = {hpc-compose},
  version = {0.5.3},
  doi = {10.5281/zenodo.25294788},
  year = {2026},
  publisher = {Karlsruhe Institute of Technology (KIT)},
  url = {https://github.com/NicolasSchuler/hpc-compose}
}
```

</details>
