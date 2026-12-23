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
  <a href="https://github.com/NicolasSchuler/hpc-compose/releases"><img src="https://img.shields.io/github/v/release/NicolasSchuler/hpc-compose" alt="Latest release"></a>
  <a href="https://github.com/NicolasSchuler/hpc-compose/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/NicolasSchuler/hpc-compose/ci.yml?branch=main&amp;label=CI" alt="CI status"></a>
  <a href="https://doi.org/10.5281/zenodo.25294788"><img src="https://img.shields.io/badge/DOI-10.5281%2Fzenodo.25294788-blue" alt="DOI: 10.5281/zenodo.25294788"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/NicolasSchuler/hpc-compose" alt="License: MIT"></a>
</p>

<p align="center">
  <a href="https://nicolasschuler.github.io/hpc-compose/installation.html"><strong>Install</strong></a> ·
  <a href="https://nicolasschuler.github.io/hpc-compose/"><strong>Docs</strong></a> ·
  <a href="https://nicolasschuler.github.io/hpc-compose/examples.html"><strong>Examples</strong></a> ·
  <a href="https://nicolasschuler.github.io/hpc-compose/ai-agent-setup.html"><strong>AI&nbsp;guide</strong></a>
</p>

For researchers and engineers on Slurm clusters whose job is really two or three programs that must cooperate — a model server and the benchmark that queries it, a database and its workers, a training run and its metrics sidecar.

<p align="center">
  <a href="https://nicolasschuler.github.io/hpc-compose/run-receipt.html">
    <picture>
      <source media="(max-width: 600px)" srcset="docs/brand/hpc-compose-hero-narrow.png">
      <img src="docs/brand/hpc-compose-hero.png" width="880" alt="Every job leaves a receipt. Describe your services in YAML, get one Slurm job and a record of what it did. On the left, a 17-line compose.yaml defines a vllm service with an HTTP readiness check, a client that waits until vllm is healthy, and one GPU with metrics on. An arrow labelled one Slurm job points to the run receipt for job 205: vllm was stopped after 2m 07s and client ran 1m 05s; wall time 2m 07s, GPU energy 6.14 Wh, GPU idle 45s of which 37s were expected; telemetry uptime 96.8%.">
    </picture>
  </a>
</p>

<p align="center">
  <sub>GPU idle 45 s, 37 s of it the planned model load. The sampler saw 96.8 % of the run, so the totals are close to exact.<br>
  The receipt is the tool’s own output for a recorded GPU run. The YAML is a shortened version of that run’s spec.
  <a href="https://nicolasschuler.github.io/hpc-compose/run-receipt.html">Read the run receipt →</a></sub>
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/src/images/service-lanes-dark.svg">
    <img src="docs/src/images/service-lanes-light.svg" width="880" alt="Two services inside one Slurm job. The server starts first. The client waits until the server's readiness check passes, then runs. When the client exits, the server is stopped and the job ends.">
  </picture>
</p>

<p align="center">
  <sub>One Slurm job runs both programs: the client starts once the server answers, and the server is stopped when the client is done.</sub>
</p>

## Try it without a cluster

A worker can fail if it connects while Redis is still starting. You can
check what the worker waits for before running either service.

[Install the CLI](https://nicolasschuler.github.io/hpc-compose/installation.html) (0.5.0 or later) on Linux or macOS
(for example with `brew install NicolasSchuler/tap/hpc-compose`).
Download the Redis example into a new folder:

```bash
mkdir redis-demo && cd redis-demo
curl -fsSLo compose.yaml https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/v0.5.3/examples/app-redis-worker.yaml
```

Then preview it:

```bash
hpc-compose --offline plan -f compose.yaml --tree --quiet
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

**[Read the plan step by step →](https://nicolasschuler.github.io/hpc-compose/offline-preview.html)**

## Run on a cluster

[Start with a short CPU job](https://nicolasschuler.github.io/hpc-compose/quickstart.html) that prints
`Hello from Slurm!` and exits. Submission can use compute quota.

- [Why hpc-compose (vs. hand-written sbatch)](https://nicolasschuler.github.io/hpc-compose/why-hpc-compose.html#compared-with-a-hand-written-sbatch-script)
  shows the same job written both ways.
- [Move from an sbatch script](https://nicolasschuler.github.io/hpc-compose/sbatch-migration.html#move-from-an-sbatch-script) you already have.
- [Adapt a Docker Compose file](https://nicolasschuler.github.io/hpc-compose/docker-compose-migration.html) to your cluster.
- [Choose a workload](https://nicolasschuler.github.io/hpc-compose/examples.html) such as model serving, distributed
  training or a notebook.
- [Watch a job](https://nicolasschuler.github.io/hpc-compose/watch.html),
  [diagnose a failure](https://nicolasschuler.github.io/hpc-compose/troubleshooting.html) or
  [compare two runs](https://nicolasschuler.github.io/hpc-compose/compare-runs.html).

## Will it fit my cluster?

Submit from a Linux Slurm host with shared storage and
[Pyxis/Enroot, Apptainer, Singularity or host software](https://nicolasschuler.github.io/hpc-compose/support-matrix.html).
Services share one allocation. If you use Docker builds, published ports or
custom networks, check the [migration guide](https://nicolasschuler.github.io/hpc-compose/docker-compose-migration.html) first.

## Project

[Get help](https://nicolasschuler.github.io/hpc-compose/faq.html) · [Manual for this checkout](docs/src/SUMMARY.md) ·
[llms.txt](llms.txt) ·
[Releases](https://github.com/NicolasSchuler/hpc-compose/releases) ·
[Contribute](CONTRIBUTING.md) · [Security](SECURITY.md) ·
[MIT license](LICENSE) · [Brand assets](https://nicolasschuler.github.io/hpc-compose/brand-assets.html)

<details>
<summary>Cite hpc-compose</summary>

If you use hpc-compose in research, please cite the version you ran.
GitHub’s **Cite this repository** menu uses [`CITATION.cff`](CITATION.cff).

```bibtex
@software{schuler_hpc_compose_2026,
  author = {Schuler, Nicolas and Scotti, Vincenzo and Mirandola, Raffaela},
  title = {hpc-compose},
  version = {0.5.4},
  doi = {10.5281/zenodo.25294788},
  year = {2026},
  publisher = {Karlsruhe Institute of Technology (KIT)},
  url = {https://github.com/NicolasSchuler/hpc-compose}
}
```

</details>
