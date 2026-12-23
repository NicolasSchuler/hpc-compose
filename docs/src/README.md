# Run multiple services in one Slurm job

Describe the programs your job needs in one short YAML file. hpc-compose turns it into a single [Slurm](glossary.md#slurm) job: it starts them in the right order, waits until each one answers, stops helpers when the main program ends, and records what ran and what it cost. You can check the plan on your laptop before you spend any compute time.<br><br>
For researchers and engineers on Slurm clusters whose job is really two or three programs that must cooperate — a model server and the benchmark that queries it, a database and its workers, a training run and its metrics sidecar.

[Install the CLI](installation.md) [Your first cluster job](quickstart.md)

<div class="receipt-hero">
<p class="receipt-hero-tagline">Every job leaves a receipt.</p>
<div>

**You write** `compose.yaml`

```yaml
services:
  vllm:
    image: vllm/vllm-openai:v0.6.3
    readiness:
      type: http
      url: http://127.0.0.1:8000/health
    script: vllm serve Qwen/Qwen2.5-3B-Instruct
  client:
    image: python:3.11-slim
    depends_on:
      vllm:
        condition: service_healthy
    script: lm_eval --tasks gsm8k
slurm:
  gpus: 1
  metrics: true
  complete_on: [client]
```

</div>
<p class="receipt-hero-arrow">one Slurm job</p>
<div>

**You get back** a run receipt

[![Run receipt: vllm stopped after 2m 07s, client ran 1m 05s. GPU energy 6.14 Wh, GPU idle 45s (37s expected), telemetry uptime 96.8%.](images/receipt-on-navy.svg)](run-receipt.md)

</div>
</div>

<div>

GPU idle 45 s, 37 s of it the planned model load. The sampler saw 96.8 % of the run, so the totals are close to exact.

<picture class="diagram">
  <source media="(prefers-color-scheme: dark)" srcset="images/service-lanes-dark.svg">
  <img src="images/service-lanes-light.svg" width="960" height="320" alt="Two services inside one Slurm job. The server starts first. The client waits until the server's readiness check passes, then runs. When the client exits, the server is stopped and the job ends.">
</picture>

One Slurm job runs both programs: the client starts once the server answers, and the server is stopped when the client is done. Used to doing this by hand? See [Why hpc-compose](why-hpc-compose.md#compared-with-a-hand-written-sbatch-script) for the same job written both ways, or [Move from an sbatch script](sbatch-migration.md). New to Slurm? Read [Slurm and container basics](slurm-container-basics.md) (5-minute intro).

<a name="preview-a-job-offline"></a>

</div>

## Try it without a cluster

<div class="overview-col-1">

Download the Redis example into a new folder, then run the plan command there
with hpc-compose 0.5.0 or later. The worker waits for Redis to accept
connections on port 6379.

```bash
mkdir redis-demo && cd redis-demo
curl -fsSLo compose.yaml https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/v0.5.3/examples/app-redis-worker.yaml
```

</div>

A [`cache miss`](glossary.md#cache-miss) is normal. This
[offline preview](glossary.md#offline-preview) won’t download images or
contact Slurm.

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

[CLI commands](cli-reference.md) · [YAML fields](spec-reference.md) ·
[Move from an sbatch script](sbatch-migration.md) ·
[Troubleshooting](troubleshooting.md) · [Glossary](glossary.md) ·
[FAQ](faq.md) · [For AI agents](ai-agent-setup.md) ·
[llms.txt](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/llms.txt)
