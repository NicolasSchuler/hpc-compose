# Full example files

Each file comes from the [examples directory](https://github.com/NicolasSchuler/hpc-compose/tree/main/examples).
Use the [examples guide](examples.md) to choose one and check its requirements.
If you are reading the Markdown on GitHub, follow the directory link to see
the YAML. The built manual includes the files below.

Some examples use `${CACHE_DIR:-/cluster/shared/hpc-compose-cache}`. Set
`CACHE_DIR` to an approved shared directory before running those examples.
Others use your [configured cache](files-and-directories.md#cache-directory).
Check the path from the login and compute nodes.

## App Redis Worker

Source: `examples/app-redis-worker.yaml`

```yaml
{{#include ../../examples/app-redis-worker.yaml}}
```

## Dev Python App

Source: `examples/dev-python-app.yaml`

```yaml
{{#include ../../examples/dev-python-app.yaml}}
```

## Dev Python Smoke

Source: `examples/dev-python-smoke.yaml`

```yaml
{{#include ../../examples/dev-python-smoke.yaml}}
```

## Env File

Source: `examples/env-file.yaml`

```yaml
{{#include ../../examples/env-file.yaml}}
```

## Fairseq Preprocess

Source: `examples/fairseq-preprocess.yaml`

```yaml
{{#include ../../examples/fairseq-preprocess.yaml}}
```

## HF Stage Model

Source: `examples/hf-stage-model.yaml`

```yaml
{{#include ../../examples/hf-stage-model.yaml}}
```

## Jupyter

Source: `examples/jupyter.yaml`

```yaml
{{#include ../../examples/jupyter.yaml}}
```

## Llama App

Source: `examples/llama-app.yaml`

```yaml
{{#include ../../examples/llama-app.yaml}}
```

## Llama UV Worker

Source: `examples/llama-uv-worker.yaml`

```yaml
{{#include ../../examples/llama-uv-worker.yaml}}
```

## LLM Curl Workflow

Source: `examples/llm-curl-workflow.yaml`

```yaml
{{#include ../../examples/llm-curl-workflow.yaml}}
```

## LLM Curl Workflow Workdir

Source: `examples/llm-curl-workflow-workdir.yaml`

```yaml
{{#include ../../examples/llm-curl-workflow-workdir.yaml}}
```

## Minimal Batch

Source: `examples/minimal-batch.yaml`

```yaml
{{#include ../../examples/minimal-batch.yaml}}
```

## MPI Hello

Source: `examples/mpi-hello.yaml`

```yaml
{{#include ../../examples/mpi-hello.yaml}}
```

## MPI PMIx v4 Host MPI

Source: `examples/mpi-pmix-v4-host-mpi.yaml`

```yaml
{{#include ../../examples/mpi-pmix-v4-host-mpi.yaml}}
```

## Multi Node MPI

Source: `examples/multi-node-mpi.yaml`

```yaml
{{#include ../../examples/multi-node-mpi.yaml}}
```

## Multi Node Partitioned

Source: `examples/multi-node-partitioned.yaml`

```yaml
{{#include ../../examples/multi-node-partitioned.yaml}}
```

## Multi Node Torchrun

Source: `examples/multi-node-torchrun.yaml`

```yaml
{{#include ../../examples/multi-node-torchrun.yaml}}
```

## Multi Node Deepspeed

Source: `examples/multi-node-deepspeed.yaml`

```yaml
{{#include ../../examples/multi-node-deepspeed.yaml}}
```

## Multi Node Accelerate

Source: `examples/multi-node-accelerate.yaml`

```yaml
{{#include ../../examples/multi-node-accelerate.yaml}}
```

## Multi Node Horovod

Source: `examples/multi-node-horovod.yaml`

```yaml
{{#include ../../examples/multi-node-horovod.yaml}}
```

## Multi Node Jax

Source: `examples/multi-node-jax.yaml`

```yaml
{{#include ../../examples/multi-node-jax.yaml}}
```

## NCCL Tests

Source: `examples/nccl-tests.yaml`

```yaml
{{#include ../../examples/nccl-tests.yaml}}
```

## Ray Symmetric

Source: `examples/ray-symmetric.yaml`

```yaml
{{#include ../../examples/ray-symmetric.yaml}}
```

## Ray Head Workers

Source: `examples/ray-head-workers.yaml`

```yaml
{{#include ../../examples/ray-head-workers.yaml}}
```

## Dask Scheduler Workers

Source: `examples/dask-scheduler-workers.yaml`

```yaml
{{#include ../../examples/dask-scheduler-workers.yaml}}
```

## Spark Standalone

Source: `examples/spark-standalone.yaml`

```yaml
{{#include ../../examples/spark-standalone.yaml}}
```

## Flux Nested

Source: `examples/flux-nested.yaml`

```yaml
{{#include ../../examples/flux-nested.yaml}}
```

## Nextflow Bridge

Source: `examples/nextflow-bridge.yaml`

```yaml
{{#include ../../examples/nextflow-bridge.yaml}}
```

## Snakemake Bridge

Source: `examples/snakemake-bridge.yaml`

```yaml
{{#include ../../examples/snakemake-bridge.yaml}}
```

## Multi Stage Pipeline

Source: `examples/multi-stage-pipeline.yaml`

```yaml
{{#include ../../examples/multi-stage-pipeline.yaml}}
```

## Pipeline DAG

Source: `examples/pipeline-dag.yaml`

```yaml
{{#include ../../examples/pipeline-dag.yaml}}
```

## Postgres ETL

Source: `examples/postgres-etl.yaml`

```yaml
{{#include ../../examples/postgres-etl.yaml}}
```

## Restart Policy

Source: `examples/restart-policy.yaml`

```yaml
{{#include ../../examples/restart-policy.yaml}}
```

## Training Checkpoints

Source: `examples/training-checkpoints.yaml`

```yaml
{{#include ../../examples/training-checkpoints.yaml}}
```

## Training Resume

Source: `examples/training-resume.yaml`

```yaml
{{#include ../../examples/training-resume.yaml}}
```

## Training Tensorboard

Source: `examples/training-tensorboard.yaml`

```yaml
{{#include ../../examples/training-tensorboard.yaml}}
```

## vLLM OpenAI

Source: `examples/vllm-openai.yaml`

```yaml
{{#include ../../examples/vllm-openai.yaml}}
```

## vLLM UV Worker

Source: `examples/vllm-uv-worker.yaml`

```yaml
{{#include ../../examples/vllm-uv-worker.yaml}}
```

## Eval Harness

Source: `examples/eval-harness.yaml`

```yaml
{{#include ../../examples/eval-harness.yaml}}
```

## Cuda Probe

Source: `examples/cuda-probe.yaml`

```yaml
{{#include ../../examples/cuda-probe.yaml}}
```

## Array Sweep Lite

Source: `examples/array-sweep-lite.yaml`

```yaml
{{#include ../../examples/array-sweep-lite.yaml}}
```

## Notify Mail

Source: `examples/notify-mail.yaml`

```yaml
{{#include ../../examples/notify-mail.yaml}}
```

## Healthcheck Compat

Source: `examples/healthcheck-compat.yaml`

```yaml
{{#include ../../examples/healthcheck-compat.yaml}}
```

## Secrets HF Token

Source: `examples/secrets-hf-token.yaml`

```yaml
{{#include ../../examples/secrets-hf-token.yaml}}
```

## Deps And Assert

Source: `examples/deps-and-assert.yaml`

```yaml
{{#include ../../examples/deps-and-assert.yaml}}
```

## Reservation Licenses

Source: `examples/reservation-licenses.yaml`

```yaml
{{#include ../../examples/reservation-licenses.yaml}}
```

## Preemptible Checkpoint

Source: `examples/preemptible-checkpoint.yaml`

```yaml
{{#include ../../examples/preemptible-checkpoint.yaml}}
```

## Static Checks

Source: `examples/static-checks.yaml`

```yaml
{{#include ../../examples/static-checks.yaml}}
```

## Profiler Overlay

Source: `examples/profiler-overlay.yaml`

```yaml
{{#include ../../examples/profiler-overlay.yaml}}
```
