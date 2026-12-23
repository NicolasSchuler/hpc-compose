# Full example files

> Reading this page on GitHub? Browse the raw YAML files directly in [`examples/`](https://github.com/NicolasSchuler/hpc-compose/tree/main/examples). GitHub shows include directives here instead of the YAML.

Every YAML file below comes from the [examples directory](https://github.com/NicolasSchuler/hpc-compose/tree/main/examples). Start with [Choose an example](examples.md) if you want help picking one by hardware, runtime, or workload.

- **Shared cache placeholder:** Many examples use `${CACHE_DIR:-/cluster/shared/hpc-compose-cache}`, which uses your `CACHE_DIR` environment variable if set (or falls back to the placeholder path). Set `export CACHE_DIR=/path/to/your/shared-cache` before submitting.
- **Companion files:** Examples that mount local folders (such as `dev-python-app`, `llama-uv-worker`, `vllm-uv-worker`, `llm-curl-workflow`, or `secrets-hf-token`) require those companion files next to the YAML. Clone the repository or copy the matching folder alongside the file.

## Jump by category

- **Starters:** [Minimal Batch](#minimal-batch) · [Static Checks](#static-checks) · [App Redis Worker](#app-redis-worker) · [LLM Curl Workflow Workdir](#llm-curl-workflow-workdir) · [Training Resume](#training-resume)
- **Dev & dependencies:** [Dev Python App](#dev-python-app) · [Dev Python Smoke](#dev-python-smoke) · [Env File](#env-file) · [Jupyter](#jupyter) · [Healthcheck Compat](#healthcheck-compat) · [Restart Policy](#restart-policy) · [Secrets HF Token](#secrets-hf-token)
- **Model serving & eval:** [LLM Curl Workflow](#llm-curl-workflow) · [Llama App](#llama-app) · [Llama UV Worker](#llama-uv-worker) · [HF Stage Model](#hf-stage-model) · [vLLM OpenAI](#vllm-openai) · [vLLM UV Worker](#vllm-uv-worker) · [Eval Harness](#eval-harness)
- **Training & checkpoints:** [Cuda Probe](#cuda-probe) · [Fairseq Preprocess](#fairseq-preprocess) · [Training Checkpoints](#training-checkpoints) · [Training TensorBoard](#training-tensorboard) · [Preemptible Checkpoint](#preemptible-checkpoint)
- **Distributed & MPI:** [MPI Hello](#mpi-hello) · [MPI PMIx v4 Host MPI](#mpi-pmix-v4-host-mpi) · [Multi-Node MPI](#multi-node-mpi) · [Multi-Node Partitioned](#multi-node-partitioned) · [NCCL Tests](#nccl-tests) · [Multi-Node Torchrun](#multi-node-torchrun) · [Multi-Node DeepSpeed](#multi-node-deepspeed) · [Multi-Node Accelerate](#multi-node-accelerate) · [Multi-Node Horovod](#multi-node-horovod) · [Multi-Node JAX](#multi-node-jax)
- **Schedulers & worker pools:** [Ray Symmetric](#ray-symmetric) · [Ray Head Workers](#ray-head-workers) · [Dask Scheduler Workers](#dask-scheduler-workers) · [Spark Standalone](#spark-standalone) · [Flux Nested](#flux-nested)
- **Data pipelines & Slurm options:** [Postgres ETL](#postgres-etl) · [Nextflow Bridge](#nextflow-bridge) · [Snakemake Bridge](#snakemake-bridge) · [Multi-Stage Pipeline](#multi-stage-pipeline) · [Pipeline DAG](#pipeline-dag) · [Array Sweep Lite](#array-sweep-lite) · [Deps And Assert](#deps-and-assert) · [Notify Mail](#notify-mail) · [Reservation Licenses](#reservation-licenses) · [Profiler Overlay](#profiler-overlay)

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

## Related Docs

- [Choose an example](examples.md)
- [Plan your workflow](task-guide.md)
- [Your first cluster job](quickstart.md)
- [YAML fields](spec-reference.md)
