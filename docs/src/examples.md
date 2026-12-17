# Choose an example

Pick the example closest to your workload. If this is your first visit to a cluster, start with [your first cluster job](quickstart.md) before requesting GPUs or multiple nodes. You can [preview any example offline](offline-preview.md) without a cluster account.

## Five places to start

| Example | Hardware | Runtime | What it teaches |
| --- | --- | --- | --- |
| [`minimal-batch.yaml`](#minimal-batchyaml) | 1 CPU node | `pyxis` (or any) | Smallest possible container job; prints `Hello from Slurm!`. |
| [`static-checks.yaml`](#static-checksyaml) | 1 CPU node | `host` (no container) | Two-stage job using cluster software directly, with zero container setup. |
| [`app-redis-worker.yaml`](#app-redis-workeryaml) | 1 CPU node | `pyxis` | Two cooperating services with a TCP readiness check and `service_healthy`. |
| [`llm-curl-workflow-workdir.yaml`](#llm-curl-workflow-workdiryaml) | 1 GPU node | `pyxis` | Serving a local GGUF model and calling it from a client that ends the job. |
| [`training-resume.yaml`](#training-resumeyaml) | 1 GPU node | `pyxis` | Saving checkpoints and resuming cleanly in a follow-up job. |

To try any example without cloning the repository, save its YAML from [Full example files](example-source.md) (or from the [examples directory](https://github.com/NicolasSchuler/hpc-compose/tree/main/examples)) as `compose.yaml` and preview it offline:

```bash
hpc-compose --offline validate -f compose.yaml --quiet
hpc-compose --offline plan -f compose.yaml --tree --quiet
```

Examples that mount adjacent code or model files (noted below) expect the companion folder alongside the YAML; for those, clone the repository (`git clone https://github.com/NicolasSchuler/hpc-compose.git`) or copy both the YAML and its companion folder.

### `minimal-batch.yaml`

[Run one Python command](example-source.md#minimal-batch) to check a CPU allocation and your [runtime backend](runtime-backends.md). Look for `[app] Hello from Slurm!` in the service log. If your cluster uses Apptainer or host software instead of Pyxis, adjust `runtime.backend` first.

<a name="static-checks-example"></a>

### `static-checks.yaml`

[Run two sequential host commands](example-source.md#static-checks) with `runtime.backend: host` (no container image or cache directory needed). Both stages ask for two CPUs, the second waits for the first to exit successfully (`service_completed_successfully`), and `OMP_NUM_THREADS` matches its CPU request. It is also a clean example of passing `hpc-compose --offline lint` with zero findings.

### `app-redis-worker.yaml`

[Start a worker when Redis is ready](example-source.md#app-redis-worker). The worker waits for Redis to accept connections on port `6379`, sends `PING`, and increments a counter. With the default runtime, you need [Pyxis/Enroot](runtime-backends.md) and a shared `CACHE_DIR`. Look for `PONG` followed by increasing numbers in `worker.log`. The worker runs until you stop it with `hpc-compose cancel` or the time limit expires.

### `llm-curl-workflow-workdir.yaml`

[Send a request to a model server](example-source.md#llm-curl-workflow-workdir) inside one GPU allocation. Place a quantized `.gguf` model file at `$HOME/models/model.gguf` and set a shared `CACHE_DIR`. Check `curl_client.log` for the JSON response; the job ends automatically when the client finishes (`slurm.complete_on`).

### `training-resume.yaml`

[Resume training from a saved epoch](example-source.md#training-resume). Point `slurm.resume.path` and `CACHE_DIR` at shared directories. Checkpoints export to `results/<job-id>/`, and a subsequent run picks up from the saved resume state.

## Development and service dependencies

- [dev-python-app.yaml](example-source.md#dev-python-app) *(CPU, needs `./dev-python-app`)* — mounts Python source at runtime and installs dependencies once via `prepare.commands` for fast iteration.
- [dev-python-smoke.yaml](example-source.md#dev-python-smoke) *(CPU, needs `./dev-python-app`)* — runs a finite smoke test of that app.
- [env-file.yaml](example-source.md#env-file) *(CPU)* — shows how multiple `env_file` files and inline `environment` values merge.
- [jupyter.yaml](example-source.md#jupyter) *(GPU)* — starts JupyterLab on a GPU node and checks the log for readiness. Set a private `JUPYTER_TOKEN` before submitting (the fallback `change-me` is public). See [Start a notebook or IDE](notebook.md).
- [healthcheck-compat.yaml](example-source.md#healthcheck-compat) *(CPU)* — replaces a Docker Compose `nc -z` health check with TCP `readiness` and `service_healthy`.
- [restart-policy.yaml](example-source.md#restart-policy) *(CPU)* — limits automatic retries when a service fails repeatedly (`failure_policy`).
- [secrets-hf-token.yaml](example-source.md#secrets-hf-token) *(CPU, needs `./secrets/hf-token.txt`)* — loads a token from a file and fails fast if the value is missing or empty.

## Model serving and evaluation

- [llm-curl-workflow.yaml](example-source.md#llm-curl-workflow) *(GPU, repo checkout)* — runs a `llama.cpp` server and `curl` client using a repository-local model path.
- [llama-app.yaml](example-source.md#llama-app) *(GPU)* — mounts model files for a GPU server and a dependent app.
- [llama-uv-worker.yaml](example-source.md#llama-uv-worker) *(GPU, needs `./llama-uv-worker`)* — pairs `llama.cpp` with a Python worker managed by `uv`.
- [hf-stage-model.yaml](example-source.md#hf-stage-model) *(GPU)* — stages a pinned Hugging Face model inside the allocation.
- [vllm-openai.yaml](example-source.md#vllm-openai) *(GPU)* — serves a model via vLLM and ends the job when the Python client finishes.
- [vllm-uv-worker.yaml](example-source.md#vllm-uv-worker) *(GPU, needs `./vllm-uv-worker`)* — mounts a Python worker alongside vLLM.
- [eval-harness.yaml](example-source.md#eval-harness) *(GPU)* — waits for vLLM's HTTP health endpoint, runs `lm-eval-harness`, and exports the results directory.

Setup notes for companion folders: [model files](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/models/README.md), [the curl client](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/llm-curl/README.md), [the llama.cpp worker](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/llama-uv-worker/README.md), and [the vLLM worker](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/vllm-uv-worker/README.md).

## Training and checkpoints

- [cuda-probe.yaml](example-source.md#cuda-probe) *(1 GPU)* — checks GPU visibility and `nvidia-smi` on a compute node.
- [fairseq-preprocess.yaml](example-source.md#fairseq-preprocess) *(CPU)* — runs parallel CPU preprocessing.
- [training-checkpoints.yaml](example-source.md#training-checkpoints) *(GPU)* — writes checkpoints to a shared mount without automatic resume.
- [training-tensorboard.yaml](example-source.md#training-tensorboard) *(GPU)* — runs TensorBoard alongside training and exports event files.
- [preemptible-checkpoint.yaml](example-source.md#preemptible-checkpoint) *(GPU)* — combines a pre-walltime warning signal (`USR1`), checkpoints, and automatic Slurm requeue on preemption.

## Distributed workloads

These examples show how to launch multi-node frameworks inside one allocation. Make sure your training script and data live on shared storage visible to every node, and adjust node/GPU counts to fit your cluster (for instance, `multi-node-torchrun.yaml` expects `train.py` and requests 2 nodes × 4 GPUs).

- [mpi-hello.yaml](example-source.md#mpi-hello) *(MPI, CPU)* — runs a minimal MPI job via `slurm.mpi`.
- [mpi-pmix-v4-host-mpi.yaml](example-source.md#mpi-pmix-v4-host-mpi) *(MPI, containers)* — uses PMIx with host MPI libraries bound into containers.
- [multi-node-mpi.yaml](example-source.md#multi-node-mpi) *(Multi-node, MPI)* — runs a helper on the primary node alongside MPI workers across the allocation.
- [multi-node-partitioned.yaml](example-source.md#multi-node-partitioned) *(Multi-node)* — assigns explicit node ranges to different services via `slurm.placement`.
- [nccl-tests.yaml](example-source.md#nccl-tests) *(Multi-node, GPU)* — tests multi-GPU communication with MPI and NCCL all-reduce.
- [multi-node-torchrun.yaml](example-source.md#multi-node-torchrun) *(Multi-node, GPU)* — launches PyTorch `torchrun` with the primary node as rendezvous host.
- [multi-node-deepspeed.yaml](example-source.md#multi-node-deepspeed) *(Multi-node, GPU)* — launches DeepSpeed across nodes without SSH.
- [multi-node-accelerate.yaml](example-source.md#multi-node-accelerate) *(Multi-node, GPU)* — runs Hugging Face Accelerate across nodes.
- [multi-node-horovod.yaml](example-source.md#multi-node-horovod) *(Multi-node, GPU)* — launches one Horovod rank per GPU through Slurm MPI.
- [multi-node-jax.yaml](example-source.md#multi-node-jax) *(Multi-node, GPU)* — configures the coordinator address for distributed JAX.

## Schedulers and worker pools

- [ray-symmetric.yaml](example-source.md#ray-symmetric) *(Multi-node)* — starts Ray with `symmetric-run` inside one allocation.
- [ray-head-workers.yaml](example-source.md#ray-head-workers) *(Multi-node)* — configures a Ray head node and separate workers explicitly.
- [dask-scheduler-workers.yaml](example-source.md#dask-scheduler-workers) *(Multi-node)* — runs a Dask scheduler on the primary node with workers across the allocation.
- [spark-standalone.yaml](example-source.md#spark-standalone) *(Multi-node)* — starts a Spark master and workers, then submits an application.
- [flux-nested.yaml](example-source.md#flux-nested) *(Multi-node, host)* — runs a nested Flux scheduler inside a Slurm allocation.

## Data pipelines and Slurm options

- [postgres-etl.yaml](example-source.md#postgres-etl) *(CPU)* — runs a Python ETL worker alongside PostgreSQL.
- [nextflow-bridge.yaml](example-source.md#nextflow-bridge) *(CPU)* — tracks a Nextflow workflow.
- [snakemake-bridge.yaml](example-source.md#snakemake-bridge) *(CPU)* — tracks a Snakemake workflow.
- [multi-stage-pipeline.yaml](example-source.md#multi-stage-pipeline) *(CPU)* — passes files between two stages through the shared `/hpc-compose/job` directory.
- [pipeline-dag.yaml](example-source.md#pipeline-dag) *(CPU)* — chains preprocessing, training, and postprocessing with `service_completed_successfully`.
- [array-sweep-lite.yaml](example-source.md#array-sweep-lite) *(Slurm array)* — selects per-task inputs using `SLURM_ARRAY_TASK_ID`.
- [deps-and-assert.yaml](example-source.md#deps-and-assert) *(Slurm dependency)* — waits for a previous job ID and checks output files with `assert:`.
- [notify-mail.yaml](example-source.md#notify-mail) *(CPU)* — asks Slurm to email you on job state changes.
- [reservation-licenses.yaml](example-source.md#reservation-licenses) *(CPU)* — requests a Slurm reservation and software licenses.
- [profiler-overlay.yaml](example-source.md#profiler-overlay) *(Overlay)* — extends `minimal-batch.yaml` and adds `services.app.wrap` to run under a profiler without duplicating the command.

## Adapt an example for your own job

1. Copy the YAML from [Full example files](example-source.md) (or clone the repository if the example uses companion code or data directories).
2. Update `image:`, `command:` / `script:`, `environment:`, and `volumes:`. Put changing source code in `volumes:` and slow-changing dependencies in `prepare.commands`. Pin floating `:latest` tags by version or digest if `lint` reports [`HPC007`](lint-rules.md).
3. Adjust `slurm:` resources (time, memory, CPUs, GPUs, partition, account, and shared `cache_dir`) and [node placement](task-guide.md#2-choose-the-node-layout-topology) for your cluster.
4. [Preview the plan offline](offline-preview.md), check cluster readiness with `hpc-compose preflight`, and [submit the job](runbook.md).

## Related Docs

- [Full example files](example-source.md)
- [Plan your workflow](task-guide.md)
- [Choose a runtime](runtime-backends.md)
- [Adapt Docker Compose](docker-compose-migration.md)
- [YAML fields](spec-reference.md)
- [Submit a job](runbook.md)
