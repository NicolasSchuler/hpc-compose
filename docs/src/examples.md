# Choose an example

Pick the example closest to your workload. For a first visit to a cluster,
[run one small job](quickstart.md) before requesting more resources. You can
[preview a plan offline](offline-preview.md) without a cluster account.

## Four places to start

### `minimal-batch.yaml`

[Run one Python command](example-source.md#minimal-batch) to check a CPU
allocation and the selected runtime. Look for `[app] Hello from Slurm!` in
the service log.

### `app-redis-worker.yaml`

[Start a worker when Redis is ready](example-source.md#app-redis-worker).
The worker waits for a TCP connection on port 6379, then runs `PING` and
increments a counter. With the default runtime, you need Pyxis, Enroot and
a shared `CACHE_DIR`. Look for `PONG` followed by increasing numbers in
`worker.log`. The worker runs until stopped or the time limit expires.

### `llm-curl-workflow-workdir.yaml`

[Send a request to a model server](example-source.md#llm-curl-workflow-workdir)
in the same GPU allocation. Supply a GGUF model at `$HOME/models/model.gguf`
and a shared `CACHE_DIR`. Check `curl_client.log` for the JSON response.
The job ends when the client finishes.

### `training-resume.yaml`

[Resume training from a saved epoch](example-source.md#training-resume).
Choose shared directories for `slurm.resume.path` and `CACHE_DIR`.
Checkpoints are exported to `results/<job-id>/`. A later attempt reads the
saved state from the resume directory.

## Development and service dependencies

- [dev-python-app.yaml](example-source.md#dev-python-app) mounts Python source and prepares dependencies separately for fast iteration.
- [dev-python-smoke.yaml](example-source.md#dev-python-smoke) runs a finite test of that app.
- [env-file.yaml](example-source.md#env-file) shows how multiple environment files and inline values interact.
- [jupyter.yaml](example-source.md#jupyter) starts JupyterLab on a GPU node and checks the log for readiness. Set a fresh, private `JUPYTER_TOKEN` before submitting. The fallback `change-me` is public. See the [notebook guide](notebook.md).
- [healthcheck-compat.yaml](example-source.md#healthcheck-compat) translates supported Compose `nc` and `curl` health checks into readiness conditions.
- [restart-policy.yaml](example-source.md#restart-policy) limits restarts when a service fails repeatedly.
- [secrets-hf-token.yaml](example-source.md#secrets-hf-token) loads a token from a file and rejects a missing or empty value.

## Model serving and evaluation

- [llm-curl-workflow.yaml](example-source.md#llm-curl-workflow) runs the server and curl client from a checkout using a repository-local model.
- [llama-app.yaml](example-source.md#llama-app) mounts model files for a GPU service and a dependent app.
- [llama-uv-worker.yaml](example-source.md#llama-uv-worker) pairs llama.cpp with a Python worker launched by uv.
- [hf-stage-model.yaml](example-source.md#hf-stage-model) downloads a pinned Hugging Face model inside the allocation.
- [vllm-openai.yaml](example-source.md#vllm-openai) serves a model through vLLM and ends the job when the Python client finishes.
- [vllm-uv-worker.yaml](example-source.md#vllm-uv-worker) mounts the source of a Python worker alongside vLLM.
- [eval-harness.yaml](example-source.md#eval-harness) waits for the vLLM health endpoint, runs lm-eval-harness and exports the contents of the results directory.

See the setup notes for [model files](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/models/README.md),
[the curl client](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/llm-curl/README.md),
[the llama.cpp worker](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/llama-uv-worker/README.md)
and [the vLLM worker](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/vllm-uv-worker/README.md).

## Training and checkpoints

- [cuda-probe.yaml](example-source.md#cuda-probe) checks device files and `nvidia-smi` on a GPU node.
- [fairseq-preprocess.yaml](example-source.md#fairseq-preprocess) prepares NLP data with parallel CPU workers.
- [training-checkpoints.yaml](example-source.md#training-checkpoints) writes checkpoints to a shared mount without automatic resume.
- [training-tensorboard.yaml](example-source.md#training-tensorboard) runs TensorBoard alongside training and exports event files.
- [preemptible-checkpoint.yaml](example-source.md#preemptible-checkpoint) combines a warning signal, checkpoints and requeue on preemption.

## Distributed workloads

The training examples show how to launch your own code. Make the training
script and data available on every participating node. Check that the image
includes the launcher and adjust the requested nodes and GPUs to match your
cluster. For example, the torchrun file calls `train.py` and requests four
GPUs on each of two nodes.

- [mpi-hello.yaml](example-source.md#mpi-hello) runs a small MPI program using `slurm.mpi`.
- [mpi-pmix-v4-host-mpi.yaml](example-source.md#mpi-pmix-v4-host-mpi) uses PMIx with host MPI libraries in containers.
- [multi-node-mpi.yaml](example-source.md#multi-node-mpi) runs a helper on the primary node and MPI across the allocation.
- [multi-node-partitioned.yaml](example-source.md#multi-node-partitioned) assigns node ranges to services and shares selected nodes.
- [nccl-tests.yaml](example-source.md#nccl-tests) exercises GPU communication with MPI and NCCL all-reduce.
- [multi-node-torchrun.yaml](example-source.md#multi-node-torchrun) launches PyTorch with the primary node as the rendezvous point.
- [multi-node-deepspeed.yaml](example-source.md#multi-node-deepspeed) launches DeepSpeed across nodes without SSH.
- [multi-node-accelerate.yaml](example-source.md#multi-node-accelerate) runs Hugging Face Accelerate on several machines.
- [multi-node-horovod.yaml](example-source.md#multi-node-horovod) launches one Horovod rank per GPU through Slurm MPI.
- [multi-node-jax.yaml](example-source.md#multi-node-jax) configures the coordinator for distributed JAX.

## Schedulers and worker pools

- [ray-symmetric.yaml](example-source.md#ray-symmetric) starts Ray with `symmetric-run` inside one allocation.
- [ray-head-workers.yaml](example-source.md#ray-head-workers) configures the Ray head and workers explicitly.
- [dask-scheduler-workers.yaml](example-source.md#dask-scheduler-workers) runs a scheduler on the primary node with Dask workers.
- [spark-standalone.yaml](example-source.md#spark-standalone) starts the Spark master and workers, then submits an application.
- [flux-nested.yaml](example-source.md#flux-nested) runs a nested Flux scheduler.

## Data pipelines and Slurm options

- [postgres-etl.yaml](example-source.md#postgres-etl) runs a Python data processing job with PostgreSQL.
- [nextflow-bridge.yaml](example-source.md#nextflow-bridge) tracks a Nextflow run.
- [snakemake-bridge.yaml](example-source.md#snakemake-bridge) tracks a Snakemake run.
- [multi-stage-pipeline.yaml](example-source.md#multi-stage-pipeline) passes files between two stages through the shared job mount.
- [pipeline-dag.yaml](example-source.md#pipeline-dag) waits for successful completion between preprocessing, training and postprocessing.
- [array-sweep-lite.yaml](example-source.md#array-sweep-lite) selects inputs using the Slurm array task ID.
- [deps-and-assert.yaml](example-source.md#deps-and-assert) waits for an earlier job and checks the resulting artifacts.
- [notify-mail.yaml](example-source.md#notify-mail) asks Slurm to send email when job state changes.
- [reservation-licenses.yaml](example-source.md#reservation-licenses) requests a reservation and software licenses.
- [profiler-overlay.yaml](example-source.md#profiler-overlay) extends `minimal-batch.yaml` and adds `services.app.wrap` to run under a profiler without duplicating the base command.

## Static Checks Example

[static-checks.yaml](example-source.md#static-checks) runs two short commands
with the host runtime. Both ask for two CPUs, but the second waits for the
first to finish successfully. Their CPU requests never overlap. The second
stage sets `OMP_NUM_THREADS` to match its CPU request.

From the repository root, check the example without contacting Slurm.

```bash
hpc-compose --offline validate -f examples/static-checks.yaml --quiet
hpc-compose --offline lint --format json -f examples/static-checks.yaml
hpc-compose --offline plan -f examples/static-checks.yaml --quiet
```

An empty `findings` array means no supported rule found a mismatch. Read
`limitations` for comparisons the CLI could not make, such as omitted GPU
requests. See [what static checks establish](cli-reference.md#what-static-resource-checks-establish).

## Adapt an example

1. Open the full YAML from the links above or find it in the
   [examples directory](https://github.com/NicolasSchuler/hpc-compose/tree/main/examples).
   Keep adjacent source trees, environment files and model files with it.
   Copying the YAML alone can break relative paths.
2. Set your images, commands, environment and volumes. Mount changing code and
   use `prepare.commands` for dependencies. Pin floating image tags
   by version or digest if lint reports `HPC007`.
3. Check service dependencies and [node placement](task-guide.md#2-choose-the-topology).
   Set shared paths, resources, modules and network options for your site.
4. [Preview the plan](offline-preview.md) and check the runtime before
   [submitting the job](runbook.md).

## Related Docs

- [Plan your workflow](task-guide.md)
- [Adapt Docker Compose](docker-compose-migration.md)
- [YAML fields](spec-reference.md)
- [Run and monitor a job](runbook.md)
- [Watch services and logs](watch.md)
