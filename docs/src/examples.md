# Examples

This page owns example selection: which repository example under `examples/` is
closest to a workload, what it demonstrates, and which prerequisites it assumes.
Before submitting the selected workload, use [Quickstart](quickstart.md) for the
canonical `minimal-batch` cluster smoke. After that smoke succeeds, return here
and adapt the chosen shape.

Start from a checked-in example in `examples/*.yaml` and inspect it in place so adjacent files and directories keep working.

## Start Here: The Four Promoted Examples

These four examples are the intended conversion funnel.

### `minimal-batch.yaml`

- Demonstrates: one service, no dependencies, no image prepare step
- Expected prerequisites: selected runtime backend plus ordinary Slurm resources
- Success signal: `hpc-compose logs --service app` prints `[app] Hello from Slurm!` from the `app` service log, `.hpc-compose/<job-id>/logs/app.log`

### `app-redis-worker.yaml`

- Demonstrates: multi-service startup ordering plus TCP readiness inside one allocation
- Expected prerequisites: a normal Slurm + Enroot submission host and shared `CACHE_DIR`
- Success signal: `worker.log` shows a successful Redis `PING` followed by repeated `INCR jobs` calls

### `llm-curl-workflow-workdir.yaml`

- Demonstrates: one GPU-backed LLM service plus one client service in the same job
- Expected prerequisites: a GGUF model at `$HOME/models/model.gguf`, a GPU-capable Slurm target, and shared `CACHE_DIR`
- Success signal: `curl_client.log` contains a JSON response from `/v1/chat/completions`

### `training-resume.yaml`

- Demonstrates: checkpoint export, resume-aware reruns, and attempt-aware training state
- Expected prerequisites: shared storage for `x-slurm.resume.path` plus shared `CACHE_DIR`
- Success signal: `results/<job-id>/` contains exported checkpoints and later attempts resume from the previously saved epoch

## Beginner Ladder

Use this ordering when you are new to the project:

| Stage | Start here | Why |
| --- | --- | --- |
| First spec and cluster run | `minimal-batch.yaml` | Smallest one-service shape; Quickstart owns the execution steps. |
| Single-node multi-service | `app-redis-worker.yaml` | Shows `depends_on` plus TCP readiness. |
| GPU or LLM serving | `llm-curl-workflow-workdir.yaml`, `llama-app.yaml`, or `vllm-openai.yaml` | Adds accelerator resources and service/client coordination. |
| Durable training | `training-checkpoints.yaml` or `training-resume.yaml` | Adds artifacts, checkpoints, and resume semantics. |
| Distributed launch | `multi-node-mpi.yaml`, `multi-node-torchrun.yaml`, or framework-specific examples below | Adds allocation-wide or explicitly placed multi-node services. |

## Static Checks Example

[`static-checks.yaml`](example-source.md#static-checks) is a finite host-backend
example with one two-CPU task in the allocation and the same explicit request
for each service. The work stage waits for the input stage to complete
successfully, so the static model does not count their requests concurrently.
Its explicit `OMP_NUM_THREADS: "2"` matches the work stage's CPU-per-task request.
Both stages only print a message; no container image or preparation step is
needed.

Inspect it without contacting Slurm:

```bash
hpc-compose --offline validate -f examples/static-checks.yaml
hpc-compose --offline lint --format json -f examples/static-checks.yaml
hpc-compose --offline plan --show-script -f examples/static-checks.yaml
```

An empty `findings` array means no supported rule found a mismatch. Read the
separate `limitations` array for unresolved comparisons, including omitted GPU
requests. See [static resource checks](cli-reference.md#what-static-resource-checks-establish)
for the analysis boundary. To run the example on a Slurm login node, configure
`CACHE_DIR` as shared storage and any required account or partition, run
preflight, then submit with `hpc-compose up -f examples/static-checks.yaml`.
The service logs print `Input stage completed successfully` followed by
`Work stage launched with OMP_NUM_THREADS=2`.

## Inspecting a Shipped Example

Validate and plan any shipped example in place before copying or editing it:

```bash
hpc-compose validate -f examples/env-file.yaml
hpc-compose plan --format json -f examples/env-file.yaml
```

Some repository examples reference adjacent env files, secret files, source trees, or models relative to their YAML path. When adapting one outside the checkout, copy the YAML and its referenced assets together into one directory; copying only the YAML to `compose.yaml` can change those relative paths.

A few public-image examples (`jupyter`, `vllm-uv-worker`, `dask-scheduler-workers`, `multi-node-horovod`, and `multi-node-jax`) intentionally reference floating upstream tags such as `:latest`, so a fresh copy pulls a current image without the docs pinning stale versions. `hpc-compose lint` flags this as advisory finding `HPC007`; for anything you keep, pin the image by version or digest as the finding recommends.

## Broader Example Matrix

The matrix below covers all 48 runnable examples under `examples/`. “Starter” marks general-purpose starting points; “Specialized” marks workload- or feature-specific specs best adapted from their `examples/` path with any adjacent assets preserved.

| Example | Category | Tags | What it demonstrates | When to start from it |
| --- | --- | --- | --- | --- |
| [`minimal-batch.yaml`](example-source.md#minimal-batch) | Starter | `beginner`, `batch`, `single-service` | Smallest single-service batch job. | You are new to hpc-compose and want the smallest possible file. |
| [`dev-python-app.yaml`](example-source.md#dev-python-app) | Starter | `dev`, `python`, `prepare`, `hot-reload` | Mounted source code plus x-runtime.prepare.commands for dependencies. | You want an iterative source-mounted development workflow. |
| [`dev-python-smoke.yaml`](example-source.md#dev-python-smoke) | Specialized | `test`, `python`, `dev`, `finite` | Finite test variant of the source-mounted Python app. | You want to test a development spec without a long-running process. |
| [`cuda-probe.yaml`](example-source.md#cuda-probe) | Specialized | `gpu`, `cuda`, `probe`, `nvidia-smi`, `diagnostics` | Lightweight compute-node GPU/CUDA probe: hostname, nvidia-smi, and device files. | You want a fast nvidia-smi check that GPU allocation works before any real training run. |
| [`env-file.yaml`](example-source.md#env-file) | Specialized | `env-file`, `compose-compat`, `env`, `environment` | Per-service env_file: (docker-compose compat) with list-order and inline precedence. | You are porting a docker-compose.yml whose services use env_file: instead of inlining environment. |
| [`jupyter.yaml`](example-source.md#jupyter) | Starter | `notebook`, `jupyter`, `gpu`, `interactive` | Tracked JupyterLab notebook server with log readiness on a GPU allocation. | You want an interactive notebook on a compute node; pair with `hpc-compose notebook`. |
| [`app-redis-worker.yaml`](example-source.md#app-redis-worker) | Starter | `multi-service`, `readiness`, `redis`, `tcp` | Multiple services with startup ordering and TCP readiness. | Your workload depends on multi-service startup ordering. |
| [`restart-policy.yaml`](example-source.md#restart-policy) | Starter | `failure-policy`, `restart`, `resilience` | Bounded restart_on_failure with rolling-window crash-loop guards. | You need transient-failure retries without letting a service spin forever. |
| [`llm-curl-workflow.yaml`](example-source.md#llm-curl-workflow) | Starter | `llm`, `curl`, `inference`, `readiness`, `complete-on` | Repo-local LLM service with a dependent curl client and `complete_on` teardown. | You want the smallest concrete inference workflow under the repository tree. |
| [`llm-curl-workflow-workdir.yaml`](example-source.md#llm-curl-workflow-workdir) | Starter | `llm`, `curl`, `inference`, `workdir`, `complete-on` | Home-directory LLM workflow with `complete_on` teardown for direct login-node use. | You want the smallest real-cluster inference workflow. |
| [`llama-app.yaml`](example-source.md#llama-app) | Starter | `llm`, `gpu`, `model-serving`, `readiness` | GPU-backed service, mounted model files, and dependent app service. | You need accelerator resources or a model-serving pattern. |
| [`llama-uv-worker.yaml`](example-source.md#llama-uv-worker) | Starter | `llm`, `uv`, `worker`, `python`, `llama` | llama.cpp serving plus a source-mounted Python worker run through uv. | You want the GGUF server plus mounted worker pattern. |
| [`hf-stage-model.yaml`](example-source.md#hf-stage-model) | Specialized | `llm`, `gpu`, `model-serving`, `huggingface`, `stage-in` | Cluster-side hf:// stage_in of a pinned HuggingFace model into a GPU service. | You want hpc-compose to download a pinned model inside the allocation, not on your laptop. |
| [`vllm-openai.yaml`](example-source.md#vllm-openai) | Starter | `llm`, `vllm`, `openai`, `gpu`, `complete-on` | vLLM serving with an in-job Python client and `complete_on` teardown. | You want vLLM-based inference instead of llama.cpp. |
| [`vllm-uv-worker.yaml`](example-source.md#vllm-uv-worker) | Starter | `llm`, `vllm`, `uv`, `worker`, `python` | vLLM serving plus a source-mounted Python worker run through uv. | You want a common LLM stack with mounted app code. |
| [`eval-harness.yaml`](example-source.md#eval-harness) | Starter | `llm`, `vllm`, `eval`, `lm-eval-harness`, `openai`, `artifacts`, `gpu`, `complete-on` | vLLM OpenAI server with HTTP /health readiness, `complete_on` teardown, lm-eval-harness client, and a results.json artifact. | You want to benchmark a served model with lm-eval-harness against a loopback OpenAI endpoint. |
| [`training-checkpoints.yaml`](example-source.md#training-checkpoints) | Starter | `training`, `gpu`, `checkpoints`, `volumes` | GPU training writing checkpoints to a mounted shared directory. | You need durable checkpoint outputs via bind mounts without automatic resume semantics. |
| [`training-resume.yaml`](example-source.md#training-resume) | Starter | `training`, `gpu`, `resume`, `checkpoints`, `artifacts` | GPU training with a shared resume directory, attempt-aware checkpoints, and tracked artifacts. | The run should resume from shared storage across retries or later submissions. |
| [`training-tensorboard.yaml`](example-source.md#training-tensorboard) | Specialized | `training`, `gpu`, `tensorboard`, `sidecar`, `http-readiness`, `artifacts`, `complete-on` | GPU training writing TensorBoard events to a shared logdir with an HTTP-readiness TensorBoard sidecar and `complete_on` teardown. | You want a training run with a live TensorBoard sidecar and exported event-file artifacts. |
| [`fairseq-preprocess.yaml`](example-source.md#fairseq-preprocess) | Starter | `training`, `nlp`, `cpu`, `preprocess` | CPU-heavy NLP data preprocessing with parallel workers. | You need a CPU-bound data preprocessing pipeline. |
| [`mpi-hello.yaml`](example-source.md#mpi-hello) | Starter | `distributed`, `mpi`, `hello` | MPI hello world using service-level x-slurm.mpi. | You need a small first-class MPI workload. |
| [`mpi-pmix-v4-host-mpi.yaml`](example-source.md#mpi-pmix-v4-host-mpi) | Starter | `distributed`, `mpi`, `pmix`, `host-mpi` | Versioned PMIx launch plus host MPI bind/env configuration. | Your site requires a host MPI stack inside containers. |
| [`multi-node-mpi.yaml`](example-source.md#multi-node-mpi) | Starter | `distributed`, `mpi`, `multi-node` | Primary-node helper plus one allocation-wide distributed MPI step. | You want a minimal multi-node MPI pattern without extra orchestration. |
| [`multi-node-partitioned.yaml`](example-source.md#multi-node-partitioned) | Specialized | `distributed`, `multi-node`, `placement`, `partitioned` | Disjoint node ranges, fractional selection, and explicit co-location. | Multiple distributed roles need explicit node ranges or share_with co-location. |
| [`multi-node-torchrun.yaml`](example-source.md#multi-node-torchrun) | Starter | `distributed`, `torchrun`, `gpu`, `training` | Allocation-wide torchrun launch using the primary node as rendezvous. | You want a multi-node GPU training starting point. |
| [`multi-node-deepspeed.yaml`](example-source.md#multi-node-deepspeed) | Starter | `distributed`, `deepspeed`, `gpu`, `training` | DeepSpeed no-SSH multi-node training with generated rendezvous env. | You want distributed fine-tuning without hand-written rendezvous setup. |
| [`multi-node-accelerate.yaml`](example-source.md#multi-node-accelerate) | Starter | `distributed`, `accelerate`, `hugging-face`, `training` | Hugging Face Accelerate multi-machine launch. | You want an Accelerate-based training or fine-tuning starting point. |
| [`multi-node-horovod.yaml`](example-source.md#multi-node-horovod) | Starter | `distributed`, `horovod`, `mpi`, `gpu` | Horovod rank-per-GPU launch through Slurm MPI. | You want Horovod without SSH fanout. |
| [`multi-node-jax.yaml`](example-source.md#multi-node-jax) | Starter | `distributed`, `jax`, `gpu`, `training` | JAX distributed training with generated coordinator env. | You want a JAX distributed starting point. |
| [`nccl-tests.yaml`](example-source.md#nccl-tests) | Starter | `distributed`, `nccl`, `mpi`, `gpu`, `fabric` | MPI-backed NCCL all-reduce test job for GPU fabric debugging. | You need to debug NCCL, InfiniBand, UCX, or OFI before real training. |
| [`ray-symmetric.yaml`](example-source.md#ray-symmetric) | Starter | `distributed`, `ray`, `symmetric` | Ray symmetric-run across one Slurm allocation. | You want a modern Ray-on-Slurm starting point without an autoscaler. |
| [`ray-head-workers.yaml`](example-source.md#ray-head-workers) | Starter | `distributed`, `ray`, `workers` | Ray head plus workers inside one Slurm allocation. | You need explicit Ray head/worker control for an older or site-specific setup. |
| [`dask-scheduler-workers.yaml`](example-source.md#dask-scheduler-workers) | Starter | `distributed`, `dask`, `workers` | Dask scheduler on the primary node plus allocation workers. | You want Dask CLI deployment inside one Slurm allocation. |
| [`spark-standalone.yaml`](example-source.md#spark-standalone) | Starter | `distributed`, `spark`, `workers` | Spark standalone master, workers, and app submission inside one allocation. | You need a conservative Spark standalone pattern without external cluster management. |
| [`flux-nested.yaml`](example-source.md#flux-nested) | Starter | `distributed`, `flux`, `nested` | Nested Flux instance launched inside a Slurm allocation. | You want Flux scheduling inside an existing Slurm allocation. |
| [`postgres-etl.yaml`](example-source.md#postgres-etl) | Starter | `workflow`, `postgres`, `etl`, `python` | PostgreSQL plus a Python data processing job. | You need a database-backed batch pipeline. |
| [`nextflow-bridge.yaml`](example-source.md#nextflow-bridge) | Starter | `workflow`, `nextflow`, `bridge` | Nextflow command wrapper inside one hpc-compose allocation. | You want hpc-compose tracking around a workflow-engine run. |
| [`snakemake-bridge.yaml`](example-source.md#snakemake-bridge) | Starter | `workflow`, `snakemake`, `bridge` | Snakemake command wrapper inside one hpc-compose allocation. | You want hpc-compose tracking around a Snakemake run. |
| [`multi-stage-pipeline.yaml`](example-source.md#multi-stage-pipeline) | Starter | `workflow`, `pipeline`, `handoff` | Two-stage data pipeline coordinating through the shared job mount. | You need file-based stage-to-stage handoff. |
| [`pipeline-dag.yaml`](example-source.md#pipeline-dag) | Starter | `workflow`, `dag`, `pipeline`, `depends-on` | One-shot preprocess -> train -> postprocess DAG with completion dependencies. | You need stage completion, not service readiness, to gate downstream work. |
| [`array-sweep-lite.yaml`](example-source.md#array-sweep-lite) | Specialized | `array`, `slurm`, `batch` | Slurm job array via x-slurm.array with per-task SLURM_ARRAY_TASK_ID usage. | You want N numbered independent tasks from one sbatch. |
| [`notify-mail.yaml`](example-source.md#notify-mail) | Specialized | `notify`, `mail`, `email`, `lifecycle` | Slurm-sent start/end/fail email notifications via x-slurm.notify.email. | You want the scheduler to mail you on job lifecycle events. |
| [`healthcheck-compat.yaml`](example-source.md#healthcheck-compat) | Specialized | `healthcheck`, `readiness`, `compose-compat`, `depends-on` | docker-compose healthcheck sugar normalized into readiness plus service_healthy gating. | You are migrating a docker-compose healthcheck and want the supported nc/curl subset. |
| [`secrets-hf-token.yaml`](example-source.md#secrets-hf-token) | Specialized | `secrets`, `redaction`, `huggingface`, `env`, `required-var` | File-sourced secret interpolated into env, redacted in config/context output, and guarded by a ${VAR:?message} required-variable check. | You need to feed a token into a service without leaking it into dumps, and fail fast if the token is missing or empty. |
| [`deps-and-assert.yaml`](example-source.md#deps-and-assert) | Specialized | `dependency`, `after-job`, `assert`, `artifacts` | Cross-job after_job dependency plus in-job assert with artifacts_contain. | You need to gate on an earlier job and assert post-conditions on outputs. |
| [`reservation-licenses.yaml`](example-source.md#reservation-licenses) | Specialized | `reservation`, `licenses`, `sbatch`, `scheduling` | First-class x-slurm.reservation and x-slurm.licenses rendered as #SBATCH directives. | Ops handed you a reservation or your job must hold software licenses. |
| [`preemptible-checkpoint.yaml`](example-source.md#preemptible-checkpoint) | Specialized | `training`, `preemption`, `requeue`, `signal`, `resume`, `checkpoints` | Requeue-on-preemption plus an x-slurm.signal early-warning SIGUSR1 that drives checkpoint-and-resume. | Your training runs on a preemptible partition and must checkpoint before it is requeued. |
| [`static-checks.yaml`](example-source.md#static-checks) | Specialized | `beginner`, `host`, `lint`, `resources`, `depends-on`, `finite` | Explicit CPU requests and OpenMP launch settings with a completion dependency. | You want a finite host-backend example for static resource checks. |

Companion notes for the more involved examples live alongside the example assets:

- [`examples/llm-curl/README.md`](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/llm-curl/README.md)
- [`examples/llama-uv-worker/README.md`](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/llama-uv-worker/README.md)
- [`examples/vllm-uv-worker/README.md`](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/vllm-uv-worker/README.md)
- [`examples/models/README.md`](https://github.com/NicolasSchuler/hpc-compose/blob/main/examples/models/README.md)

## Adapt the Selected Shape

After copying a repository example from `examples/` along with its referenced assets:

- replace the example `image`, `command`, `environment`, and `volumes`;
- keep fast-changing source in `volumes` and slower-changing dependency setup in
  `x-runtime.prepare.commands`;
- retain readiness only where a dependent service needs a real ready signal;
- replace site-specific resources, storage paths, modules, and fabric settings
  with values verified for the target cluster;
- keep the example's topology unless you have re-evaluated it through [Choose
  Your Workflow](task-guide.md).

Then return to [Quickstart](quickstart.md); do not treat an example's existence
as evidence that its resources or backend are valid for the current site.

## Related Docs

- [Choose Your Workflow](task-guide.md)
- [Migrate a docker-compose.yaml](docker-compose-migration.md)
- [Spec Reference](spec-reference.md)
- [Runbook](runbook.md)
