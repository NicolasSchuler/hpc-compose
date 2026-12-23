# FAQ

## Do I need Docker or root (`sudo`) access on the cluster?

No. `hpc-compose` runs as a regular unprivileged user on your cluster. Instead of a Docker daemon, it uses whatever your cluster already provides: [Pyxis/Enroot](glossary.md#pyxis), [Apptainer/Singularity](glossary.md#apptainer), or software already installed on the host (`runtime.backend: host`). See [Choose a runtime](runtime-backends.md).

## Where should I install `hpc-compose`?

- **On your cluster's Linux login node** if you want to submit jobs (install into `~/.local/bin` with the one-line installer; you do **not** need to install `hpc-compose` on compute nodes).
- **On your laptop (macOS or Linux)** as well if you want to write and preview specs offline, or submit and monitor jobs remotely with `--remote`.

See [Install the CLI](installation.md) and [Supported platforms](support-matrix.md).

## Is hpc-compose a Docker Compose replacement?

No. `hpc-compose` uses a Compose-like YAML shape for the subset that maps cleanly to one Slurm allocation and one generated batch script. It intentionally leaves out Docker Compose features such as `build:`, custom networks, `ports`, Docker's `restart:` key, and `deploy` (for service restarts inside a job, use `services.<name>.slurm.failure_policy` or `hpc-compose restart`).

Use [Why hpc-compose](why-hpc-compose.md) and [Supported Slurm features](slurm-capability-scope.md) to decide whether the model fits your workload.

## Should I use hpc-compose instead of Snakemake, Nextflow, or submitit?

No — use them alongside each other. Workflow managers like Snakemake and Nextflow orchestrate many separate jobs that pass files between steps; `submitit` submits Python functions to Slurm. `hpc-compose` solves a different problem: running **one** Slurm job in which several long-running programs must cooperate (for example, a model server and its client, or a database and its workers).

You can combine them in two ways:

- **A workflow step that needs several services:** let the Snakemake rule or Nextflow process call `hpc-compose up --watch-mode line -f compose.yaml`. It waits until the job ends and fails if the job fails. Don't add `--detach` here: `up` would return right after submission, and the workflow would treat the step as finished.
- **A whole workflow inside one job:** run the workflow manager as a service, as in the [Snakemake](example-source.md#snakemake-bridge) and [Nextflow](example-source.md#nextflow-bridge) bridge examples.

## Can I move an existing sbatch script?

Yes. [Move from an sbatch script](sbatch-migration.md) maps `#SBATCH` options, wait loops, and clean-up traps to YAML fields and converts a complete example.

## Can I use an existing `docker-compose.yaml` directly?

Usually not unchanged. `hpc-compose` reuses the familiar `services` shape, but unsupported Docker Compose keys must be removed or translated: replace `build:` with an `image:` plus `prepare.commands`, remove `ports`/`networks`, and use `readiness` checks plus `127.0.0.1` (single-node) or allocation metadata (multi-node).

Follow [Adapt Docker Compose](docker-compose-migration.md) for a step-by-step example.

## What can I run before touching Slurm?

The [offline preview](offline-preview.md) reads your YAML and shows the service order without starting services, downloading images, or contacting Slurm. Steps 1 and 2 of [your first cluster job](quickstart.md#2-preview-the-job-offline) also work on a laptop.

On the login node, [strict preflight](quickstart.md#run-preflight) may query Slurm, create the cache directory, and write a temporary test file, without submitting a job. Adding `--fs-probes` submits a short test job and can consume quota. Treat full generated scripts and verbose plans as sensitive even when generated offline.

## Which runtime backend should I choose?

Use the backend your cluster actually supports:

- **Pyxis/Enroot** (`runtime.backend: pyxis`, default) when `srun --help` lists `--container-image` and `enroot` is available on the login node.
- **Apptainer or Singularity** (`apptainer` / `singularity`) when that is the site-supported container tool.
- **Host software** (`host`) when you want to run Python, Conda, Spack, or `module load` software directly on the compute nodes without containers.

Check [Choose a runtime](runtime-backends.md) and [Supported platforms](support-matrix.md) for quick detection commands.

## Can I run Python, Conda, or module jobs without containers?

Yes. Set `runtime.backend: host` and use top-level or per-service `modules:` / `spack:` (or activate your Conda/venv environment in `script:`). No container image or image cache is required. See [Host runtime notes](runtime-backends.md#host-runtime-notes).

## Why must the cache directory be shared storage?

Image preparation happens on the login node, while services run later on compute nodes. Both machines must see the same `slurm.cache_dir`. Point it at a shared project, work, or scratch filesystem rather than node-local paths such as `/tmp`, `/var/tmp`, `/private/tmp`, or `/dev/shm`.

See [Manage storage](cache-management.md) and [How it works](execution-model.md).

## How do I request GPUs?

For most clusters, set `slurm.gpus: 1` (or `slurm.gpus_per_node: 4` for multi-node training). If your site requires a specific GPU type or Slurm GRES string, use `slurm.gres: "gpu:h100:1"` instead (do not set both `gpus` and a GPU `gres` at the same level). See [YAML fields](spec-reference.md#slurm).

## How does running from my laptop work with 2FA / one-time passwords (OTP)?

Run `hpc-compose remote login` once to open a shared SSH [ControlMaster](glossary.md#controlmaster) connection and enter your OTP once for the session. Subsequent `--remote` commands (`up --remote`, `status --remote`, `logs --remote`, `reach --remote`, `cancel --remote`) reuse that connection without prompting again. See [Submit remotely](remote-submission.md).

## What is the difference between `up`, `run`, `alloc`, `dev`, and `test`?

| Command | When to use it |
| --- | --- |
| `up` | Normal job submission: prepares images, submits one Slurm batch job, and watches services/logs. |
| `run` | Run a one-off command in one service (or an ad-hoc `--image`), reusing an active `alloc` if you are inside one. |
| `alloc` | Open an interactive Slurm allocation (`salloc`) for iterative debugging. |
| `dev` | Local Linux hot-reload loop that watches source files and restarts services without Slurm. |
| `test` | Short end-to-end smoke test (`--local` or `--submit`) that checks every service starts, becomes ready, and exits cleanly. |

See [Commands by task](command-families.md) and [Work interactively](interactive.md).

## What is the difference between `cancel`, `down`, and `clean`?

- **`cancel`** stops the job and **keeps** its logs and tracked state so `status`, `logs`, `stats`, and `debug` still work.
- **`down`** stops the job, exports declared artifacts, and **deletes** its logs and tracked state.
- **`clean`** deletes old finished job records (for example `--age 7`) without touching running jobs.

See [Submit a job](runbook.md#cancel-or-down) and [Manage storage](cache-management.md).

## How do I pass API keys or Hugging Face tokens safely?

Put the token in a private file (for example `chmod 600 ./secrets/hf-token.txt`, ignored in `.gitignore`), declare it under top-level `secrets:`, and reference it as `${hf_token}` in `environment:`. Never hardcode tokens directly in `compose.yaml` (lint rule `HPC017` flags them). See [Use secrets](secrets.md).

## Can hpc-compose run multi-node jobs?

Yes, when the whole application fits inside one Slurm allocation and one generated batch script. That covers full-allocation distributed steps (`torchrun`, DeepSpeed, MPI), primary-node helpers alongside distributed workers, and explicit node-index partitioning via `slurm.placement`. It does not perform dynamic multi-job bin packing across arbitrary nodes.

Start with [How it works](execution-model.md), [Supported Slurm features](slurm-capability-scope.md), and [Choose an example](examples.md#distributed-workloads).

## What happens if my job hits its time limit or is preempted?

Slurm stops the job when `slurm.time` expires or when a higher-priority job preempts it. To save progress automatically, configure a warning signal (`slurm.signal: "USR1@90s"`), a shared `slurm.resume.path` for checkpoints, and `slurm.requeue: true` so Slurm can restart the job from the latest checkpoint. See [Save and resume](artifacts-and-resume.md).

## Where do logs, artifacts, and state live — and where do I look if a job fails early?

Tracked job state and logs live under `.hpc-compose/` by default. Use `hpc-compose logs` to read service output, or `hpc-compose debug -f compose.yaml` if a job failed before service logs appeared (it checks Slurm state, the batch log, and likely causes in one place). To keep outputs after cleanup, see [Export results](export-results.md); for exact paths on disk, see [Files and directories](files-and-directories.md).

## How should I report bugs or adoption friction?

Use the issue form that matches the situation:

- [Bug report](https://github.com/NicolasSchuler/hpc-compose/issues/new?template=bug_report.yml) for reproducible CLI, docs, packaging, or runtime bugs.
- [Feature request](https://github.com/NicolasSchuler/hpc-compose/issues/new?template=feature_request.yml) for a proposed workflow, Compose subset, backend, docs, or ergonomics change.
- [Adoption feedback](https://github.com/NicolasSchuler/hpc-compose/issues/new?template=adoption-feedback.yml) when the tool did or did not fit a real cluster workflow.

For sensitive security issues, use the private reporting process in [SECURITY.md](https://github.com/NicolasSchuler/hpc-compose/blob/main/SECURITY.md) instead of a public issue.

## Related Docs

- [Preview a job offline](offline-preview.md)
- [Plan your workflow](task-guide.md)
- [Your first cluster job](quickstart.md)
- [Why hpc-compose](why-hpc-compose.md)
- [Supported platforms](support-matrix.md)
- [Choose a runtime](runtime-backends.md)
- [Troubleshoot a run](troubleshooting.md)
- [Roadmap](roadmap.md)
