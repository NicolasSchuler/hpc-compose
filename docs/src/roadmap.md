# Roadmap

This roadmap is intentionally short. `hpc-compose` focuses on turning one Compose-style spec into one inspectable Slurm job — not on becoming a general-purpose cluster orchestrator.

For a summary of shipped capabilities and candidate ideas, see [Feature status and backlog](backlog.md).

## Authoring ergonomics

- Make the supported Compose subset easy to discover through plain-English guides and starter examples.
- Keep `validate`, `lint`, `plan`, `inspect`, `config`, and `explain` fast and trustworthy offline before touching Slurm.
- Keep the `version: "2"` YAML grammar, `lint --migrate` upgrade path, and `wrap` profiler hook concise and aligned with the Draft-07 JSON Schema and [Spec grammar](spec-grammar.md).

## Runtime visibility

- Make tracked jobs effortless to reconnect to, diagnose, and compare across runs.
- Keep improving `status`, `ps`, `watch`, `stats`, `diff`, and artifact export for real cluster debugging.
- Prefer inspectable generated scripts and plain text/JSONL state on disk over hidden orchestration.
- Evolve optional companions (`hpc-compose-bar` and `hpc-compose-mcp`) strictly outside the core CLI over documented public JSON contracts.

## Cluster compatibility

- Broaden real-cluster verification across Linux HPC sites (Pyxis/Enroot, Apptainer, Singularity, host software, NVIDIA/AMD GPUs, and MPI).
- Keep platform and feature boundaries transparent in [Supported platforms](support-matrix.md).
- Continue expanding practical storage, workspace, and site-onboarding guides.

## Non-goals

- **No cluster daemon or controller:** `hpc-compose` generates plain Slurm batch scripts and reads tracked files on disk.
- **No Docker image builds or custom overlay networks:** Use base images plus `prepare.commands`, and Slurm host/allocation networking.
- **No dynamic cross-job scheduling or bin packing:** Each `hpc-compose up` submits one self-contained Slurm allocation.

## Heterogeneous jobs

`hpc-compose` submits **one** `sbatch` allocation and runs each service as an `srun` step inside it. Partition, account, and QOS are fixed at submission for that single allocation, so `services.<name>.slurm.partition`, `.qos`, and `.account` are rejected — set them at the top-level `slurm` block instead.

Slurm's mechanism for combining different partitions, accounts, or QOS in one submission is a **heterogeneous job** (`#SBATCH hetjob` with `srun --het-group=…`). Supporting heterogeneous jobs would require reshaping the single-allocation planner, batch-script renderer, and placement/MPI model, so it remains out of scope today.

If your workflow falls outside this roadmap, open an [adoption feedback issue](https://github.com/NicolasSchuler/hpc-compose/issues/new?template=adoption-feedback.yml) describing your cluster, workload, and friction points.

## Related Docs

- [Feature status and backlog](backlog.md)
- [Supported Slurm features](slurm-capability-scope.md)
- [Supported platforms](support-matrix.md)
- [Glossary](glossary.md)
- [Architecture](architecture.md)
