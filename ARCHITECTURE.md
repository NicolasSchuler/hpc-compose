# Architecture

Concise architectural contract for `hpc-compose` (for the full contributor module walkthrough and execution trace, see [`docs/src/architecture.md`](docs/src/architecture.md)).

## System Shape & Allowed Dependency Directions

[`tests/architecture_contracts.rs`](tests/architecture_contracts.rs) mechanically enforces a strict acyclic DAG at the crate top level and inside 11 subsystems (`spec`, `planner`, `cluster`, `preflight`, `render`, `prepare`, `cache`, `job`, `signing`, `commands/runtime/remote`, `watch_ui`), plus sibling-direct submodule imports (no back-edges through parent facades).

```text
Layer 0 (pure leaves, zero crate deps): domain, findings
Layer 0b (pure shared primitives):      dotenv, memory, path_util, shell_quote,
                                        time_util, tracked_paths, design_tokens,
                                        spec_error, redaction, readiness_analysis, trust
Layer 1 (authoring & static checks):    spec -> planner -> lint; diagnostics (no lint/preflight/cluster/spec/planner)
Layer 2 (runtime & cluster adapters):   context, cluster, runtime_plan, preflight,
                                        prepare, render, cache, job, signing, workspace,
                                        process_probe, readiness_util, runtime_control
Layer 3 (pure run derivations):         insight (reads job records; NEVER imports watch_ui/report/commands/output)
Layer 4 (presentation & CLI):           output, report, watch_ui, schema, manpages,
                                        cli, commands (6 isolated families) -> src/main.rs
External processes (CLI JSON only):     companions/hpc-compose-bar, companions/hpc-compose-mcp
```

## Axes of Change (Intended Extension Points)

Add new variants along these seams without rewriting core orchestration:

- **Runtime & container backends:** [`RuntimeBackend`](src/spec/compose.rs) (`Pyxis`, `Apptainer`, `Singularity`, `Host`), [`ContainerPrepareBackend`](src/prepare/backend.rs) (`PyxisBackend`, SIF backend), and backend-dispatched rendering in [`src/render/command.rs`](src/render/command.rs).
- **Render targets:** [`RenderTarget`](src/render/options.rs) (`Sbatch`, `ActiveAllocation`) over structured `RenderedScript` sections, plus [`src/render/local.rs`](src/render/local.rs) embedding `RenderedScript::to_embedded_body()`.
- **Telemetry collectors & run insights:** [`MetricsCollector`](src/spec/observability.rs) (`Gpu`, `Slurm`, `Cpu`) -> `job::{telemetry,sampler_protocol,measurement,trends}` -> single-source derivations in [`src/insight/run_telemetry.rs`](src/insight/run_telemetry.rs) shared by `watch_ui` (including offline `replay` and `cast` export), `report`, and `jobs list`.
- **Reporting & versioned CLI output:** [`output::contract`](src/output/contract.rs) flatten envelopes (`schema_version = 1`, schemas pinned in `schema/outputs/`) and [`src/report/`](src/report/mod.rs) (`html`, `svg`, `comparison`, `receipt`, `badge`).
- **I/O & probe injection seams:** `PrepareReporter`, `FsProbeReporter`, `QueueWaitReporter`, `WatchEventSource`, and `runtime_plan::build_runtime_plan_with_fingerprinter`.
- **Companion tools:** Separate binaries under [`companions/`](companions/README.md) that talk to `hpc-compose` exclusively via CLI `--format json` contracts, never by importing library internals.

## Non-Extension Points (Keep Concrete)

Do not introduce speculative traits, plugin registries, or generic frameworks around these intentionally fixed boundaries:

- **Single-allocation Slurm scope:** One Slurm allocation and one inspectable batch script per app. No dynamic cross-node bin-packing, heterogeneous jobs, persistent login-node daemon, HTTP client, or embedded LLM inside core `hpc-compose`.
- **Six CLI command families:** `authoring`, `submission`, `lifecycle`, `access`, `observation`, `reports` under `src/commands/` — concrete dispatch, never routing through one another.
- **Process exit boundary:** [`src/main.rs`](src/main.rs) is the sole `process::exit` site; all library errors return `anyhow::Error` with typed carriers mapped in [`src/exit.rs`](src/exit.rs) (`0`, `1`, `2`, `3`, `4`, `130`, or verbatim child status).
- **Tracked-job layout:** [`src/tracked_paths.rs`](src/tracked_paths.rs) is the single concrete source of truth for `.hpc-compose/` shared by `render` and `job`.

## Core Invariants

- **Validation chokepoint:** `ComposeSpec::validate` is idempotent and runs both at spec load and again inside `planner::build_plan_with_options`, so hand-built or deserialized specs cannot bypass semantic validation.
- **Sync & concurrency boundaries:** Core `hpc-compose` is synchronous (no async runtime). Subprocess and SSH I/O use bounded deadlines via `process_probe::PipeReader` and `prepare::stream`. `watch_ui` isolates polling in one background `worker` thread feeding `session` and `frame` one-way.
- **State, privacy & storage ownership:** `job::model` separates private `SubmissionRecord` from `PublicSubmission`; secrets are redacted before snapshot, report, or error output; `slurm.cache_dir` and `slurm.runtime_root` require shared cluster storage (never node-local `/tmp`); metadata, lock, and `runtime_control` writes are atomic.
- **Schema & API stability:** JSON output envelopes (`schema/outputs/`) evolve additively under `schema_version = 1`; spec and settings schemas are pinned against Rust `#[serde(deny_unknown_fields)]` structs by [`tests/release_metadata.rs`](tests/release_metadata.rs).
