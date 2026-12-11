# Contributor and In-Repo Agent Guide

This guide is for working **inside this repository** — contributors and coding agents changing hpc-compose's code, tests, and docs. To instead help a user **set up hpc-compose on their own cluster**, use the agent skill at `skills/hpc-compose/` and the [Set Up With an AI Agent](docs/src/ai-agent-setup.md) page.

## Project Structure & Module Organization

`hpc-compose` is a Rust CLI for turning a Compose-like spec into a single Slurm job. [`src/main.rs`](src/main.rs) is the CLI entrypoint; core behavior lives in [`src/spec/`](src/spec/), [`src/planner.rs`](src/planner.rs), [`src/prepare.rs`](src/prepare.rs), [`src/preflight.rs`](src/preflight.rs), [`src/render.rs`](src/render.rs), [`src/cache/`](src/cache/) (`mod.rs`, `dataset.rs`, `source.rs`), and [`src/job/mod.rs`](src/job/mod.rs). For the fuller contributor module map and execution flow, see [Architecture for Contributors](docs/src/architecture.md). Integration-test sources live in `tests/` and are registered through the three shared harnesses in `tests/harnesses/` (`cli_authoring`, `cli_runtime`, and `project_contracts`). User-facing docs belong in [`docs/`](docs/), and runnable sample specs live in [`examples/`](examples/).

## Build, Test, and Development Commands

- `cargo build --release --locked`: build the production binary with the checked-in dependency graph.
- `cargo test --locked`: run the configured Rust test suite, including explicit integration targets.
- `cargo test --locked --test cli_runtime cli_runtime::up_command_runs_end_to_end_with_fake_tools -- --exact`: run one integration test while debugging.
- `cargo run --locked -- inspect --verbose -f examples/dev-python-app.yaml`: inspect a sample spec without producing a release build.
- `just check`: run the fast Rust and workflow gate (workflow lint, formatting, Clippy, and Rust tests).
- `just docs-check`: verify documentation, generated agent assets, manpages, links, spelling, and accessibility.
- `just examples-check`: validate shipped examples and shellcheck rendered batch scripts plus 17 repository shell scripts.
- `just release-check`: verify release metadata, dependency policy, and coverage thresholds.
- `just ci`: run the local CI gates above (skips the container-backed dev-cluster suites that CI runs in `dev-cluster-e2e`).
- `just dev-cluster-e2e`, `just dev-cluster-remote-e2e`, `just dev-cluster-otp-e2e`, `just dev-cluster-cases`, `just dev-cluster-case <name>`, `just dev-cluster-profile`: run the real three-node Slurm dev-cluster suites (requires Docker or Podman).
- `just test-linux`: run the Rust test suite on Linux inside the dev-cluster toolchain image (exercises Linux-only tests compiled out on macOS).

Local development and tests (`cargo test` / `just docs-check`) require **Python 3.11+** (for `tomllib` in `scripts/generate_agent_assets.py` and `tests/agent_policy.rs`).
The browser-parity tests of the HTML reports also need **Node.js** (CI installs Node 20); without it they fail with a message naming `HPC_COMPOSE_SKIP_NODE_TESTS=1`, which skips them and prints one line per skipped test, and `just test-linux` sets it because its toolchain image has no Node.

## Coding Style & Naming Conventions

Use standard Rust style with `cargo fmt`; keep default 4-space indentation and avoid custom formatting. Follow Rust naming conventions: snake_case for modules, files, and functions; PascalCase for structs and enums; SHOUTY_SNAKE_CASE for constants. Keep `src/main.rs` thin and move reusable behavior into library modules. Prefer explicit validation in `src/spec/validation.rs` over silently accepting unsupported Compose keys.

## Testing Guidelines

Add tests whenever behavior changes in parsing, planning, preparation, rendering, or job tracking. Integration tests in `tests/cli_*.rs` use fake `enroot`, `srun`, `sbatch`, `squeue`, and `sacct` binaries; extend that pattern for end-to-end scenarios. Name tests by observed behavior, for example `up_command_runs_end_to_end_with_fake_tools`.

## Commit & Pull Request Guidelines

Match the existing history: short, imperative subjects such as `Fix SBATCH directive ordering in rendered scripts` or `Cut v0.1.46 release`. Pull requests should describe the user-visible effect, list verification commands run, and note any coordinated updates to docs or examples. Link the relevant issue when one exists.

## Scope & Configuration Notes

Preserve the project’s intended scope: one Slurm allocation per application, supporting single-node jobs, full-allocation distributed steps, and explicit node-index partitioning within the allocation. Do not broaden it into dynamic scheduling or bin packing across nodes, heterogeneous jobs, or cluster administration. Keep README, docs, examples, and parser behavior aligned when spec semantics change. Treat `x-slurm.cache_dir` as shared storage visible to login and compute nodes; do not assume `/tmp`-style local paths are valid. In examples and docs, prefer the backend-neutral `x-runtime.prepare.commands`; `x-enroot.prepare` is a valid Pyxis/Enroot compatibility alias, not the default spelling.

## Current Development & Research Status

Use the following status when orienting in this repository for future sessions:

- **Background:** `hpc-compose` started as a core tool for running reproducible, multi-service containerized workloads inside a single Slurm allocation. An earlier Slurm anti-patterns SLR, mining/pilot scripts, and temporary static-analysis/scan modules (`src/shell_scan/`, `src/rules/`, `src/static_analysis/`) were archived at git tag `archive/slr-2026` and removed from `main`. The CLI was streamlined to 39 visible core commands and the core library was refactored into strict acyclic module DAGs (enforced by `tests/architecture_contracts.rs`).
- **Committed target:** **ICPE 2027 Artifact Evaluation Track — Standalone Tool Artifact** (`https://icpe2027.spec.org/tracks-and-submissions/artifact-evaluation-track/`), targeting the **Artifacts Available** and **Artifacts Evaluated – Reusable** ACM badges plus the **SPEC Research Group (SPEC RG) Fast-Track** option.
  - **Submission deadline:** Thursday, February 4, 2027 (`https://icpe2027artifact.hotcrp.com/`)
  - **Notification:** Friday, March 5, 2027
  - **Camera-ready (with permanent archival DOI, e.g., Zenodo):** Friday, March 12, 2027
  - **Format:** Up to 4 pages in ACM Proceedings format (+ 1 page references) published in the ICPE 2027 Companion Proceedings, plus an optional <=5-minute demo video and a self-contained reviewer artifact package.
- **Current priority:** Execute the ICPE 2027 Tool Artifact plan in [`docs/plans/icpe2027-artifact-plan.md`](docs/plans/icpe2027-artifact-plan.md): release `v0.4.0` once CI is green, package a fast reviewer-verifiable artifact (using `dev-cluster/`, fake-Slurm tests, and a bundled real Pyxis/Enroot GPU run archive replayed offline via `--archive-root`), record the three real multi-service performance-experiment case studies on Slurm, and write the 4-page ACM Tool Artifact paper framed around reproducible, instrumented multi-service performance experimentation on HPC clusters.
