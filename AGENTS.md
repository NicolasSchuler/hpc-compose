# Contributor and In-Repo Agent Guide

This guide is for working **inside this repository**. To help a user **set up hpc-compose on their own cluster**, use [`skills/hpc-compose/`](skills/hpc-compose/SKILL.md) and [Set Up With an AI Agent](docs/src/ai-agent-setup.md).

## Layout & Architecture

`hpc-compose` is a Rust CLI (Edition 2024, MSRV `1.100.1`) turning a Compose-like spec into one inspectable Slurm job. Keep [`src/main.rs`](src/main.rs) thin (parse, dispatch, render errors, exit); reusable logic lives in [`src/`](src/lib.rs). Integration tests in `tests/` register once through the three harnesses in `tests/harnesses/` (`cli_authoring`, `cli_runtime`, `project_contracts`). Companions live in [`companions/`](companions/README.md), docs in [`docs/`](docs/src/README.md), and sample specs in [`examples/`](examples/README.md).

See [`ARCHITECTURE.md`](ARCHITECTURE.md) for the 1-page module DAG, extension axes, and invariants, and [`docs/src/architecture.md`](docs/src/architecture.md) for the full module walkthrough.

## Verification Gate & Commands

Run **`just check`** before finishing any Rust change (`actionlint`, `cargo fmt --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings`, and workspace + doc tests).

- **Scoped gates:** `just companions-check` (bar/MCP/Swift/CLI contracts), `just docs-check` (mdBook, rustdoc `-D warnings`, manpages, generated agent assets, typos, markdownlint, links, a11y), `just examples-check` (validate/render + shellcheck), `just release-check` (`cargo deny` + dual coverage floors), `just deps-check` (`cargo deny` + `cargo machete`/`outdated`), `just ci` (all local gates above).
- **Focused runs:** `cargo build --release --locked`; `cargo test --locked --test cli_runtime cli_submit_up::up_command_runs_end_to_end_with_fake_tools -- --exact`; `cargo run --locked -- inspect --verbose -f examples/dev-python-app.yaml`.
- **Container-backed suites (Docker/Podman):** `just test-linux` (Linux-only tests); `just dev-cluster-e2e`, `just dev-cluster-remote-e2e`, `just dev-cluster-otp-e2e`, `just dev-cluster-cases`, `just dev-cluster-case <name>`, `just dev-cluster-profile`.
- **Prerequisites:** Python **3.11+** (`tomllib`) and **Node.js** (HTML report browser-parity tests; `HPC_COMPOSE_SKIP_NODE_TESTS=1` skips them with one line per test, as `just test-linux` does).
- **Build artifact cleanup:** Run `just cache-sweep` when finishing work to reclaim stale workspace/companion build artifacts while keeping compiled third-party dependencies warm (preview with `just cache-sweep-preview`). Run `just clean` (removes `target/`, companion Cargo `target/` dirs, SwiftPM `macos/.build`, and coverage outputs, preserving `.tmp/`) only when no other agent or terminal shares this checkout; use `just clean-scratch` separately to delete `.tmp/`.

## Interface-First Design Gate

Before editing code for any change touching multiple modules, public APIs, or new capabilities, state a **<=15-line proposal** covering:

1. Affected modules and dependency direction (consistent with `ARCHITECTURE.md` and `tests/architecture_contracts.rs`).
2. Exact new or changed public/crate-boundary types and function signatures.
3. How a second variant or caller plugs in later without modifying core code.
4. Key behavioral tests (contracts, invariants, failure modes) to add or update.

## Architecture & Rust Conventions

- **Branching:** Extract a `trait` or closed `enum` on the 3rd `match`/`if-else` switching on a mode, backend, or strategy.
- **Boundary purity:** Keep core modules (`domain`, `findings`, `spec`, `planner`, `insight`, `diagnostics`) free of CLI, subprocess, SSH, or presentation imports; depend on core-defined interfaces wired at the boundary (`commands`, `prepare`, `preflight`, `job`). Preserve all acyclic DAGs enforced by [`tests/architecture_contracts.rs`](tests/architecture_contracts.rs).
- **Data clumps:** Group 3+ recurring co-traveling parameters into a typed options or domain struct.
- **Visibility:** Default to private or `pub(crate)`; expose `pub` only at intentional library seams (`#![warn(unreachable_pub)]`).
- **Anti-bloat:** Do not add speculative traits or abstractions outside the extension axes declared in [`ARCHITECTURE.md`](ARCHITECTURE.md).
- **Rust data types & errors:** Prefer newtypes/validated domain types for IDs and units, closed `enum`s for bounded internal variants vs. `trait`s at extension seams, explicit validation in [`src/spec/validation.rs`](src/spec/validation.rs) (never silently accept unsupported Compose keys), structured `thiserror` error carriers mapped at [`src/exit.rs`](src/exit.rs) / `src/spec_error.rs`, and explicit borrowing/ownership (avoid reflexive `.clone()`).

## Testing, Performance, Dependencies & Docs

- **Behavioral testing:** Test observable contracts, invariants, edge cases, and failure modes through public/CLI interfaces and fake `enroot`, `srun`, `sbatch`, `squeue`, and `sacct` binaries (`tests/cli_*.rs`) rather than brittle mock-heavy internal tests. Name tests by observed behavior (e.g., `up_command_runs_end_to_end_with_fake_tools`).
- **Test placement (3-tier rule):** Keep unit tests sized to the module they exercise: `<= 300` LOC inline `#[cfg(test)]` inside the production file, `300–1,500` LOC in a sibling `*_tests.rs` or `tests.rs` file, and `> 1,500` LOC in a sharded `tests/` directory (`mod.rs` + topical submodules). Keep integration tests under the three compiled harnesses in `tests/harnesses/` (`cli_authoring`, `cli_runtime`, `project_contracts`).
- **Visual inspection:** Whenever generating, modifying, or verifying visual artifacts (offline HTML/SVG reports, mdBook pages, `watch` TUI frames, menu-bar icons/popovers, or paper figures), render them (e.g., via headless Chrome PNG screenshots) and visually inspect the actual rendered pixels directly rather than relying solely on structural checks (`CSP`, DOM text, or snapshot pass).
- **Performance:** Prioritize algorithmic clarity and sound complexity first; require benchmark or profiler evidence (`cargo bench --locked --bench plan_render`, `samply`, `cargo flamegraph`, `perf`) before low-level micro-optimizations.
- **Dependencies & changelogs:** Prefer `std` or existing dependencies; when adding or upgrading major/core crates, inspect changelogs for breaking changes, MSRV `1.100.1`, and newly available idioms/optimizations, and keep [`deny.toml`](deny.toml) passing.
- **Docs & generated assets:** Update rustdoc (do not add new `#[allow(missing_docs)]`), [`ARCHITECTURE.md`](ARCHITECTURE.md), `docs/src/`, `README.md`, `examples/`, and generated manpages/schemas in the same change whenever public APIs, module boundaries, or CLI/spec options change.
- **On-demand audits:** Run periodic deep checks via [`.agents/reviews/architecture-audit.md`](.agents/reviews/architecture-audit.md), [`.agents/reviews/dependency-upgrade.md`](.agents/reviews/dependency-upgrade.md), and [`.agents/reviews/perf-audit.md`](.agents/reviews/perf-audit.md).

## Scope, Config & Commits

- **Scope:** One Slurm allocation per application (single-node, full-allocation distributed steps, explicit node-index partitioning). Do not broaden into dynamic bin-packing across nodes, heterogeneous jobs, cluster administration, or a core daemon/HTTP client/LLM.
- **Config quirks:** Treat `slurm.cache_dir` as shared storage visible to login and compute nodes (never `/tmp`-style node-local paths). In examples and docs, use `version: "2"` backend-neutral `services.<svc>.prepare` (upgrade legacy `v0.4.x` `x-*` specs via `hpc-compose lint --migrate`).
- **Commits & PRs:** Short, imperative subjects (e.g., `Fix SBATCH directive ordering in rendered scripts`, `Cut v0.1.46 release`). PRs describe the user-visible effect, list verification commands run, note coordinated doc/example updates, and link any relevant issue.

## Current Development & Research Status

- **Background:** Earlier Slurm anti-patterns SLR, mining/pilot scripts, and scan modules (`src/shell_scan/`, `src/rules/`, `src/static_analysis/`) are archived at tag `archive/slr-2026`. The CLI was streamlined to 40 visible core commands over strict acyclic module DAGs.
- **Target:** **ICPE 2027 Artifact Evaluation Track — Standalone Tool Artifact** (`https://icpe2027.spec.org/tracks-and-submissions/artifact-evaluation-track/`), targeting **Artifacts Available**, **Artifacts Evaluated – Reusable**, and **SPEC RG Fast-Track** (<=4 pages ACM Proceedings + 1 page refs, optional <=5-min demo video, self-contained reviewer artifact).
  - **Deadlines:** Submission **Thu Feb 4, 2027** (`https://icpe2027artifact.hotcrp.com/`) · Notification **Fri Mar 5, 2027** · Camera-ready with archival DOI **Fri Mar 12, 2027**.
- **Current priority:** Execute [`docs/plans/icpe2027-artifact-plan.md`](docs/plans/icpe2027-artifact-plan.md): finalize `v0.5.0`, package the fast reviewer-verifiable artifact (`dev-cluster/`, fake-Slurm tests, bundled real Pyxis/Enroot GPU archive replayed offline via `--archive-root`), and write the 4-page ACM Tool Artifact paper.
