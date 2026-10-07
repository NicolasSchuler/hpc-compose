# S13a hpc-compose capability inventory (Opus, repository access)

S13 maps each catalog anti-pattern to what hpc-compose can do about it (`prompts/s13-coverage.md`). To avoid every per-element coverage agent re-reading the codebase, you first build one **inventory of what hpc-compose guarantees, checks and observes today**, with code and test references.

hpc-compose is the Rust CLI in this repository: a Compose-like YAML spec is turned into one rendered Slurm batch script. Read `AGENTS.md`, `docs/src/slurm-capability-scope.md`, `docs/src/spec-reference.md`, `docs/src/cli-reference.md`, `docs/src/architecture.md` and `docs/research/slurm-script-review/analyzability.md`. Then read the code: `src/render.rs` and `src/render/`, `src/planner.rs` and `src/planner/`, `src/spec/` (incl. `raw_options.rs`, `validation.rs`), `src/lint.rs`, `src/lint_fix.rs`, `src/static_analysis.rs` and `src/static_analysis/`, `src/preflight.rs` and `src/preflight/`, `src/submission_environment.rs`, `src/launch_environment.rs`, `src/mpi_util.rs`, `src/job/` (rightsize, stats, watchdog, checkpoints, sweep, verify, score, accounting), and the tests (`tests/`, `src/**/tests.rs`).

List every capability that is relevant to the content of a Slurm job script or its submission. Kinds:

- **render**: what the renderer always generates, or never generates (for example: directive placement, quoting, `set -euo pipefail`, `wait`, signal traps, `srun` flags such as `--exact`/`--overlap`, environment export, output paths, step memory).
- **plan**: planner decisions (resource derivation, node-index partitioning, ordering, dependency handling).
- **validation**: spec errors that reject input (field, condition, error text).
- **lint**: rule IDs (`HPC0xx`), what each flags, severity, and whether `lint_fix` repairs it.
- **static-analysis** and **preflight**: checks against the site or the environment (partitions, limits, paths, modules, cache directory).
- **raw**: what the raw `#SBATCH`/`srun` option pass-through accepts or rejects (`raw_options.rs`), since this is where users can reintroduce anti-patterns.
- **runtime**: what `rightsize`, `stats`, the watchdog, checkpoints, sweeps, verify or score observe or recommend.
- **opaque**: inputs that are passed through unchecked (service `command`, hooks, prepare commands, raw options), and what that allows.

Be strict: list only what you have read in code. Every capability needs a code reference (`path:line`) and, if one exists, a test reference; write `test: none found` otherwise.

Write `synthesis/coverage/capabilities.md` with one section per kind and one table per section: `| ID | Capability | Spec fields or input | Code | Test | Boundary |`. IDs are `CAP-<kind>-<nn>`. Keep each row to one or two sentences. End with a short section "Spec vocabulary": the spec fields relevant to Slurm (one line each), so that S13 agents can judge whether a new spec-level check (class S) is feasible.

Don't modify any other file. Reply with the number of capabilities per kind.
