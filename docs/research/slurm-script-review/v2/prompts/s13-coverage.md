# S13 hpc-compose coverage mapping (Opus, repository access)

You map each catalog anti-pattern to what **hpc-compose** can do about it. hpc-compose is the Rust CLI in this repository: a Compose-like YAML spec is turned into one rendered Slurm batch script. Read `AGENTS.md`, `docs/src/slurm-capability-scope.md`, `docs/src/spec-reference.md` and `docs/src/cli-reference.md` (lint rules), and `docs/research/slurm-script-review/analyzability.md`. Start from the capability inventory `synthesis/coverage/capabilities.md` (S13a), which lists what hpc-compose renders, validates, lints, preflights and observes, with code and test references, and the spec vocabulary. Cite capability IDs (`CAP-...`) in `evidence`. Verify any reference you rely on for P or L in the code itself. Then inspect the code as needed: `src/render.rs` and `src/render/`, `src/planner.rs`, `src/lint.rs`, `src/static_analysis.rs` and `src/static_analysis/`, `src/preflight.rs`, `src/spec/` (incl. `raw_options.rs`, `validation.rs`), `src/submission_environment.rs`, `src/launch_environment.rs`, `src/job/rightsize.rs` and `src/job/rightsize/`, `src/job/stats.rs`, and the tests (`tests/`, `src/**/tests.rs`).

For each assigned anti-pattern, decide **one primary coverage class** and list any secondary ones:

- **P, prevented by construction.** The spec cannot express the anti-pattern, or the renderer always generates the correct construct; for example, generated `#SBATCH` lines always precede commands. Requires a code reference to the renderer, planner or validation **and** a test that demonstrates it. Arbitrary user commands embedded in services (`command:`, hooks) are opaque strings. If the anti-pattern can be reintroduced through them, the class is not P; say what the boundary is.
- **L, detected today.** An existing lint, static-analysis, preflight or validation rule flags it. Give the rule ID (`HPC0xx`) or the error, with code reference and test.
- **S, feasible as a new spec-level check.** The spec has the information needed. Sketch the predicate and which spec fields it uses.
- **R, feasible only for a raw-script analyzer.** The anti-pattern lives in plain sbatch scripts. hpc-compose's spec cannot see it, but a standalone script analyzer could detect it at the stated tier.
- **M, runtime advice.** hpc-compose's runtime features (`rightsize`, `stats`, germinate/canary runs) observe it after or while running. Give code references.
- **N, out of scope.** Examples: application code, site administration, or user intent only.

Be strict. Don't claim P or L without code and a test you have read. "Configurable safe default" is not P.

Write one JSON line per anti-pattern to the given output file:

```json
{"id": "AP-D03", "primary": "P|L|S|R|M|N", "secondary": ["..."], "evidence": [{"kind": "code|test|doc", "ref": "path:line or rule id", "what": "one sentence"}], "boundary": "where the guarantee or check stops (e.g. user commands in service.command are opaque)", "proposal": "for S/R: predicate sketch; else null"}
```

Reply with the counts per primary class.
