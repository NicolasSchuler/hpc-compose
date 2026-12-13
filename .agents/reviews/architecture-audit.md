# Architecture Audit Checklist

On-demand structural review. Read architecture contracts and public skeletons first; avoid reading large implementation bodies unless a boundary looks suspect.

## Inputs to Inspect

1. [`ARCHITECTURE.md`](../../ARCHITECTURE.md) and [`tests/architecture_contracts.rs`](../../tests/architecture_contracts.rs).
2. [`src/lib.rs`](../../src/lib.rs) and facade modules (`src/spec/mod.rs`, `src/planner.rs`, `src/prepare.rs`, `src/render.rs`, `src/cache/mod.rs`, `src/job/mod.rs`, `src/insight/mod.rs`, `src/output/mod.rs`, `src/commands/mod.rs`).
3. Trait definitions (`grep -rn 'trait ' src/`) and top-level `pub` surface (`tests/public_api.rs`).

## Checks

- **DAG & boundary health:** Do any new modules bypass `tests/architecture_contracts.rs`, leak I/O/CLI imports into pure layers (`domain`, `findings`, `spec`, `planner`, `insight`, `diagnostics`), or route one command family through another?
- **Extension seams vs. bloat:**
  - Are there 3+ repeated `match`/`if-else` switches over a backend, target, or strategy that should be consolidated into an existing enum method or trait?
  - Were any speculative traits, wrappers, or abstractions introduced outside the axes declared in `ARCHITECTURE.md`?
- **Visibility & data shapes:**
  - Are any new `pub` items unnecessarily exposed (should be private or `pub(crate)`) or carrying new `#[allow(missing_docs)]` suppressions?
  - Are 3+ co-traveling parameters or untyped string/tuple bundles crossing module boundaries instead of a typed domain/options struct?
  - Are private fields (`SubmissionRecord`, secret values, launch args) strictly excluded from `PublicSubmission` and `output::contract` DTOs?
- **Companion isolation:** Do `companions/hpc-compose-bar` and `companions/hpc-compose-mcp` depend only on documented CLI JSON contracts (verified by `just companions-check`)?

## Output Format

Report findings grouped by severity (`blocker`, `refactor-candidate`, `watch`) with exact `file:line` citations, the violated invariant or axis, and a minimal proposed signature/boundary fix.
