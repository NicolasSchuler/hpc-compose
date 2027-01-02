# Copilot instructions

The canonical contributor and agent guidance for working inside this repository lives in [`AGENTS.md`](../AGENTS.md) and [`ARCHITECTURE.md`](../ARCHITECTURE.md). Read both before editing code; this file is kept intentionally thin so it does not drift.

Key pointers:

- **Verification gate:** run `just check` before finishing any Rust change (`just ci` runs all local gates).
- **Architecture & boundaries:** see [`ARCHITECTURE.md`](../ARCHITECTURE.md) for the 1-page module DAG, extension axes, and invariants, and [`docs/src/architecture.md`](../docs/src/architecture.md) for the full walkthrough.
- **Specs & config:** examples and docs use spec `version: "2"` with top-level `slurm:` (where `slurm.cache_dir` must be shared cluster storage, never `/tmp`-style node-local paths) and backend-neutral `services.<svc>.prepare`.
- **Helping a user set up `hpc-compose` on their cluster:** use [`skills/hpc-compose/`](../skills/hpc-compose/SKILL.md) and [`docs/src/ai-agent-setup.md`](../docs/src/ai-agent-setup.md).
