# Feature status and backlog

This page summarizes what `hpc-compose` ships today, what is under consideration next, and what is intentionally out of scope. For the strategic direction and non-goals, see the [Roadmap](roadmap.md).

## Shipped core capabilities (`0.5.x`)

- **Authoring and validation:** Compose-style `version: "2"` YAML with short forms, multi-file `-f` overlays, `extends`, `${VAR}` interpolation, `secrets:` redaction, strict validation, opinionated `lint` rules (`HPC001`–`HPC019`, `HPC900`) with `--fix` and legacy `lint --migrate`, Draft-07 JSON Schema, and `explain` / `render --annotate` script provenance.
- **Runtime backends:** [Pyxis/Enroot](runtime-backends.md), Apptainer, Singularity, and container-free `host` execution (with `modules` and `spack`), plus Linux single-host local mode (`up --local`, `test --local`, `dev`) and a Docker-based [local Slurm dev cluster](local-slurm-dev-cluster.md).
- **Cluster execution and remote workflows:** Single-allocation multi-service orchestration, readiness probes (`tcp`, `http`, `log`, `sleep`), `depends_on`, `failure_policy`, `slurm.complete_on`, multi-node placement and MPI/fabric smoke probes, job arrays, job dependencies, interactive `alloc` / `run` / `shell` / `notebook` / `notebook promote`, and laptop-to-login-node `--remote` submission with single-OTP SSH [ControlMaster](glossary.md#controlmaster) reuse.
- **Observability, comparison, and reproducibility:** Interactive `watch` TUI and line mode, `logs --tmux`, `events`, `stats` (CPU/GPU/VRAM/energy, semantic phases, idle-resource watchdog, accounting), `diff` (pairwise, N-way matrix, `--against-spec`), `jobs trends`, self-contained offline HTML/SVG reports, artifact bundles with SHA-256/SSHSIG verification, resume/preemption support, and publish-safe `jobs export` bundles (RO-Crate + offline `--archive-root` replay).
- **Companions and AI-agent tooling:** Optional [`hpc-compose-bar`](menu-bar-companion.md) menu bar / tray / status-line monitor, read-only [`hpc-compose-mcp`](ai-agent-setup.md) server, and machine-readable [command safety policy](agent-command-safety.md).

## Areas under consideration

- **Submit-time workspace lifecycle integration:** Checking [cluster workspace](workspaces.md) expiry during `preflight` and `up` (plus `--remote` workspace status from a laptop).
- **Richer site guides:** Expanding verified [cluster guides](cluster-profiles.md) beyond [HAICORE at KIT](haicore-guide.md) as sites contribute validated capability profiles.
- **Historical walltime and node-health advisories:** Opt-in, explainable hints based on your own past tracked runs (for example flagging tight walltime limits or repeatedly flaky nodes).
- **Power-capping and energy-aware presets:** Separating unprivileged Slurm CPU controls from site-admin GPU controls where clusters expose them.

## Intentionally out of scope

- **Heterogeneous Slurm jobs (`#SBATCH hetjob`):** Services share one allocation (one partition, account, and QOS); see [Heterogeneous jobs](roadmap.md#heterogeneous-jobs).
- **Dynamic bin packing across arbitrary nodes or clusters:** Use Slurm's own scheduling or a dedicated workflow orchestrator when jobs must span separate allocations.
- **Background cluster daemons, Docker builds, or automatic self-healing mutations:** `hpc-compose` stays a single inspectable batch script per job with explicit user confirmation on mutating commands.

> **Maintainers:** The detailed, row-audited internal planning log lives in `docs/plans/2026-07-feature-brainstorm.md` in the repository.

## Related Docs

- [Roadmap](roadmap.md)
- [Supported Slurm features](slurm-capability-scope.md)
- [Supported platforms](support-matrix.md)
- [Architecture](architecture.md)
