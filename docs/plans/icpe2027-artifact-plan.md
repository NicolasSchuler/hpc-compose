# ICPE 2027 Artifact Evaluation Track Plan (Standalone Tool Artifact)

This document tracks the execution plan for submitting `hpc-compose` as a standalone **Tool Artifact** to the **ICPE 2027 Artifact Evaluation Track** (18th ACM/SPEC International Conference on Performance Engineering, Gothenburg, Sweden — 5-day fully in-person conference; confirm exact May 2027 dates once posted on the ICPE website).

It is grounded in an empirical survey of ICPE 2018–2026 Companion & Main Proceedings (all 7 standalone ICPE Artifact papers from 2023–2025, 34 badged main-track papers, SPEC RG Tools such as `benchkit`, `Kieker v2`, `HeteroBench`, and `Theodolite`, plus ACM/HPC artifact evaluation retrospectives) and a line-by-line audit of this repository.

Official Track Call: [ICPE 2027 Artifact Evaluation Track](https://icpe2027.spec.org/tracks-and-submissions/artifact-evaluation-track/)

---

## 1. Track Rules, Dates, Chairs & Badge Reality

- **Submission category:** Standalone **Tool artifact**
- **Submission portal:** [HotCRP (`icpe2027artifact.hotcrp.com`)](https://icpe2027artifact.hotcrp.com/)
- **Key dates:**
  - **Artifact submission:** Thursday, **February 4, 2027** (AoE)
  - **Fallback — Poster & Demo Track deadline:** Monday, **February 8, 2027** (2-page paper; notification Feb 22)
  - **Decision notification:** Friday, **March 5, 2027**
  - **Camera-ready submission:** Friday, **March 12, 2027** *(only **7 days** after notification — reserve the Zenodo DOI before submission!)*
- **Paper format:** Up to **4.0 pages** in ACM Proceedings (`sigconf`) format + up to **1.0 extra page** for references, published in the **ICPE 2027 Companion Proceedings** (ACM DL).
  - The paper covers the tool, architecture/measurement model, utility, benefits, and quantified case studies / success stories, plus links to the artifact and demo video.
  - Installation prerequisites, CLI tours, and step-by-step execution instructions belong in the artifact's single guiding `ARTIFACT_README.md`, **not** inside the 4-page paper.
- **Optional demo video:** Strongly encouraged — link a **<=5:00** demonstration video inside the 4-page paper (and archive the video file directly in the Zenodo record).
- **Review model (NOT double-anonymous):**
  - [ICPE 2027 Double-Anonymous FAQ](https://icpe2027.spec.org/double-anonymous/) explicitly exempts the Artifact Track (*"Submissions for other tracks, including the Artifact Track, are not impacted by this information"*). Reviewers are anonymous (single-anonymous), and the call accepts a public GitHub repository at submission.
  - **Action:** Confirm with one short email to the chairs (Section 7.1) rather than spending schedule time anonymizing the repo or paper.
  - **Real privacy obligation:** Protect *reviewer anonymity* (no login walls, forms, or analytics; `Cargo.toml` has no HTTP client crate, so the reviewer path is offline once the container image is pulled) and **redact** sensitive production-cluster data in the bundled GPU run archive.
- **2027 Artifact Evaluation Chairs (calibrates reviewer expectations):**
  - **Gabriele Russo Russo** (University of Rome Tor Vergata) — co-authored an ICPE '24 badged artifact (`10.5281/zenodo.10590302`) featuring a pre-built Docker image, one command per experiment, an open-source fallback for commercial tools, and a shipped `paper_results/` directory with figure-regeneration scripts.
  - **Lishan Yang** (George Mason University) — publishes directly on **GPU-cluster performance variability** (IEEE TPDS 2026) and **LLM inference resilience** (SC '25, with reproducibility report). Single-run GPU numbers, scheduler-chosen node comparisons, and `:latest` floating image tags will be spotted immediately.
- **Target ACM Badges (v1.1) & Historical Calibration:**
  - **Artifacts Available:** Permanent public archival DOI (Zenodo — GitHub alone is *not* archival).
  - **Artifacts Evaluated – Functional:** Documented, consistent, complete, exercisable, with verification/validation evidence.
  - **Artifacts Evaluated – Reusable:** Exceeds Functional; adheres strictly to community standards; structured for easy reuse/repurposing. *(Calibration: across ICPE 2023–2026, only 7 standalone artifact papers exist and only 2 earned `Reusable`: GraalVM Dataset '23 and Kieker v2 '25; all three first-time tools—DMBench, STIGS, SplitTracr—stopped at `Functional`.)*
- **SPEC Research Group (SPEC RG) Fast-Track (Stretch Goal):**
  - Opt in at HotCRP submission time. Eligible if awarded **Artifacts Evaluated – Reusable**.
  - The 2027 call narrows Fast-Track scope to *"reusable tools and datasets of broad interest ... reusability, documentation, and long-term value"*; SPEC RG specifically solicits measurement, monitoring, profiling, workload-characterization, and load/resilience-testing tools with dedicated maintainers.
  - Recent entrants (*benchkit*, *HeteroBench*, *Kieker*) were award-level measurement tools. Treat Fast-Track as a **stretch goal**, with the regular SPEC RG submission path (<4 months) as a clean post-ICPE follow-up once usage evidence matures.
- **ACM Policy & Attendance Compliance:** Mandatory ORCID IDs for all authors (add `orcid` fields to `CITATION.cff`, `.zenodo.json`, and `codemeta.json`), MIT license, explicit AI-tool disclosure per the updated [ACM Policy on Authorship](https://www.acm.org/publications/policies/new-acm-policy-on-authorship) (May 14, 2026), and ICPE 2027's **fully in-person** rule (at least one full-rate registration and one registered author attending and presenting in Gothenburg).

---

## 2. Positioning for ICPE: Maintainability, Reusability & Inspectable Clarity

ICPE is a **Performance Engineering** venue, not a generic DevOps conference. Rather than competing on algorithmic novelty or benchmark breadth, position `hpc-compose` squarely within ICPE's **Declarative Performance Engineering (DPE)** lineage (Walter et al., ICPE '16/'18; `benchkit`, ICPE '26; `Theodolite`, SPEC RG):

> **Thesis:** Existing ICPE experimentation tools assume bare-metal/root access (`benchkit`, `Continuum`, `HeteroBench`), a Kubernetes or multi-service control plane (`Theodolite`, `DMBench`, `Kieker`), or site-managed testbeds (`AutoBench`). On shared batch Slurm clusters where researchers have none of those, multi-service AI and scientific performance experiments regress into brittle, unmaintained `sbatch` shell scripts. `hpc-compose` is a **declarative, unprivileged experiment-execution and measurement harness** that compiles a single Compose-like spec into one inspectable, shellchecked Slurm batch script with schema-stable run provenance and honest, degradation-aware multi-node telemetry.

### 2.1 Differentiation vs. Hidden Assumptions of ICPE & SPEC RG Neighbours

| Neighbouring Tool / Artifact | Hidden Assumption / Scope | How `hpc-compose` Complements or Differs |
| :--- | :--- | :--- |
| **benchkit** (ICPE '26, `Reusable`, SPEC RG) | Assumes root/bare-metal (`sudo`, `perf_event_paranoid=-1`, `cpupower`, Docker daemon); explicitly notes multi-service distributed cluster orchestration is out of scope. | Complementary: `hpc-compose` handles unprivileged, multi-service containerized Slurm allocations; does not compete as a Python parameter-sweep/statistics engine. |
| **Theodolite** / **ShuffleBench** (SPEC RG / ICPE '24) | Assumes a Kubernetes cluster, Helm, and a long-running Kotlin Operator control plane. | Same declarative experiment ethos for clusters where the only user-reachable orchestrator is Slurm; zero control plane. |
| **AutoBench** (ICPE '25 Companion) | Site-level HPC testbed platform (LRZ BEAST) with OS-layer control. | Unprivileged user-space binary; requires no admin privileges or site installation. |
| **KLUE** (ICPE '26 Industry) | Emulates Kubernetes clusters for cost-effective experimentation. | Same motivation as `hpc-compose`'s Slurm-in-Docker `dev-cluster/` for offline functional verification. |
| **Kieker v2** (ICPE '25, `Reusable`, SPEC RG) / **LIKWID** (SPEC RG) | Application-level tracing / hardware performance counters (and 18-container Docker demo). | Complementary: `hpc-compose` provides black-box job/step/node-level telemetry (`nvidia-smi`, `/proc/stat`, `sstat`/`sacct`) with per-node coverage, answering *"was the allocation used, by which service, and when?"* |
| **DMBench** / **STIGS** / **SplitTracr** (ICPE '24–'25, `Functional`) | Heavy manual setup (Ansible + Kafka + Prometheus + MongoDB; PyCharm IDE debugging; manual multi-device SSH + unsafe `pickle`); no partial-observability model. | Single static Rust binary (zero login-node runtime stack), strict schema validation (explicit rejection of unsupported keys), pre-submit drift gate (`diff --against-spec --fail-on-change`), and read-only state verification (`status --verify`). |
| **HeteroBench** (ICPE '25 Best Artifact, SPEC RG) / **Continuum** (ICPE '23) | Root Docker/GPU host or bare-metal KVM/libvirt. | Unprivileged across Pyxis/Enroot, Apptainer, Singularity, and Host backends; `ClusterProfile` separates site facts from specs. |
| **PARAGRAPH** (ICPE '25) / **ReFrame** / **JUBE** / **Singularity Compose** | HPC phase profiling, site regression testing, parameter sweeps, or single-node Singularity instances without Slurm allocation compilation/telemetry. | Unifies multi-service startup ordering, readiness gates, declarative teardown, caching, and cgroup-attributed job telemetry into one readable `#SBATCH` script. |
| **IDE Remote-SSH + Coding Agents** (VS Code + Claude Code / Codex / etc.) | Great interactive authoring drivers, but persistent IDE servers (`vscode-server`) violate login-node daemon limits; ad-hoc generated Bash glue drifts without schema/coverage guarantees; unconstrained polling risks 2FA/`fail2ban` lockouts, token waste, and quota-mutating blast radius; LLM prose cannot substitute for hash-sealed provenance. | **Complementary substrate, not a competitor:** `hpc-compose` gives both humans and coding agents a zero-daemon, schema-validated compiler, deterministic coverage-aware telemetry, flag-aware `agent-command-policy.json`, and read-only Numbers-by-Reference MCP access (`hpc-compose-mcp`) producing offline-verifiable RO-Crate artifacts. |

> [!NOTE]
> **Positioning Discipline for Paper & Companions:** Keep cosmetic UX flourishes (such as the opt-in status pet in `hpc-compose-bar`, `pet_enabled = false` by default) **out of the paper's scientific claims**. Position `hpc-compose-bar` and `hpc-compose-mcp` strictly in Section 5 as shipped, zero-coupling proof that our 50 versioned JSON output schemas and `agent-command-policy.json` are genuinely reusable — contrasting `hpc-compose-bar` against IDE/LLM polling as a 0-token, 0-login-daemon, 0-packet-when-unauthenticated consumer of `AttentionSummary × Freshness`.

### 2.2 Core Maintainability, Reusability & Clarity Assets to Foreground

1. **Inspectable-by-Construction Compilation, Overlays & Stateless Reconciliation:** `plan --show-script`, `explain` (including field-level `source_file` provenance across multi-file Compose overlays `-f base.yaml -f site.yaml` with `!reset`/`!override` tags), `validate`, `lint`, `preflight`, and `up --dry-run` let researchers audit the exact generated `#SBATCH` script before burning GPU-hours. Every tracked submission seals immutable `.hpc-compose/jobs/<job-id>.sbatch` bytes alongside `script_sha256` on `SubmissionRecord`. Architecturally, **Slurm (`slurmctld`/`slurmdbd`) remains the durable control plane**, while `hpc-compose` provides a stateless `kubectl`-like declarative UX (`up`, `diff --against-spec --fail-on-change`, `status --verify`, `restart`, `down`, `down --graceful`, `cancel`, `shell --service`) coupled with an **ephemeral in-allocation supervisor** and a shared-storage file control channel (no persistent login-node daemon).
2. **Built-In Experiment Artifact Management & Publish-Safe Run Bundles (`x-slurm.artifacts`, `artifacts`, `pull`, `jobs export`):**
   - Declarative teardown collection (`collect: always|on_success|on_failure`) with opt-in compute-node hashing (`x-slurm.artifacts.digests: true`), named `bundles` (e.g., `metrics`, `checkpoints`), versioned teardown `ArtifactManifest` (schema v4, distinct from export `ArtifactBundleProvenance` schema v2), lock-protected per-target rename publication with rollback, standard `sha256sum -c` `.sha256` sidecars and `--tarball` hashes (`_hpc-compose/bundles/<bundle>.{json,sha256}`), and read-only print-only `pull` (`pull --remote --exported`) emitting working `rsync` commands.
   - **Native publish-safe run-bundle export (`hpc-compose jobs export`, shipped in `v0.4.0`):** exports one or more tracked jobs into an `--archive-root`-replayable directory with allowlisted deterministic pseudonymization (`node-01`, `gpu-01`/`mig-01`, `user-01`, `account-01`), strict exclusions (never copying `metrics/diagnostics/**`, `gpu_processes.jsonl`, `control/`, `.env`, raw `phases/`, or non-authoritative `annotations.jsonl` unless explicitly opted in), sealed `bundle-receipt.json` + `redaction-report.json` + `SHA256SUMS`, optional **Workflow Run RO-Crate 0.5 JSON-LD** (`--ro-crate`), **zero-CDN offline interactive HTML/SVG report** (`--report`, CSP `default-src 'none'`, inlined `uPlot` + shared deterministic Rust SVG writer), deterministic `.tar.gz` (`--tarball`), and standalone offline verification (`jobs export --verify`), plus parent-child **`JobLineage`** (`resume`/`rerun`/`derived`, `jobs list --lineage`). Turning every Slurm run into a self-describing, browser-inspectable, publish-safe archival bundle natively is a standout meta-capability for an Artifact Evaluation Track.
3. **Dual-Role Cluster CLI, Zero-Packet 2FA Guard, Multi-Cluster Profiles & Daily-Driver UX (`--remote`, `watch`):** The exact same static binary runs natively on the cluster login node *and* on a researcher's macOS/Linux laptop as a thin client (`up/status/ps/watch/logs/events/stats/debug/restart/cancel/down/pull/diff/artifacts/reach/shell/jobs --remote`), featuring **one-OTP-per-session SSH ControlMaster multiplexing** with **fail-closed 0-packet `ssh -O check` / `remote login|status|logout`** preventing `fail2ban` lockouts (verified end-to-end in `scripts/devcluster_otp_e2e.sh`), version-pinned self-bootstrapping `--remote-install`, confirmation-gated `rsync` sync, laptop-side `diff --remote --against-spec`, local foreground port-forwarding via `reach --remote`, interactive remote sibling shells (`shell --service --remote`), multi-cluster profiles (`jobs list --all-profiles --with-status`, `doctor cluster-report --diff/--check --remote`), and SSH-friendly interactive tools (upgraded `watch` TUI with never-truncated attention row, phase strip, interactive PTY `--remote`, `--archive-root` offline replay, `y`-confirmed `r`/`c` recovery, and OSC-52 clipboard; `logs --tmux`; `notebook`; `reach`). None of the compared ICPE tools addresses 2FA-protected HPC login-node ergonomics.
4. **Epistemic Honesty in Observability, Semantic Phases & GPU Energy Accounting:**
   - `CollectorCoverage` explicitly records `scope: allocation | batch_node | unknown` plus `degraded: bool`, `reason`, `degraded_ticks`, and per-interval `coverage.jsonl` entries (with sticky degradation in `meta.json` and per-tick `timeout` guards logging `"sampler_timeout"`) whenever multi-node `srun` fan-out fails, times out, or drops a node.
   - Declarative **`x-slurm.phases`** (`service`, `$HPC_COMPOSE_PHASE_FILE` JSONL `marker`, and linear-time incremental `log` triggers + `expect_idle` + `doctor phases` local dry-run) and append-only **`events.jsonl`** (`hpc-compose events`) partition every job with exact boundary-clipped conservation across `stats --by-phase`, `diff --jobs --by-phase`, clipped `watchdog` windows, `watch`, and offline HTML/SVG reports (with canonical fallback phases `queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail` whenever no custom phases are declared).
   - Always-on allowlisted `<job>/host.json` captures redaction-safe hardware/Slurm/runtime facts across NVIDIA (including MIG slices) and AMD ROCm (`amd-smi`/`rocm-smi`), while `stats --summary`, `stats --html`, `diff --jobs --format csv`, and `diff --html` compute deterministic time-integrated telemetry rollups (`observed_seconds`, `uncovered_seconds`, `unobserved_tail_seconds`, `idle_gpu_seconds`, `declared_idle` vs. `undeclared_idle`, `ready_at` phase timings, `attempt_scope`) and **trapezoidal GPU energy integration** (`gpu_energy_joules`, `gpu_energy_wh`, `gpu_power_mean_w`, `gpu_energy_basis`) with outage subtraction, lower-bound disclosure, and NVIDIA MIG physical-board deduplication — both live and offline via read-only `--archive-root`.
   - Two-stage cgroup-based per-service GPU attribution obeys **"null, never guess"** on shared GPUs, MIG slices, or unrecognized cgroups.
   - `status --verify` cross-checks Slurm accounting vs. local `state.json` without mutating state.
   - Advisory `watchdog` warnings distinguish `resident_idle` vs. `idle` and `io_wait_like` vs. `wrapper_stuck` over sustained history windows (clipped to non-`expect_idle` intervals).
5. **Formal Extension & Maintainability Contracts — Proven by Shipped External Companions (ACM `Reusable` Hook):**
   - Single static Rust binary (no Python/venv cliffs on login nodes), 39 visible top-level CLI commands (57 command paths, 58 manpages), strict acyclic module DAG enforced by `tests/architecture_contracts.rs`, ~1,950+ unit/integration tests (including `just test-linux` for Linux-only paths), and 92% line / 91% region / 88% function core coverage gates (`justfile`, plus 87%/87%/85% full-workspace gates).
   - **50 versioned JSON output schemas** (`schema/outputs/` with canonical `$id` URIs, `OUTPUT_SCHEMA_VERSION = 1`, validating CLI `--format json` command outputs — not raw on-disk runtime files), documented [JSON Output Stability Policy](../src/json-output-stability.md), typed exit-code catalog (`docs/src/exit-codes.md`), JSON Schema for specs/settings/annotations (`schema/*.schema.json`), shared WCAG 2.1 AA / CVD-verified visual tokens (`schema/design-tokens.json`), multi-file Compose overlays (`-f base.yaml -f site.yaml`), flag-aware `agent-command-policy.json`, and `ClusterProfile` portability with drift checks (`doctor cluster-report --diff`).
   - **Concrete proof of contract reusability:** Two isolated external companion crates in [`companions/`](../../companions/README.md) — `hpc-compose-bar` (cross-platform menu bar / `tmux` / Waybar / Linux `ksni` / macOS SwiftUI ambient monitor) and `hpc-compose-mcp` (policy-compiled read-only MCP server with deterministic Numbers-by-Reference verification) — consume `hpc-compose` strictly via its CLI JSON schemas and `agent-command-policy.json` with zero Rust library coupling to core.
6. **Explicit Non-Goals, Management-Layer Boundary & Terminology Discipline:**
   - Explicitly state non-goals in the paper: single allocation only, **no persistent cluster/login-node Kubernetes-style control plane or cross-allocation scheduler** (login nodes kill long-running user daemons and rotate across login hosts; keeping zero external daemon is a core clarity advantage over `Theodolite`/`DMBench`), no custom container networking, no built-in statistical sweep/plotting engine, and no code-level tracing or hardware counter profiling.
   - Note the lifecycle command boundary clearly: `cancel` sends `scancel` and keeps tracked metadata; **`cancel --graceful`** is the evidence-preserving rescue verb (writes a shared-storage control request so the supervisor stops services cleanly, saves state/artifacts, and keeps metadata/logs/runtime state for `diff` and `jobs export`); `down` / `down --graceful` cancels/reaps and **deletes** tracked metadata, logs, and runtime root after auto-exporting collected artifacts (unless `--no-export` is set).
   - Structure reproducibility claims along ACM's three levels (matching `benchkit`): **Repeatability** (same cluster, warm cache, repeated runs with CIs), **Reproducibility** (reviewer bundle + redacted archive), and **Replicability** (optional second backend/site).
   - Keep wording strictly faithful to code:
     - *Local sources* are SHA-256 content-addressed; *prepared container images* (`.sqsh`/`.sif`) record SHA-256 `content_digest` (`artifact_sha256` on `SubmissionRecord.provenance.image_digests`) alongside resolved `registry_digest` when reported; *submitted batch scripts* are sealed with `script_sha256` (`.hpc-compose/jobs/<job-id>.sbatch`); *dataset cache keys* use URI+revision+kind with opportunistic digests (`src/cache/dataset.rs`).
     - `diff` (pairwise, N-way `--jobs` matrix, and `--against-spec --fail-on-change`) compares outcome, provenance, resources, effective config, and (in `--jobs`) a fixed set of **10** measured run-level summary metrics (`queue_wait_s`, `time_to_ready_s`, `wall_s`, `gpu_util_mean_pct`, `gpu_mem_peak_mib`, `idle_gpu_s`, `observed_s`, `uncovered_s`, `gpu_energy_j`, `gpu_energy_wh`) — not custom user metrics or scores.
     - Telemetry is sampled periodically in the same tick with per-node, per-interval coverage recorded (no cross-node clock-sync claim).

---

## 3. Pre-Freeze `v0.4.0` Additive Improvements & Release Hygiene

> [!IMPORTANT]
> **Golden Rule:** Complete all additive improvements, fix doc/version drift, and **tag `v0.4.0` BEFORE running the final GPU cluster campaigns**, so every number in the paper and every archive file comes from the exact published release binary. (Milestones `M0`–`M6` shipped across `v0.3.0` and `v0.4.0` on `main`.)

### 3.1 Milestone-Gated `v0.4.0` Improvements (`M0`–`M6`, Shipped on `main`)

1. **M0 — Plan Alignment, Release Hygiene & Documentation Integrity:**
   - Sync this plan and `docs/src/` with verified code (remove stale `new`/`setup`/Language Server references, align `artifacts-and-resume.md` with `down` auto-export, reconcile `roadmap.md`/`spec-reference.md` heterogeneous-job framing with `AGENTS.md`).
   - Add `documented_cli_subcommands_exist_in_clap` to `tests/docs_examples.rs` and create `.zenodo.json` + `codemeta.json`.
2. **M1 — Artifact Integrity, Self-Verifying `.sha256` & Compute-Node Hashing (`src/job/artifacts.rs`, `src/spec/storage.rs`, `src/render/artifact.rs`):**
   - Fix stale-file contamination during staging and preserve symlinks in exported tarballs (`follow_symlinks(false)`).
   - Emit standard `sha256sum -c` `.sha256` sidecars + `tarball_sha256` in `ArtifactBundleProvenance` (schema v2) and cross-verify against teardown digests when present.
   - Add opt-in compute-node teardown hashing (`x-slurm.artifacts.digests: true`, bounded `digest_timeout_seconds`, `ArtifactManifest` schema v4).
3. **M2 — Bounded Readiness, `ready_at` & Declarative Client-Driven Shutdown (`src/render/readiness.rs`, `src/render/supervisor.rs`, `src/spec/slurm.rs`, `examples/eval-harness.yaml`):**
   - Bound `wait_for_http` `curl` calls (`--connect-timeout` / `--max-time` clamped to `min(remaining, 5)`) and persist first-observed `ready_at` in `state.json`, `status`, and `ps`.
   - Ship `x-slurm.complete_on` + `x-slurm.teardown_grace_seconds` (bounded `SIGTERM`→`SIGKILL`, stop-reason bookkeeping suppressing false `first_failure` on companion services, rejecting `assert.exit_code: 0` on non-driver services) and drop hand-written sentinel loops from `examples/eval-harness.yaml`.
4. **M3 — Per-Interval Coverage, `stats --summary`, Measured `diff --jobs`, Always-On `host.json` & Read-Only `--archive-root` (`src/render/host_facts.rs`, `src/render/metrics.rs`, `src/job/telemetry_summary.rs`, `src/job/stats.rs`, `src/job/diff.rs`, `src/job/record.rs`):**
   - Emit always-on allowlisted `<job>/host.json` via a layer-0 `render::host_facts` leaf.
   - Append per-interval `coverage.jsonl` entries + sticky `degraded_ticks` in `meta.json` so transient partial-node coverage is never erased.
   - Add `src/job/telemetry_summary.rs` computing timestamp-delta-integrated run rollups (`stats --summary`) and fixed measured columns in `diff --jobs --format csv`.
   - Add explicit read-only `--archive-root <DIR>` on `status`, `ps`, `stats`, `logs`, and `diff` (never on mutating commands).
5. **M4 — Complete Laptop Thin-Client Loop & `reach --remote` (`src/cli/commands.rs`, `src/commands/runtime/`):**
   - Add `--remote` to `artifacts`, `diff` (including laptop-side `diff --remote --against-spec` without clobbering remote checkouts), and `reach` (resolve remotely, forward locally in the foreground).
   - Add `pull --exported` with preserved laptop SSH destination/ControlMaster options and pin `--remote-install` to `v<CARGO_PKG_VERSION>` for release builds.
6. **M5 — File-Based Live Slurm Control & `shell --service` (`src/runtime_control.rs`, `src/render/supervisor.rs`, `src/commands/runtime/lifecycle.rs`, `src/commands/runtime/exec.rs`):**
   - Enable shared-storage `$JOB_RUNTIME_DIR/control` for running Slurm jobs with strictly two file-based verbs: service `restart` (wired to `watch` `r`) and `down --graceful` / `cancel --graceful` (`stop.request` triggering clean supervisor `cleanup()` before exit).
   - Add `shell --service <name>` launching an honest interactive sibling `srun --jobid=<id> --overlap` step matched to the service's image, mounts, env, workdir, and live node.
7. **M6 — Dev-Cluster Upgrade, Publish-Safe `jobs export`, Overlays, GPU Energy & `v0.4.0` Freeze (`dev-cluster/`, `scripts/devcluster*_e2e.sh`, `src/job/bundle.rs`, `tests/archive_replay.rs`, `examples/`):**
   - Upgraded `dev-cluster/` to three unprivileged Slurm 25.11 containers (login + 2 compute nodes) with site policy (`job_submit.lua`, partitions/account/QOS/preemption) and simulated GPUs on `node2`, plus `dev-cluster/specs/multi-service.yaml` (`complete_on: [client]`, `x-slurm.metrics: [cpu]`), `scripts/devcluster_e2e.sh`, `scripts/devcluster_remote_e2e.sh`, `scripts/devcluster_otp_e2e.sh`, and `just test-linux`.
   - Shipped `v0.4.0` core additions on `main`: publish-safe `hpc-compose jobs export` (`--ro-crate`, `--tarball`, `--verify`), sealed `.hpc-compose/jobs/<job-id>.sbatch` receipts + `.sqsh`/`.sif` SHA-256 image digests + `JobLineage`, trapezoidal GPU energy integration + AMD ROCm / NVIDIA MIG telemetry parity + bounded per-tick sampler timeouts, multi-file Compose overlays (`-f base.yaml -f site.yaml`), top-level `restart` & `shell --service --remote`, and multi-cluster profiles (`jobs list --all-profiles`, `doctor cluster-report --diff`).
   - Added `tests/archive_replay.rs` verifying `--archive-root` replay, mutation rejection, and `jobs export --verify`; digest-pinned `dev-cluster/Dockerfile` and benchmark examples.

### 3.2 Release Hygiene & Drift Cleanup Checklist (Before Tagging `v0.4.0`)

- [x] Bump versions consistently across `Cargo.toml`, `CITATION.cff`, `README.md` citation block, `CHANGELOG.md`, `.zenodo.json`, and `codemeta.json` (currently `0.4.0`; `Formula/hpc-compose.rb` updates via the release workflow's automated formula PR once `v0.4.0` is tagged).
- [x] Add `.zenodo.json` and `codemeta.json` to the repository root.
- [x] Purge references to deleted commands (`new`, `setup`) and the non-existent Language Server from `docs/src/`; add a `project_contracts` test verifying every documented CLI subcommand exists in Clap help output.
- [x] Pin all benchmark/artifact example image references by `@sha256:` digest (`vllm-openai`, `eval-harness`, `dev-cluster/Dockerfile`).
- [x] Complete **Stages 1A–5** (exceeding original Pre-Freeze Wave 1): P0 state-machine & monotonic `cleanup()` fixes, `watch` TUI redesign + PTY `--remote` + `--archive-root` replay, `HostFacts` & telemetry disclosures + `eval_baselines.py` / `eval-drills`, `events.jsonl` + `AttentionSummary` + 0-packet 2FA guard (`remote login|status|logout`), declarative `x-slurm.phases` & `--by-phase` + `doctor phases`, zero-CDN offline HTML/SVG reports (`stats --html`, `diff --html`, `jobs export --report`), external companions (`hpc-compose-bar`, `hpc-compose-mcp`), post-Stage-5 hardening (`d96aafb`), and docs/brand/Pages redesign (`d7bbc5c`–`d8306e4`).
- [x] Verify bare-metal Slurm GPU pre-flight (`lab-gpu-server`: Slurm `26.05.5`, `slurmdbd`, Enroot `4.2.0` / Pyxis `0.24.0`, Apptainer `1.6.0`, RTX 4090, `CgroupJobIdPaths=yes`, `ConstrainDevices=yes`, unprivileged `nvmlDeviceGetTotalEnergyConsumption` `ret=0`, isolated `sshd-otp` on port `2222`).
- [ ] Commit final MSRV `1.100.1` / CI hygiene tweaks and fold `[Unreleased]` fixes in `CHANGELOG.md` into the `v0.4.0` release notes so the exact tagged binary matches every paper measurement and archive file *(note: `git tag` currently stops at `v0.2.4` and `Formula/hpc-compose.rb` is currently at `0.2.4`)*.
- [ ] Add author ORCID ID(s) and reserved Zenodo DOI to `CITATION.cff`, `.zenodo.json`, and `codemeta.json`.
- [ ] Confirm `just ci`, `just companions-check`, `just docs-check`, `just examples-check`, `just release-check`, `just test-linux`, `just dev-cluster-e2e`, and `just dev-cluster-otp-e2e` pass on the freeze commit, tag **`v0.4.0`**, and merge the automated Homebrew formula PR (updating `Formula/hpc-compose.rb` off `0.2.4`).

---

## 4. Balanced Multi-Pillar Empirical Evaluation (Zero Invented Novelty)

*Methodological framing: concede honestly that on the fault-free path a careful manual `nvidia-smi --loop` logger ties/wins on per-sample overhead; evaluate what manual scripts and ad-hoc coding-agent glue cannot sustain without unrecorded vigilance — fault-honest multi-metric observability, live multi-service lifecycle recovery, phase-attributed overhead amortization, and cryptographically verifiable offline recomputation from redacted archives.*

### Experimental Hygiene & Shared Setup (~3–3.5 GPU-h Total on Dedicated RTX 4090, ~90 Runs)

- **Dedicated bare-metal Slurm GPU server (`lab-gpu-server`):** Because KIT NHR/HAICORE migration requires a new project-proposal cycle, all real-GPU campaigns run on our dedicated bare-metal **Arch Linux + Slurm 26.05.5 + `slurmdbd` + Enroot 4.2.0 / Pyxis 0.24.0 + Apptainer 1.6.0** server equipped with an **NVIDIA GeForce RTX 4090 (24 GiB VRAM, 450 W limit, driver `620.85.02`)** and Intel i9-14900KF (16 P-core threads configured in Slurm, `CgroupJobIdPaths=yes`, `ConstrainDevices=yes`). This gives zero queue jitter, zero neighbor interference, verified unprivileged `nvmlDeviceGetTotalEnergyConsumption` (`ret=0`), and both Pyxis/Enroot and Apptainer on identical hardware. Multi-node `srun` fan-out, `MaxStepCount`, site policy, and 1-of-2-node collector outages are evaluated live on the 3-node Slurm `dev-cluster` (stated transparently in Section 6 Limitations alongside single-node / local-NVMe storage bounds).
- **Realistic workload & paired observers:** Digest-pinned images + ungated 3B–8B LLM fitting cleanly in 24 GiB VRAM (`vLLM` + `lm_eval --limit`, replacing toy `opt-125m`); where active, run paired observers (`hpc-compose` sampler, persistent manual `nvidia-smi --loop`, and an out-of-band 1 Hz NVML cumulative energy counter via `nvmlDeviceGetTotalEnergyConsumption`).
- **Repeat, randomize & export together:** Use randomized complete blocks and bootstrap/Student's-`t` 95% CIs over runs (`n ≥ 4–6`, never over requests); export **all** campaign jobs in **one** `hpc-compose jobs export --jobs ... --ro-crate --tarball --report` invocation so cross-job pseudonyms remain consistent, then verify separately via `hpc-compose jobs export --verify <DIR>`.
- **Root-unlocked out-of-band ground truth on `lab-gpu-server` (keeping `hpc-compose` 100% unprivileged):**
  1. **Measured `sdiag` `slurmctld` RPC counts & controller µs across Study 1A's 5 arms** (`off`, `--loop`, `30s`, `5s`, `1s`): exact per-arm RPC deltas (`REQUEST_JOB_STEP_CREATE`, `REQUEST_JOB_STEP_INFO`, per-user RPC totals) on an isolated controller.
  2. **Head-to-head Slurm native `acct_gather_energy/gpu` (`sacct ConsumedEnergyRaw`) vs. unprivileged `hpc-compose` vs. 1 Hz NVML** in Study 1B (enabled *after* Study 1A completes so `off` stays unconfounded).
  3. **Out-of-band root Intel RAPL (`/sys/class/powercap/intel-rapl:0/energy_uj`) CPU-package energy cross-check** in Study 3 to report the exact GPU share of `(GPU + CPU package)` energy per phase (`model_load` vs. `eval`).
- **State transfer conditions & non-claims:** Explicitly separate analytic simulated-GPU verification (`250W`/`25W` constants on 3-node `dev-cluster`) from bare-metal RTX 4090 measurements; explicitly exclude wall-plug power and offline cgroup attribution (`gpu_processes.jsonl` excluded by design), and bound CPU/node energy clearly via the out-of-band RAPL cross-check.

### Core Balanced Evaluation Studies (~1.25 Pages in Section 4)

| Study / Visual | Pillars & Core Question | Slim Dedicated-GPU Design (~3–3.5h Total) | Reported Metrics & Baselines | Reviewer Verification (`./check.sh`) |
| :--- | :--- | :--- | :--- | :--- |
| **1. Observer Cost & Multi-Metric Fidelity** *(Table 1, 1-col)* | What does sampling at `30s`/`5s`/`1s` cost p99 latency & Slurm control plane, and how accurate is energy vs. NVML's hardware counter? | **Perturbation (~45 min):** 5 arms (`off`, manual `nvidia-smi --loop`, `30s`, `5s`, `1s`) in **6 randomized complete blocks** (30 runs × ~90s, reference logger off). **Fidelity (~45–60 min):** 3 intervals × 2 loads (steady + coprime-bursty) × **4–5 paired runs** (~2m each). | Per-run p99 latency Δ (bootstrap CI, pilot-calibrated equivalence margin), effective sampling period, steady/bursty energy error vs. 1 Hz NVML counter, Slurm ops/hr. Concedes manual `--loop` fault-free advantage. | Live 2-node `srun` step-count scaling formula verified on `dev-cluster` + Table 1 regenerated offline from exported RTX 4090 archive. |
| **2. Fault Honesty, Lifecycle Recovery & Provenance Integrity** *(Table 2, 2-col — Centerpiece)* | Under faults across load transitions, lifecycle disruptions, and archive tampering, does `hpc-compose` bound/flag every deviation while manual pipelines fail silently? | **Analytic live tier (`dev-cluster`, `250W`/`25W` `simgpu`):** PATH-shadowed hanging `nvidia-smi`, frozen-`slurmd` 1-of-2-node GPU outage, node loss, walltime kill, preemption/requeue, plus live `complete_on`, in-place `restart client`, `cancel --graceful`. **Real RTX 4090 tier (~25 min):** 30s & 120s load-transition blackouts × **4 runs** (~3m each) vs. 1 Hz NVML truth. | **Group A (Telemetry/Watchdog):** Truth vs. **textbook naive** & **gap-aware manual** baselines vs. `hpc-compose` (idle GPU-s, Wh, watchdog gating, `uncovered_s`, degraded flag) + **honest negative rows** (`requeue` latest-attempt-only & `unobserved_tail`). **Group B (Lifecycle):** `complete_on`, `restart`, `cancel --graceful`. **Group C (Integrity):** 1-byte tamper, single-field spec drift, 15 redaction canaries (`detected / injected`). | All Group A analytic drills, Group B recovery drills, and Group C integrity checks run live in `dev-cluster`; real RTX 4090 blackout rows replay offline from archive. |
| **3. Coupled Multi-Service Phase Amortization** *(Figure 2, 1-col stacked bars via shared Rust SVG writer)* | What share of GPU-s (util + idle) and GPU-Wh falls outside request serving, and how does it amortize as work grows? | **~1.5 h:** Coupled `vLLM` + `lm_eval` across 3 controllable serving durations (**~1m, ~3m, ~10m**) × **5 randomized runs** (15 runs) on RTX 4090 using declarative `x-slurm.phases` (`model_load` with `expect_idle`, `warmup`, `eval`, `teardown`) plus canonical fallback bounds (`queue`, `unobserved_tail`). | Mean + 95% CI per-phase GPU-s (utilized, `declared_idle`, `undeclared_idle`) and GPU-Wh; cross-validated on a subset against manual `date` markers (1s `ready_at` resolution stated); `diff --jobs` provenance (`+ host` rows) proves only `--limit` varied. | Live known-answer `--by-phase` check on `dev-cluster` + Figure 2 regenerated offline via the shared Rust SVG writer from 15 archived RTX 4090 bundles. |
| **4. Offline Round-Trip, Usability & Reusability** *(1 para Sec. 4 + Sec. 5)* | Can a stranger independently recompute every number from redacted data, inspect runs with zero install, and repurpose the tool? | Offline `jobs export --verify` + `--offline --archive-root` recomputation of Tables 1–2 & Fig. 2; sealed zero-CDN `report.html` 1-min browser preview; live cluster-to-bundle equality on `dev-cluster`; 1-OTP 0-packet proof (both `devcluster_otp_e2e.sh` and bare-metal `sshd-otp`); external clean-machine walkthrough + 10-min Repurpose Exercise. | Zero-diff live vs. archive replay on `dev-cluster`; pseudonym grammar pass; 50 JSON output schema validations + 2 shipped zero-coupling companion consumers (`hpc-compose-bar`, `hpc-compose-mcp`); measured external walkthrough times & friction notes. | Verified automatically in `./check.sh` (~30 min total), explicitly tagging `"known answer, simulated GPU"` vs. `"replay, real RTX 4090"`. |

### Utilization Evidence ("Success Stories") & Cross-Backend Check

To directly satisfy the CFP's *"success stories of its utilization"* bar (and distinguish the artifact for `Reusable` / SPEC RG), include the baseline items below:

- **Baseline (Included in Artifact):**
  - **Sealed Zero-CDN `report.html` (1-Minute Zero-Install Preview):** Shipped directly inside the exported archive via `jobs export --report` (inlining `uPlot` + shared deterministic Rust SVG writer under `CSP: default-src 'none'`), giving both researchers and time-constrained reviewers immediate interactive inspection of real RTX 4090 runs and multi-run diffs before even launching a container.
  - **Cross-Backend Replicability Check (~15 min on `gpu`):** Same base spec + 3-line overlay run on both **Pyxis/Enroot 4.2.0** and **Apptainer 1.6.0** on the exact same bare-metal Slurm 26.05 + RTX 4090 node, verifying equal state transitions, phase conservation, and schema outputs.
  - **Independent Clean-Machine Replication:** Have one researcher outside the author group execute `./check.sh all` + the 10-minute Repurpose Exercise on a fresh machine before submission (and review the gap-aware manual baseline before seeing results) and document the outcome (including any friction found) in Section 5.

---

## 5. Dedicated Reviewer Artifact Package (`hpc-compose-icpe27-artifact`)

Follow the proven `Reusable` pattern of `benchkit` (`icpe26-benchkit-ae`) and `Kieker v2` (`tool-artifact`): ship a **dedicated, self-contained artifact repository & Zenodo archive** separate from the main project's 44-page manual, with **one guiding `ARTIFACT_README.md`** and **one entry point (`./check.sh`)**.

> [!WARNING]
> **Drop `--local` from the reviewer path:** `src/commands/runtime/local.rs` hard-fails on macOS/Windows (`--local is only supported on Linux hosts`) and requires Pyxis/Enroot or Apptainer (which cannot nest cleanly inside Docker/Podman). Document `--local` accurately as a Linux-host-only feature, not a reviewer verification step.

### 5.1 Bundle Layout

```text
hpc-compose-icpe27-artifact/
├── ARTIFACT_README.md      # Single guiding thread (+ PDF copy)
├── check.sh                # ./check.sh [quick|static|slurm|archive|all] -> PASS/FAIL per claim
├── claims/                 # One directory per paper claim: run.sh + expected/ golden outputs
├── specs/                  # Paper Listing 1 & study specs (ALL images pinned by @sha256:)
├── baseline/               # Textbook naive + gap-aware manual baselines & sbatch scripts
├── archive/                # Publish-safe GPU run bundles from `hpc-compose jobs export --ro-crate` + REDACTION.md
├── analysis/               # Deterministic script per paper figure & table + expected/
├── image/                  # Digest-pinned Dockerfiles + build logs (+ offline tarballs in Zenodo)
├── video/                  # <=5:00 demo video file archived directly in Zenodo
├── paper/                  # Submitted 4-page PDF
└── LICENSE  CITATION.cff  .zenodo.json  codemeta.json  SHA256SUMS
```

### 5.2 Four-Stage Zero-Slurm Reviewer Path (Target: ~30 min Total; Replace with Measured Times)

| Stage | Command | What It Verifies | Target Time | Requirements |
| :--- | :--- | :--- | :--- | :--- |
| **Quick Check** | `./check.sh quick` | Pre-built multi-arch image starts, `hpc-compose --version` matches `v0.4.0`, Listing 1 compiles deterministically (`plan`, `doctor phases`), first claim prints `PASS`, plus direct 1-min zero-install browser preview of sealed `archive/.../report.html`. | ~2 min (after image load) | Rootful Docker or rootful Podman (`amd64` or `arm64`) |
| **Step 1: Static & Pre-Built Tests** | `./check.sh static` | `validate`, `lint`, `plan --show-script`, `render`, `explain --format json`, 50 JSON output schema & agent-policy checks, plus **pre-compiled** `cli_authoring`, `cli_runtime` (fake Slurm/Enroot), and `project_contracts` test binaries (zero cold Cargo compile!). | ~7 min | Same container |
| **Step 2: Live Slurm in Container** | `./check.sh slurm` | Real `slurmctld`/`slurmd`/`slurmdbd` on a login node and two compute nodes: analytic `250W`/`25W` `simgpu` load-transition fault drills (PATH-shadowed `nvidia-smi`, 1-of-2-node GPU outage, node loss, walltime kill, preemption/requeue), 2-node `srun` step-count scaling, live `complete_on` / `restart` / `cancel --graceful` recovery, site policy, known-answer declarative `x-slurm.phases` & `--by-phase`, 1-OTP 0-packet proof, live `jobs export --report` → `jobs export --verify` → `--archive-root` equality. | ~14 min | Three unprivileged containers (no `privileged: true`, no added capabilities; requires rootful Docker/Podman for UID mapping; ~4 GB RAM) |
| **Step 3: GPU Archive Replay & Plots** | `./check.sh archive` | Separate offline `hpc-compose jobs export --verify <DIR>` + read-only `--offline --archive-root` replay (no Slurm needed) over the exported RTX 4090 archive: `status`, `stats --summary --by-phase --html`, `diff --jobs --format csv --html`, 1-byte tamper / spec-drift / 15-canary integrity checks, 50 JSON output schema validations, and automated regeneration of Table 1, Table 2, and Figure 2 (shared Rust SVG writer) matching `expected/`. | ~7 min | Same container |
| **Step 4 (Optional): Repurpose Guide** | README Sec. 9 | Guided 10-minute exercise: modify a spec + site overlay, run `plan`/`lint`/`diff --against-spec`, execute on live Slurm container (or reviewer's own cluster). Directly evidences ACM `Reusable`. | ~10 min | Same container |

### 5.3 Mandatory `ARTIFACT_README.md` Sections (Single Guiding File)

0. **Header:** Paper title, `v0.4.0`, reserved Zenodo DOI, MIT license, contact, badges requested, measured total time & disk/RAM.
1. **What This Artifact Demonstrates:** Numbered paper claims mapped to paper sections.
2. **Artifact Inventory:** Every top-level path with size and SHA-256 checksum.
3. **Requirements & Tested Platforms:** Exact OS/engine versions tested (Apple Silicon macOS + x86_64 Linux + cloud VM), RAM/disk, explicit note that the 3-node dev-cluster containers run unprivileged (no `privileged: true`, no added capabilities) **on a rootful container engine** (Docker Desktop / rootful Docker / rootful Podman — call out rootless engine limitation upfront), explicit statement of zero external network/telemetry after image load, and what is *not* needed (no Slurm account, no GPU).
4. **Quick Check (~2 min):** Single command + expected last lines.
5. **Step-by-Step Evaluation:** Commands, input/output dirs, measured durations, expected terminal lines.
6. **Claims → Commands → Expected Outputs Matrix:** One row per paper claim, checked automatically by `check.sh` (explicitly labeling `"known answer, simulated GPU"` vs. `"replay, real RTX 4090"`).
7. **Regenerating Figures & Tables:** Exact script, input dir, output file, and expected comparison file for Table 1, Table 2, and Figure 2.
8. **Tracked Layout, Schemas & Archive Redaction:** `.hpc-compose/` structure, 50 JSON output schemas, native `hpc-compose jobs export --ro-crate --tarball --report` followed by standalone `hpc-compose jobs export --verify <DIR>`, `bundle-receipt.json`, `redaction-report.json`, and `REDACTION.md`.
9. **Reusing & Repurposing `hpc-compose`:** 10-minute hands-on extension walkthrough (composing a site overlay `-f base.yaml -f site.yaml`, adding a declarative `x-slurm.phases` phase, and verifying with `doctor phases`) + links to spec reference, JSON stability policy, exit codes, `ClusterProfile`, and shipped external contract consumers (`companions/hpc-compose-bar`, `companions/hpc-compose-mcp`).
10. **Scope & Limitations (Non-Claims):** Explicitly list what the container cannot validate (Pyxis/Enroot/Apptainer nesting, physical GPUs — the container cluster's two GPUs are simulated and their numbers are not measurements —, cgroup-enforced CPU/memory limits, >2 nodes, absolute timing inside virtualized containers).
11. **Troubleshooting Table:** `Symptom | Cause | Fix` (e.g., rootless Docker/Podman UID mapping mismatch, port 2222 clash, Podman machine RAM, project directory not writable by the cluster user).
12. **ACM Badge Self-Assessment:** Explicit paragraphs arguing *Available*, *Functional* (documented, consistent, complete, exercisable + CI verification evidence), and *Reusable*.
13. **License, Citation & Review Change Log:** MIT, `CITATION.cff`, exact `v0.4.0` commit, log of any fixes applied during interactive AEC review.

### 5.4 Redaction & Zenodo Archival Blueprint

- **Native Publish-Safe Export (`hpc-compose jobs export --ro-crate --tarball` + `archive/REDACTION.md`):**
  - Confirm publication hygiene for the dedicated lab GPU server (`lab-gpu-server`) and record redaction rules and hardware details cleanly in `archive/REDACTION.md`.
  - Capture runs from a fixed neutral submit path so paths stay clean.
  - Export all campaign jobs directly with `hpc-compose jobs export --jobs <ids> --out archive/<study> --ro-crate --tarball` (and optionally `--include-logs` where needed), which enforces allowlisted copying (strictly excluding `metrics/diagnostics/**`, `gpu_processes.jsonl`, `control/`, and `.env`), deterministically pseudonymizes usernames, accounts/partitions/QOS, host/node names, and GPU/MIG UUIDs (preserving cross-run node identity for `CollectorCoverage` and `diff`), and seals `bundle-receipt.json`, `redaction-report.json`, `SHA256SUMS`, and `ro-crate-metadata.json`. Verify every exported study offline with `hpc-compose jobs export --verify` and audit for any stray tokens. Label the archive **"redacted"**, not "anonymized".
- **Zenodo Record:**
  - Create a **Zenodo draft and reserve the DOI BEFORE February 4, 2027** so the submitted PDF already cites it.
  - Archive: source tarball at `v0.4.0`, static Linux `amd64` + `arm64` binaries + `SHA256SUMS`, offline `docker save | zstd` tarballs for **both `linux/amd64` and `linux/arm64`** (zero dependency on DockerHub/GHCR longevity), publish-safe exported GPU run archives (with RO-Crate + `SHA256SUMS`), `ARTIFACT_README.md` + PDF, `analysis/` + `expected/`, `check.sh`, and the <=5:00 demo video file.
  - Publish the final version DOI during March 5–12 (recording any AEC review fixes) and cite the exact version DOI in the camera-ready PDF.

---

## 6. Four-Page ACM Paper Outline & <=5-Minute Demo Video

### 6.1 Calibrated 4.00-Page ACM `sigconf` Budget (+ <=1.00 pp References)

Modeled on the measured page budgets of the two `Reusable` ICPE standalone artifacts (`Kieker v2` and `GraalVM Dataset`), framing **everyday researcher usability** through concrete, verifiable workflow beats (pre-queue safety, live 2FA/TUI recovery, phase-attributed accounting, and zero-install offline inspection) while keeping Section 4 strictly empirical and framing Tables 1–2 honestly as credibility proofs:

| Section | Pages | Content & Visuals | What It Proves |
| :--- | :---: | :--- | :--- |
| **Front Matter** | **0.30** | Concise title, authors + ORCIDs, <=120-word abstract ending with **reserved Zenodo DOI** & **demo video link**, CCS concepts, keywords. | Tight front matter preserves body space. |
| **1. Introduction** | **0.45** | Realistic researcher pain points on shared Slurm clusters (fragile multi-service `sbatch` glue, silent GPU hangs/startup waste, provenance drift, private-cluster artifact sharing) + concise 3-sentence contrast vs. **VS Code Remote-SSH + coding agents** (`hpc-compose` as the deterministic, zero-daemon substrate humans and agents invoke safely); `hpc-compose` thesis; 3 concrete, measured contributions mapped to `./check.sh`. | Relevance to ICPE, grounded user pain, modern AI-tooling positioning & exact verifiable claims. |
| **2. `hpc-compose` by Example** | **0.75** | **Listing 1** (~22-line runnable `vLLM` + `lm_eval` spec with `complete_on`, `x-slurm.metrics`, and 4-line declarative `x-slurm.phases` e.g. `model_load` with `expect_idle`, `warmup`, `eval`, `teardown`) + **Figure 1** (clean 1-col end-to-end usability pipeline: spec + site overlay → pre-queue `plan`/`dev-cluster` → live `watch`/0-packet 1-OTP recovery → `jobs export --report` offline HTML & archive replay; *no Rust module dump*). | Concrete usability payoff: one small spec drives pre-flight, live control, phase gating, and offline inspection. |
| **3. Measurement, Artifacts & Interaction Model** | **0.45** | Collectors (NVIDIA/MIG & AMD ROCm), bounded tick interval, `srun` fan-out, `CollectorCoverage` degradation, boundary-clipped phase conservation (`x-slurm.phases` + `events.jsonl` + `doctor phases`), trapezoidal GPU energy with lower-bound disclosures, "null, never guess" attribution, sealed `.sbatch` receipts + image digests + `jobs export --ro-crate --report` (zero-CDN HTML/SVG + `--verify`), `diff --jobs` (`HostFacts` confounders), and 1-OTP 0-packet `fail2ban`-safe `--remote` + `watch` TUI workflow. | Defines the measurement, provenance, and daily-driver interaction model honestly. |
| **4. Evaluation** | **1.25** | Framed explicitly as **trustworthiness & overhead proof** (not energy-only): **Table 1** (Blocked observer p99 latency, measured `sdiag` `slurmctld` RPCs, NVML hardware-counter fidelity & head-to-head Slurm `acct_gather_energy/gpu` comparison at `30s`/`5s`/`1s` — transparently conceding manual `--loop` cost on fault-free runs); **Table 2** (Centerpiece: Group A analytic `simgpu` + RTX 4090 load-transition fault honesty vs. naive & gap-aware manual baselines + negative rows; Group B live multi-service lifecycle recovery `complete_on` / `restart` / `cancel --graceful`; Group C tamper/spec-drift/15-canary redaction integrity); **Figure 2** (1m/3m/10m `vLLM`+`lm_eval` declarative `x-slurm.phases` amortization via shared Rust SVG writer, separating utilized vs. `declared_idle` vs. `undeclared_idle` + out-of-band RAPL GPU-share note); **Round-Trip** offline recomputation, Pyxis-vs-Apptainer parity, & zero-install `report.html` paragraph. | Multi-pillar systems rigor: honest cost, fault-honest observability, live recovery, phase amortization, and reproducible redaction. |
| **5. Usability, Reusability & Ecosystem** | **0.40** | External non-author clean-machine replication (`./check.sh all` + 10-min Repurpose Exercise with real measured times & any friction observed), cluster usage record, maintainability contracts (static binary, **50 versioned JSON output schemas**, `agent-command-policy.json`, 92% coverage, MIT), verified 1-OTP 0-packet remote flow (`devcluster_otp_e2e.sh`), and **concrete Reusability proof**: two isolated external companions (`hpc-compose-bar` menu bar & policy-compiled read-only `hpc-compose-mcp` with Numbers-by-Reference verification) built strictly over the public JSON/policy contracts with zero core coupling. | Verifiable usability, success stories & strong ACM `Reusable` / SPEC RG evidence without crowding Section 4. |
| **6. Related Work & Limitations** | **0.35** | Positioned vs. `benchkit`, `KLUE`, `AutoBench`, `Theodolite`, `Continuum`, `Kieker`, `LIKWID`, `PARAGRAPH`, `ReFrame`, `JUBE`, `Singularity Compose`, admin cluster monitors (`EAR`, `ClusterCockpit`, `DCGM-Exporter`, `Zeus`), recent Slurm bars (`SlurmHUD`, `SlurmBar`), and IDE/coding-agent workflows; explicit **Limitations** paragraph (single allocation, single bare-metal GPU node + local NVMe vs. multi-node parallel FS, `unobserved_tail`, latest-attempt summary, offline attribution exclusion). | ICPE community grounding & candor. |
| **7. Conclusion & Outlook** | **0.10** | Crisp takeaway + brief outlook on multi-site community profiles and empirical evaluation of the shipped measurement-grounded AI companion (`hpc-compose-mcp`) over the archived corpus + ACM AI-use disclosure note. | Clean close & grounded follow-up research bridge. |
| **References** | **<=1.00** | ~28–35 references (matching `Reusable` exemplars: 22–48 refs). | — |

**Explicitly excluded from the 4-page paper:** installation steps, full CLI catalog, backend matrix, internal crate module map, companion implementation details, and cache directory internals — all deferred to `ARTIFACT_README.md`, the published manual, and the demo video.

### 6.2 Demo Video Storyboard (<=5:00 Maximum — Strictly Shipped Binaries Only)

*Single takeaway:* A ~22-line declarative spec with semantic phases becomes a fault-honest, live-recoverable multi-service GPU experiment on Slurm — inspectable live in `watch` (and optional menu-bar companion) and deterministically regenerable offline on a laptop via `report.html` and `--archive-root`.

| Timestamp | On Screen | Message / Claim Shown |
| :--- | :--- | :--- |
| **0:00–0:25** | Scroll a messy hand-written server+client `sbatch` script; pose *"when a client wedges or a node's sampler drops mid-run, does your script recover cleanly and tell you the truth?"* | Motivation: brittle multi-service Slurm glue & silent measurement failure. |
| **0:25–1:00** | Listing 1 spec (with `x-slurm.phases`) + site overlay → `hpc-compose plan --show-script` → `doctor phases` → `diff --against-spec --fail-on-change` | Inspectable compilation, pre-queue phase verification & drift gating. |
| **1:00–2:10** | Live `dev-cluster` (`./check.sh slurm`): `up` → upgraded `watch` TUI (dedicated attention row, live phase strip, `complete_on`, `y`-confirmed in-place `restart`, `cancel --graceful`) + 15s glimpse of `hpc-compose-bar` consuming the same `AttentionSummary × Freshness` JSON contract | Real 3-node Slurm lifecycle, live recovery & daily-driver usability on a laptop. |
| **2:10–2:55** | Controlled 1-of-2-node GPU coverage outage on `dev-cluster` (`watch` attention row firing, `CollectorCoverage` degraded flag, watchdog refusing unsafe idle claim) | Honest, degradation-aware observability. |
| **2:55–4:15** | Exported RTX 4090 archive (`jobs export --verify` + `--offline --archive-root`): open sealed zero-CDN `report.html` in browser (1-min preview: brush timeline, hatched gaps, phase bands, SVG export) → `stats --summary --by-phase` & `diff --jobs` (`+ host` rows) regenerating Figure 2 & Table 2 | Zero-install browser inspection + deterministic offline recomputation of real bare-metal GPU measurements. |
| **4:15–4:55** | Table 1 cost/fidelity highlight + `./check.sh all` final summary (`PASS` lines, `"known answer, simulated GPU"` vs. `"replay, real RTX 4090"`, ~30 min measured duration) | One-command reviewer verification. |
| **4:55–5:00** | End card: reserved Zenodo DOI, GitHub repo, MIT license | Permanent availability. |

*Production rules:* Record directly from the published reviewer image; large 1080p-readable font; burn-in captions (reviewers often mute); display elapsed wall-clock whenever time-lapsing; show redacted hostnames only; archive the MP4/WebM directly in Zenodo plus a streaming link.

---

## 7. Chair Email, Execution Schedule & Open Logistics

### 7.1 Chair Confirmation Email (Send Week 1 — Dec 7–13)

Bundle all four process questions into one short email to **Lishan Yang** and **Gabriele Russo Russo**:

1. **Double-anonymous exemption:** Confirm that a standalone Tool Artifact paper includes author names and links to our public GitHub repository per the Double-Anonymous FAQ.
2. **Inaccessible GPU Slurm hardware:** Confirm that a three-node unprivileged Slurm-in-Docker dev cluster (functional lifecycle + site policy + CPU & simulated-GPU telemetry + degraded coverage) paired with a publish-safe exported real-cluster GPU run archive (`jobs export --verify` + offline `--archive-root` replay) and figure-regeneration scripts satisfies the *"specialized hardware"* clause.
3. **SPEC RG Fast-Track:** Confirm where to declare Fast-Track intent in HotCRP.
4. **Poster & Demo coexistence:** Confirm whether submitting a 2-page Poster/Demo (Feb 8) is permitted alongside or as a fallback to the Artifact Track.

### 7.2 Execution Schedule (`M0`–`M8`, Dec 7, 2026 → Mar 12, 2027)

- [x] **M0 (Dec 7–10, 2026) — Hygiene, Doc Contracts & Logistics Kickoff**
  - Sync plan/docs, remove stale command/LSP references, add `documented_cli_subcommands_exist_in_clap`, add `.zenodo.json` + `codemeta.json`.
  - User-handled external logistics still pending: send chair email (Section 7.1), confirm cluster data-publication policy, and reserve Zenodo DOI.
- [x] **M1 (Dec 10–12, 2026) — Artifact Integrity, `.sha256` Sidecars & Compute-Node Digests**
  - Fix stale-file bleed and tar symlink dereferencing, emit `.sha256` sidecars + `tarball_sha256`, and add opt-in `x-slurm.artifacts.digests: true` (`ArtifactManifest` v4).
- [x] **M2 (Dec 12–14, 2026) — Bounded Readiness, `ready_at` & `x-slurm.complete_on`**
  - Bound `wait_for_http` `curl` timeout, persist `ready_at`, implement `x-slurm.complete_on` + bounded `SIGTERM`→`SIGKILL` + stop-reason bookkeeping, and simplify `examples/eval-harness.yaml`.
- [x] **M3 (Dec 15–17, 2026) — `host.json`, Per-Interval Coverage, `stats --summary`, Measured `diff --jobs` & `--archive-root`**
  - Emit always-on allowlisted `host.json`, per-interval `coverage.jsonl` + sticky degradation, `src/job/telemetry_summary.rs` (`stats --summary` & `diff --jobs --format csv`), and read-only `--archive-root`.
- [x] **M4 (Dec 18–20, 2026) — Full Laptop Thin-Client Loop & `reach --remote`**
  - Ship `artifacts --remote`, `diff --remote` (including laptop-side `--against-spec`), `pull --remote --exported` with SSH host/mux preservation, `reach --remote` (resolve remotely, tunnel locally), and version-pinned `--remote-install`.
- [x] **M5 (Dec 21–23, 2026) — File-Based Live Slurm Control & `shell --service`**
  - Unify shared-storage `$JOB_RUNTIME_DIR/control` for running Slurm jobs (service `restart` + `down --graceful` / `cancel --graceful`) and ship `shell --service <name>` (honest interactive sibling `srun` step).
- [x] **M6 (Dec 24–27, 2026 — completed early Dec 9) — Dev-Cluster E2E, Archive Replay & `v0.4.0` Core Complete**
  - Upgraded `dev-cluster/` to three unprivileged Slurm 25.11 nodes (site policy + simulated GPUs), shipped `jobs export` + sealed receipts + GPU energy/ROCm/MIG + overlays + multi-cluster profiles + `restart` in `0.4.0`, added `tests/archive_replay.rs`, and digest-pinned Dockerfile/examples.
- [ ] **M6.5 (Dec 10–18, 2026) — Stages 1A–5 Hardening Complete; Final Pre-Flight & `v0.4.0` Tag Pending**
  - **Done (Dec 10–13):** Local pre-flight checks (`MaxStepCount` + `HPC015`, 2-node `simgpu` topology, PATH-shadow `nvidia-smi`, verified BibTeX), all **Stages 1A–5** (P0 state machine, `watch` TUI + PTY `--remote` + `--archive-root`, `HostFacts`/disclosures + `eval_baselines.py`/`eval-drills`, `events.jsonl` + `AttentionSummary` + 0-packet 2FA guard, declarative `x-slurm.phases` + `doctor phases`, zero-CDN HTML/SVG reports, `hpc-compose-bar` & `hpc-compose-mcp` companions), post-Stage-5 hardening (`d96aafb`), and docs/brand/Pages redesign (`d7bbc5c`–`d8306e4`).
  - **Remaining before tag:** Finalize MSRV `1.100.1`/CI/`CHANGELOG.md` wrap-up, add author ORCIDs + reserved Zenodo DOI, confirm all gates green, tag **`v0.4.0`**, merge the automated `Formula/hpc-compose.rb` PR, and install exact tagged `v0.4.0` on `lab-gpu-server`.
- [ ] **M7 (Dec 16, 2026 – Jan 5, 2027) — Bare-Metal RTX 4090 Campaigns & Publish-Safe Export (~3–3.5 GPU-h)**
  - Execute 1-rep pilot then full repeated campaigns strictly with tagged `v0.4.0` on dedicated bare-metal `lab-gpu-server` (Slurm `26.05.5` + Enroot `4.2.0`/Pyxis `0.24.0` + Apptainer `1.6.0` + RTX 4090): Blocked Perturbation + `sdiag` RPCs & NVML/`acct_gather_energy/gpu` Fidelity (Table 1), Load-Transition Blackout & Analytic Fault-Honesty / Recovery / Integrity Campaign (Table 2), 1m/3m/10m Coupled `vLLM` + `lm_eval` Phase Amortization + out-of-band RAPL cross-check (Figure 2), and Pyxis-vs-Apptainer parity check.
  - Export all campaign jobs in **one** `hpc-compose jobs export --jobs ... --ro-crate --tarball` call, verify separately with `hpc-compose jobs export --verify <DIR>` + `--offline --archive-root`, and write `archive/REDACTION.md`.
- [ ] **M8 (Jan 7 – Feb 4, 2027; Camera-Ready Mar 12) — Dedicated Reviewer Bundle, 4-Page Paper, Demo Video & Submission**
  - **Jan 7–14:** Assemble `hpc-compose-icpe27-artifact/` (`ARTIFACT_README.md`, `check.sh`, `claims/`, `analysis/`, `baseline/`, `archive/`), build/publish digest-pinned `linux/amd64` + `linux/arm64` images + offline tarballs to Zenodo draft.
  - **Jan 15–19:** Clean-machine verification (Apple Silicon macOS, x86_64 Linux, cloud VM) + **1 external non-author tester** running `./check.sh all` from scratch.
  - **Jan 20–25 (Hard Go/No-Go Gate Jan 25):** Draft 4.0-page ACM `sigconf` paper + record captioned <=5:00 demo video (clean fallback to 2-page Poster & Demo Track due Feb 8 if needed).
  - **Jan 26 – Feb 4:** Automated paper-vs-artifact consistency audit → **Feb 4 HotCRP submission** (SPEC RG Fast-Track enabled).
  - **Feb 5 – Mar 12:** Interactive AEC (24h SLA) → **Mar 5 Notification** → publish final Zenodo Version DOI & upload camera-ready PDF by **Friday, March 12, 2027**.

### 7.3 Scope Guardrails (If Schedule Compresses)

- **Order of cuts:** (1) Second cluster / Apptainer cross-backend check → (2) Client-concurrency sweep → (3) OVA VM fallback. *(Separate compute-node containers and `doctor cluster-report --remote` are already shipped.)*
- **Never cut:** Sampler overhead & fidelity study, `x-slurm.metrics` live check in Slurm container, archive-replay test, external clean-machine test, pre-submission Zenodo DOI reservation.

### 7.4 Open Logistics to Resolve Early

- [ ] Send the chair pre-check email (Section 7.1) to Lishan Yang & Gabriele Russo Russo.
- [x] Dedicated lab GPU server (`lab-gpu-server`) replaces external cluster data-publication approval; record hardware & redaction details cleanly in `archive/REDACTION.md`.
- [ ] Confirm paper co-authors, add author **ORCID ID(s)** to `CITATION.cff`, `.zenodo.json`, and `codemeta.json`, and confirm the named institutional maintainer for SPEC RG.
- [ ] Confirm travel/budget plan for ICPE 2027's mandatory **in-person presentation and full-rate registration** in Gothenburg.
- [ ] Reserve the **Zenodo DOI** before submission and add it to `CITATION.cff`.
- [ ] Identify one non-author colleague to perform the clean-machine `./check.sh all` walkthrough.
- [ ] Check whether an audited cluster usage record or external/second-site Slurm adoption story can be documented in Section 5.
