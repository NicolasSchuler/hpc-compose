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

### 2.2 Core Maintainability, Reusability & Clarity Assets to Foreground

1. **Inspectable-by-Construction Compilation, Overlays & Stateless Reconciliation:** `plan --show-script`, `explain` (including field-level `source_file` provenance across multi-file Compose overlays `-f base.yaml -f site.yaml` with `!reset`/`!override` tags), `validate`, `lint`, `preflight`, and `up --dry-run` let researchers audit the exact generated `#SBATCH` script before burning GPU-hours. Every tracked submission seals immutable `.hpc-compose/jobs/<job-id>.sbatch` bytes alongside `script_sha256` on `SubmissionRecord`. Architecturally, **Slurm (`slurmctld`/`slurmdbd`) remains the durable control plane**, while `hpc-compose` provides a stateless `kubectl`-like declarative UX (`up`, `diff --against-spec --fail-on-change`, `status --verify`, `restart`, `down`, `down --graceful`, `cancel`, `shell --service`) coupled with an **ephemeral in-allocation supervisor** and a shared-storage file control channel (no persistent login-node daemon).
2. **Built-In Experiment Artifact Management & Publish-Safe Run Bundles (`x-slurm.artifacts`, `artifacts`, `pull`, `jobs export`):**
   - Declarative teardown collection (`collect: always|on_success|on_failure`) with opt-in compute-node hashing (`x-slurm.artifacts.digests: true`), named `bundles` (e.g., `metrics`, `checkpoints`), versioned teardown `ArtifactManifest` (schema v4, distinct from export `ArtifactBundleProvenance` schema v2), lock-protected per-target rename publication with rollback, standard `sha256sum -c` `.sha256` sidecars and `--tarball` hashes (`_hpc-compose/bundles/<bundle>.{json,sha256}`), and read-only print-only `pull` (`pull --remote --exported`) emitting working `rsync` commands.
   - **Native publish-safe run-bundle export (`hpc-compose jobs export`, shipped in `v0.4.0`):** exports one or more tracked jobs into an `--archive-root`-replayable directory with allowlisted deterministic pseudonymization (`node-01`, `gpu-01`/`mig-01`, `user-01`, `account-01`), strict exclusions (never copying `metrics/diagnostics/**`, `gpu_processes.jsonl`, `control/`, or `.env`), sealed `bundle-receipt.json` + `redaction-report.json` + `SHA256SUMS`, optional **Workflow Run RO-Crate 0.5 JSON-LD** (`--ro-crate`) and deterministic `.tar.gz` (`--tarball`), and standalone offline verification (`jobs export --verify`), plus parent-child **`JobLineage`** (`resume`/`rerun`/`derived`, `jobs list --lineage`). Turning every Slurm run into a self-describing, publish-safe archival bundle natively is a standout meta-capability for an Artifact Evaluation Track.
3. **Dual-Role Cluster CLI, Multi-Cluster Profiles & One-OTP Laptop Thin Client (`--remote`):** The exact same static binary runs natively on the cluster login node *and* on a researcher's macOS/Linux laptop as a thin client (`up/status/ps/watch/logs/stats/debug/restart/cancel/down/pull/diff/artifacts/reach/shell/jobs --remote`), featuring **one-OTP-per-session SSH ControlMaster multiplexing** (verified end-to-end in `scripts/devcluster_otp_e2e.sh`), version-pinned self-bootstrapping `--remote-install`, confirmation-gated `rsync` sync, laptop-side `diff --remote --against-spec`, local foreground port-forwarding via `reach --remote`, interactive remote sibling shells (`shell --service --remote`), multi-cluster profiles (`jobs list --all-profiles`, `doctor cluster-report --diff/--check --remote`), and SSH-friendly interactive tools (`watch` TUI with OSC-52 clipboard, `logs --tmux`, `notebook`, `reach`). None of the compared ICPE tools addresses 2FA-protected HPC login-node ergonomics.
4. **Epistemic Honesty in Observability & GPU Energy Accounting:**
   - `CollectorCoverage` explicitly records `scope: allocation | batch_node | unknown` plus `degraded: bool`, `reason`, `degraded_ticks`, and per-interval `coverage.jsonl` entries (with sticky degradation in `meta.json` and per-tick `timeout` guards logging `"sampler_timeout"`) whenever multi-node `srun` fan-out fails, times out, or drops a node.
   - Always-on allowlisted `<job>/host.json` captures redaction-safe hardware/Slurm/runtime facts across NVIDIA (including MIG slices) and AMD ROCm (`amd-smi`/`rocm-smi`), while `stats --summary` and `diff --jobs --format csv` compute deterministic time-integrated telemetry rollups (`observed_seconds`, `uncovered_seconds`, `idle_gpu_seconds`, `ready_at` phase timings) and **trapezoidal GPU energy integration** (`gpu_energy_joules`, `gpu_energy_wh`, `gpu_power_mean_w`, `gpu_energy_basis`) with outage subtraction and NVIDIA MIG physical-board deduplication — both live and offline via read-only `--archive-root`.
   - Two-stage cgroup-based per-service GPU attribution obeys **"null, never guess"** on shared GPUs, MIG slices, or unrecognized cgroups.
   - `status --verify` cross-checks Slurm accounting vs. local `state.json` without mutating state.
   - Advisory `watchdog` warnings distinguish `resident_idle` vs. `idle` and `io_wait_like` vs. `wrapper_stuck` over sustained history windows.
5. **Formal Extension & Maintainability Contracts (ACM `Reusable` Hook):**
   - Single static Rust binary (no Python/venv cliffs on login nodes), 39 visible top-level CLI commands (57 command paths, 58 manpages), strict acyclic module DAG enforced by `tests/architecture_contracts.rs`, ~1,800+ unit/integration tests (including `just test-linux` for Linux-only paths), and 92% line / 91% region / 88% function core coverage gates (`justfile`, plus 87%/87%/85% full-workspace gates).
   - **45 versioned JSON output schemas** (`schema/outputs/` with canonical `$id` URIs, `OUTPUT_SCHEMA_VERSION = 1`, validating CLI `--format json` command outputs — not raw on-disk runtime files), documented [JSON Output Stability Policy](../src/json-output-stability.md), typed exit-code catalog (`docs/src/exit-codes.md`), JSON Schema for specs (`schema/hpc-compose.schema.json`), multi-file Compose overlays (`-f base.yaml -f site.yaml`), and `ClusterProfile` portability with drift checks (`doctor cluster-report --diff`).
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
- [ ] Complete **Pre-Freeze Wave 1** fixes (required before tagging the freeze commit): P0 state-machine bugs (leaf-service readiness `readiness.rs:202-231`, `PsServiceRow.healthy` persistence, dead-Slurm service status, monotonic `cleanup()`), ~1.5d `watch_ui.rs` fixes (dedicated attention row, `y`-only `r` confirm modal, overlay/profile-preserving hints, `STOP` label, fleet watts, terminal hold-frame summary), read-side `stats --by-phase` (`queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail`), `HostFacts` + `evidence` in `diff.rs`, `"attempt k of n only"` disclosure, `dev-cluster` `node1` simulated-GPU GRES fix, and cleaning up the compute-node `curl` webhook example at `docs/src/spec-reference.md:1194`.
- [ ] Fold the `[Unreleased]` dev-cluster and runtime fixes in `CHANGELOG.md` into the `v0.4.0` release notes (or cut `v0.4.1`) so the exact tagged binary matches every paper measurement and archive file *(note: `git tag` currently stops at `v0.2.4` and `Formula/hpc-compose.rb:5` is still at `0.1.52`)*.
- [ ] Add author ORCID ID(s) and reserved Zenodo DOI to `CITATION.cff`, `.zenodo.json`, and `codemeta.json`.
- [ ] Confirm `just ci`, `just docs-check`, `just examples-check`, `just test-linux`, and `just dev-cluster-e2e` pass on the freeze commit, tag **`v0.4.0`**, and merge the automated Homebrew formula PR (updating `Formula/hpc-compose.rb` off `0.1.52`).

---

## 4. Balanced Multi-Pillar Empirical Evaluation (Zero Invented Novelty)

*Methodological framing: concede honestly that on the fault-free path a careful manual `nvidia-smi --loop` logger ties/wins on per-sample overhead; evaluate what manual scripts cannot sustain without unrecorded vigilance — fault-honest multi-metric observability, live multi-service lifecycle recovery, phase-attributed overhead amortization, and cryptographically verifiable offline recomputation from redacted archives.*

### Experimental Hygiene & Shared Setup (~40–50 GPU-h Total, ~120 Short Runs)

- **Hold hardware constant (HAICORE `normal` is single-node):** Run all real-GPU campaigns on **one pinned HAICORE `normal` A100 node** (exclusive node for latency-sensitive runs; do not assume multi-node on `normal` per `docs/src/haicore-guide.md:54, 227-228`).
- **Realistic workload & paired observers:** Digest-pinned images + ungated 7–8B LLM (`vLLM` + `lm_eval --limit`, replacing toy `opt-125m`); where active, run paired observers (`hpc-compose` sampler, persistent manual `nvidia-smi --loop`, and a 1 Hz NVML cumulative energy counter via `nvmlDeviceGetTotalEnergyConsumption`).
- **Repeat, randomize & export together:** Use randomized complete blocks and bootstrap CIs over runs (never requests); export **all** campaign jobs in **one** `hpc-compose jobs export --jobs ... --ro-crate --tarball` invocation so cross-job pseudonyms remain consistent, then verify separately via `hpc-compose jobs export --verify <DIR>`.
- **State transfer conditions & non-claims:** Explicitly separate analytic simulated-GPU verification (`250W`/`25W` constants) from real A100 measurements; explicitly exclude wall-plug power, CPU/node energy, and offline cgroup attribution (`gpu_processes.jsonl` excluded by design).
- **Pre-flight checks first:** Verify `nvmlDeviceGetTotalEnergyConsumption` and exact GRES spelling (`gpu:1` vs `gpu:full:1`) on HAICORE, test Slurm `MaxStepCount` exhaustion on `dev-cluster`, and fix `dev-cluster` `node1` `simgpu` GRES before starting pilots.

### Core Balanced Evaluation Studies (~1.25 Pages in Section 4)

| Study / Visual | Pillars & Core Question | Design & Repetitions | Reported Metrics & Baselines | Reviewer Verification (`./check.sh`) |
| :--- | :--- | :--- | :--- | :--- |
| **1. Observer Cost & Multi-Metric Fidelity** *(Table 1, 1-col)* | What does sampling at `30s`/`5s`/`1s` cost p99 latency & Slurm control plane, and how accurate is energy vs. NVML's hardware counter? | **Perturbation:** 5 arms (`off`, manual `nvidia-smi --loop`, `30s`, `5s`, `1s`) in 10 randomized complete blocks (reference logger off). **Fidelity:** 3 intervals × 2 loads (steady + coprime-bursty) × 5 paired runs. | Per-run p99 latency Δ (bootstrap CI, pilot-calibrated equivalence margin), effective sampling period, steady/bursty energy error vs. 1 Hz NVML counter, Slurm ops/hr. Concedes manual `--loop` fault-free advantage. | Live 2-node `srun` step-count scaling formula verified on `dev-cluster` + Table 1 regenerated offline from A100 archive. |
| **2. Fault Honesty, Lifecycle Recovery & Provenance Integrity** *(Table 2, 2-col — Centerpiece)* | Under faults across load transitions, lifecycle disruptions, and archive tampering, does `hpc-compose` bound/flag every deviation while manual pipelines fail silently? | **Analytic live tier (`dev-cluster`, `250W`/`25W` `simgpu`):** PATH-shadowed hanging `nvidia-smi`, frozen-`slurmd` 1-of-2-node GPU outage, node loss, walltime kill, preemption/requeue, plus live `complete_on`, in-place `restart client`, `cancel --graceful`. **Real A100 tier:** 30s & 120s load-transition blackouts × 5 runs vs. 1 Hz NVML truth. | **Group A (Telemetry/Watchdog):** Truth vs. **textbook naive** & **gap-aware manual** baselines vs. `hpc-compose` (idle GPU-s, Wh, watchdog gating, `uncovered_s`, degraded flag) + **honest negative rows** (`requeue` latest-attempt-only & `unobserved_tail`). **Group B (Lifecycle):** `complete_on`, `restart`, `cancel --graceful`. **Group C (Integrity):** 1-byte tamper, single-field spec drift, 15 redaction canaries (`detected / injected`). | All Group A analytic drills, Group B recovery drills, and Group C integrity checks run live in `dev-cluster`; A100 blackout rows replay offline from archive. |
| **3. Coupled Multi-Service Phase Amortization** *(Figure 2, 1-col stacked bars)* | What share of GPU-s (util + idle) and GPU-Wh falls outside request serving, and how does it amortize as work grows? | Coupled `vLLM` + `lm_eval` across 3 controllable serving durations (~1m, 5m, 20m) × 8 randomized runs on pinned A100 via Wave 1 read-side `stats --by-phase` (`queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail`). | Mean + 95% CI per-phase GPU-s (util + idle) and GPU-Wh; cross-validated on a subset against manual `date` markers (1s `ready_at` resolution stated); `diff` provenance (`+ host` rows) proves only `--limit` varied. | Live known-answer `--by-phase` check on `dev-cluster` + Figure 2 regenerated offline from 24 archived A100 bundles. |
| **4. Offline Round-Trip & Reusability** *(1 para Sec. 4 + Sec. 5)* | Can a stranger independently recompute every number from redacted data and repurpose the tool? | Offline `jobs export --verify` + `--offline --archive-root` recomputation of Tables 1–2 & Fig. 2; live cluster-to-bundle equality on `dev-cluster`; `devcluster_otp_e2e.sh` 1-OTP 8-command proof; external clean-machine walkthrough. | Zero-diff live vs. archive replay on `dev-cluster`; pseudonym grammar pass; 45 JSON output schema validations; optional sealed zero-CDN `report.html` (1-min zero-install browser preview). | Verified automatically in `./check.sh` (~30 min total), explicitly tagging `"known answer, simulated GPU"` vs. `"replay, real A100"`. |

### Utilization Evidence ("Success Stories") & Optional Enhancers

To directly satisfy the CFP's *"success stories of its utilization"* bar (and distinguish the artifact for `Reusable` / SPEC RG), promote at least one real usage proof into the baseline and keep the remaining items as cuttable enhancers:

- **Target (Strongly Recommended):**
  - **Auditable Cluster Usage Record:** Scripted aggregate count from real tracked runs / `sacct` (jobs submitted, GPU-hours, specs, backends — subject to site policy approval).
  - **Independent Clean-Machine Replication:** Have one researcher outside the author group execute `./check.sh all` + the 10-minute Repurpose Exercise on a fresh machine before submission (and review the gap-aware manual baseline before seeing results) and document the outcome in Section 5.
- **Optional Enhancers (Cut First If Time Runs Tight):**
  - **Cross-Backend / Second-Site Replicability Check:** Same base spec + site overlay (`-f base.yaml -f site.yaml`) on Apptainer (or a second Slurm cluster) verifying equal state transitions and telemetry schema.
  - **Sealed Zero-CDN `report.html`:** Generated via `stats --html` / `jobs export --report` (inlining 47.9 KB uPlot + shared Rust SVG writer) as a 1-minute zero-install reviewer entry point.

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
| **Quick Check** | `./check.sh quick` | Pre-built multi-arch image starts, `hpc-compose --version` matches `v0.4.0`, Listing 1 compiles deterministically, first claim prints `PASS` (plus optional 1-min zero-install `report.html` preview). | ~2 min (after image load) | Rootful Docker or rootful Podman (`amd64` or `arm64`) |
| **Step 1: Static & Pre-Built Tests** | `./check.sh static` | `validate`, `lint`, `plan --show-script`, `render`, `explain --format json`, 45 JSON output schema & agent-policy checks, plus **pre-compiled** `cli_authoring`, `cli_runtime` (fake Slurm/Enroot), and `project_contracts` test binaries (zero cold Cargo compile!). | ~7 min | Same container |
| **Step 2: Live Slurm in Container** | `./check.sh slurm` | Real `slurmctld`/`slurmd`/`slurmdbd` on a login node and two compute nodes: analytic `250W`/`25W` `simgpu` load-transition fault drills (PATH-shadowed `nvidia-smi`, 1-of-2-node GPU outage, node loss, walltime kill, preemption/requeue), 2-node `srun` step-count scaling, live `complete_on` / `restart` / `cancel --graceful` recovery, site policy, known-answer `--by-phase`, 1-OTP proof, live `jobs export` → `jobs export --verify` → `--archive-root` equality. | ~14 min | Three unprivileged containers (no `privileged: true`, no added capabilities; requires rootful Docker/Podman for UID mapping; ~4 GB RAM) |
| **Step 3: GPU Archive Replay & Plots** | `./check.sh archive` | Separate offline `hpc-compose jobs export --verify <DIR>` + read-only `--offline --archive-root` replay (no Slurm needed) over the exported A100 archive: `status`, `stats --summary --by-phase`, `diff --jobs --format csv`, 1-byte tamper / spec-drift / 15-canary integrity checks, JSON schema validation, and automated regeneration of Table 1, Table 2, and Figure 2 matching `expected/`. | ~7 min | Same container |
| **Step 4 (Optional): Repurpose Guide** | README Sec. 9 | Guided 10-minute exercise: modify a spec + site overlay, run `plan`/`lint`/`diff --against-spec`, execute on live Slurm container (or reviewer's own cluster). Directly evidences ACM `Reusable`. | ~10 min | Same container |

### 5.3 Mandatory `ARTIFACT_README.md` Sections (Single Guiding File)

0. **Header:** Paper title, `v0.4.0`, reserved Zenodo DOI, MIT license, contact, badges requested, measured total time & disk/RAM.
1. **What This Artifact Demonstrates:** Numbered paper claims mapped to paper sections.
2. **Artifact Inventory:** Every top-level path with size and SHA-256 checksum.
3. **Requirements & Tested Platforms:** Exact OS/engine versions tested (Apple Silicon macOS + x86_64 Linux + cloud VM), RAM/disk, explicit note that the 3-node dev-cluster containers run unprivileged (no `privileged: true`, no added capabilities) **on a rootful container engine** (Docker Desktop / rootful Docker / rootful Podman — call out rootless engine limitation upfront), explicit statement of zero external network/telemetry after image load, and what is *not* needed (no Slurm account, no GPU).
4. **Quick Check (~2 min):** Single command + expected last lines.
5. **Step-by-Step Evaluation:** Commands, input/output dirs, measured durations, expected terminal lines.
6. **Claims → Commands → Expected Outputs Matrix:** One row per paper claim, checked automatically by `check.sh` (explicitly labeling `"known answer, simulated GPU"` vs. `"replay, real A100"`).
7. **Regenerating Figures & Tables:** Exact script, input dir, output file, and expected comparison file for Table 1, Table 2, and Figure 2.
8. **Tracked Layout, Schemas & Archive Redaction:** `.hpc-compose/` structure, 45 JSON output schemas, native `hpc-compose jobs export --ro-crate --tarball` followed by standalone `hpc-compose jobs export --verify <DIR>`, `bundle-receipt.json`, `redaction-report.json`, and `REDACTION.md`.
9. **Reusing & Repurposing `hpc-compose`:** 10-minute hands-on extension walkthrough (including composing a site overlay `-f base.yaml -f site.yaml`) + links to spec reference, JSON stability policy, exit codes, and `ClusterProfile`.
10. **Scope & Limitations (Non-Claims):** Explicitly list what the container cannot validate (Pyxis/Enroot/Apptainer nesting, physical GPUs — the container cluster's two GPUs are simulated and their numbers are not measurements —, cgroup-enforced CPU/memory limits, >2 nodes, absolute timing inside virtualized containers).
11. **Troubleshooting Table:** `Symptom | Cause | Fix` (e.g., rootless Docker/Podman UID mapping mismatch, port 2222 clash, Podman machine RAM, project directory not writable by the cluster user).
12. **ACM Badge Self-Assessment:** Explicit paragraphs arguing *Available*, *Functional* (documented, consistent, complete, exercisable + CI verification evidence), and *Reusable*.
13. **License, Citation & Review Change Log:** MIT, `CITATION.cff`, exact `v0.4.0` commit, log of any fixes applied during interactive AEC review.

### 5.4 Redaction & Zenodo Archival Blueprint

- **Native Publish-Safe Export (`hpc-compose jobs export --ro-crate --tarball` + `archive/REDACTION.md`):**
  - Confirm with cluster operators (e.g., HAICORE@KIT) that redacted telemetry/`sacct` data may be published and record required acknowledgment text in `archive/REDACTION.md`.
  - Capture runs from a fixed neutral submit path so paths stay clean.
  - Export all campaign jobs directly with `hpc-compose jobs export --jobs <ids> --out archive/<study> --ro-crate --tarball` (and optionally `--include-logs` where needed), which enforces allowlisted copying (strictly excluding `metrics/diagnostics/**`, `gpu_processes.jsonl`, `control/`, and `.env`), deterministically pseudonymizes usernames, accounts/partitions/QOS, host/node names, and GPU/MIG UUIDs (preserving cross-run node identity for `CollectorCoverage` and `diff`), and seals `bundle-receipt.json`, `redaction-report.json`, `SHA256SUMS`, and `ro-crate-metadata.json`. Verify every exported study offline with `hpc-compose jobs export --verify` and audit for any stray tokens. Label the archive **"redacted"**, not "anonymized".
- **Zenodo Record:**
  - Create a **Zenodo draft and reserve the DOI BEFORE February 4, 2027** so the submitted PDF already cites it.
  - Archive: source tarball at `v0.4.0`, static Linux `amd64` + `arm64` binaries + `SHA256SUMS`, offline `docker save | zstd` tarballs for **both `linux/amd64` and `linux/arm64`** (zero dependency on DockerHub/GHCR longevity), publish-safe exported GPU run archives (with RO-Crate + `SHA256SUMS`), `ARTIFACT_README.md` + PDF, `analysis/` + `expected/`, `check.sh`, and the <=5:00 demo video file.
  - Publish the final version DOI during March 5–12 (recording any AEC review fixes) and cite the exact version DOI in the camera-ready PDF.

---

## 6. Four-Page ACM Paper Outline & <=5-Minute Demo Video

### 6.1 Calibrated 4.00-Page ACM `sigconf` Budget (+ <=1.00 pp References)

Modeled on the measured page budgets of the two `Reusable` ICPE standalone artifacts (`Kieker v2` and `GraalVM Dataset`):

| Section | Pages | Content & Visuals | What It Proves |
| :--- | :---: | :--- | :--- |
| **Front Matter** | **0.30** | Concise title, authors + ORCIDs, <=120-word abstract ending with **reserved Zenodo DOI** & **demo video link**, CCS concepts, keywords. | Tight front matter preserves body space. |
| **1. Introduction** | **0.45** | Multi-service Slurm experiment friction (3 sentences); `hpc-compose` thesis (2 sentences); 3 concrete, measured contributions mapped to `check.sh`. | Relevance to ICPE & exact verifiable claims. |
| **2. `hpc-compose` by Example** | **0.75** | **Listing 1** (~20-line runnable GPU serving + `x-slurm.metrics` + declarative teardown spec) + **Figure 1** (clean 1-col pipeline: spec → inspectable `#SBATCH` → supervisor/sampler → run record; *no Rust module dump*). | Clarity & utility: what the user writes vs. gets. |
| **3. Measurement, Artifacts & Interaction Model** | **0.45** | Collectors (NVIDIA/MIG & AMD ROCm), bounded tick interval, `srun` fan-out, `CollectorCoverage` degradation, trapezoidal GPU energy integration, "null, never guess" GPU attribution, sealed `.sbatch` receipts + image digests + `x-slurm.artifacts` + native publish-safe `jobs export` (RO-Crate + `--verify`), multi-file overlays, `diff --jobs`, and dual-role cluster/one-OTP thin-client workflow. | Defines the measurement, provenance, and interaction model honestly. |
| **4. Evaluation** | **1.25** | **Table 1** (Blocked observer p99 latency & NVML hardware-counter fidelity at `30s`/`5s`/`1s`, Slurm ops/hr); **Table 2** (Centerpiece: analytic `simgpu` + A100 load-transition fault honesty vs. naive & gap-aware manual baselines + negative rows, live lifecycle recovery, and tamper/drift/redaction integrity); **Figure 2** (1m/5m/20m `vLLM`+`lm_eval` phase amortization via `stats --by-phase`); **Round-Trip** offline recomputation paragraph. | Multi-pillar systems rigor: honest cost, fault-honest multi-metric observability, lifecycle recovery, and reproducible redaction. |
| **5. Usage, Reusability & Artifact** | **0.40** | Usage record / external clean-machine replication + Repurpose Exercise, 3-sentence bundle summary, maintainability contracts (static binary, 45 JSON schemas, `agent-command-policy.json`, 92% coverage, MIT), verified 1-OTP 8-command remote flow, SPEC RG maintenance horizon. | Success stories & `Reusable` / SPEC RG criteria. |
| **6. Related Work & Limitations** | **0.35** | Positioned vs. `benchkit`, `KLUE`, `AutoBench`, `Theodolite`, `Continuum`, `Kieker`, `LIKWID`, `PARAGRAPH`, `ReFrame`, `JUBE`, `Singularity Compose`, plus admin cluster monitors (`EAR`, `ClusterCockpit`, `DCGM-Exporter`, `Zeus`) & recent Slurm bars (`SlurmHUD`, `SlurmBar`); explicit **Limitations** paragraph (single allocation, single site, `unobserved_tail`, latest-attempt summary, offline attribution exclusion). | ICPE community grounding & candor. |
| **7. Conclusion & Outlook** | **0.10** | Crisp takeaway + ~100-word **Future Work** on measurement-grounded ambient & AI copilots (`events.jsonl`, `x-slurm.phases`, numbers-by-reference declarative extractors) + ACM AI-use disclosure note. | Clean close & visionary yet grounded outlook. |
| **References** | **<=1.00** | ~28–35 references (matching `Reusable` exemplars: 22–48 refs). | — |

**Explicitly excluded from the 4-page paper:** installation steps, full CLI catalog, backend matrix, internal crate module map, and cache directory internals — all deferred to `ARTIFACT_README.md` and the published manual.

### 6.2 Demo Video Storyboard (<=5:00 Maximum — Strictly Shipped Binaries Only)

*Single takeaway:* A ~20-line declarative spec becomes a fault-honest, phase-attributed multi-service GPU experiment on Slurm, and every paper figure and table regenerates deterministically on a laptop without Slurm or a GPU.

| Timestamp | On Screen | Message / Claim Shown |
| :--- | :--- | :--- |
| **0:00–0:25** | Scroll a messy hand-written server+client `sbatch` script; pose *"when a node's sampler drops mid-run, does your script warn you or silently report bad numbers?"* | Motivation: brittle multi-service Slurm glue & silent measurement failure. |
| **0:25–1:00** | Listing 1 spec + site overlay → `hpc-compose plan --show-script` → `explain` → `diff --against-spec --fail-on-change` | Inspectable compilation, overlay portability & pre-submit drift gating. |
| **1:00–2:15** | Live `dev-cluster` (`./check.sh slurm`): `up` → upgraded `watch` TUI (attention row, phase strip, `complete_on`, live `restart`, `cancel --graceful`) → 35s split-screen operational triage drill (manual `squeue`/`sacct`/`tail` vs. `hpc-compose`) | Real 3-node Slurm lifecycle, recovery & daily-driver UX on a laptop. |
| **2:15–3:05** | Controlled 1-of-2-node GPU coverage outage on `dev-cluster` (`watch` attention row firing, `CollectorCoverage` degraded flag, watchdog refusing unsafe idle claim) | Honest, degradation-aware observability. |
| **3:05–4:15** | Exported A100 archive (`jobs export --verify` + `--offline --archive-root`): `status`, `stats --summary --by-phase`, `diff --jobs --format csv` (`+ host` rows), regenerating Figure 2 & Table 2 (plus optional sealed `report.html` preview) | Real A100 measurements verified & regenerated deterministically offline. |
| **4:15–4:55** | Table 1 cost/fidelity highlight + `./check.sh all` final summary (`PASS` lines, `"known answer, simulated GPU"` vs. `"replay, real A100"`, ~30 min measured duration) | One-command reviewer verification. |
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
- [ ] **M6.5 (Dec 10–18, 2026 — Path A freeze; or Dec 10–23 gated Path B) — Pre-Freeze Wave 1 Hardening, Pre-Flight Checks & `v0.4.0` Tag**
  - Execute Day-1 pre-flight checks (`MaxStepCount`, HAICORE NVML energy counter & GRES spelling, `dev-cluster` `node1` `simgpu` GRES fix, PATH-shadow `nvidia-smi`).
  - Ship P0 state-machine bugs + ~1.5d `watch_ui.rs` fixes (`r` confirm modal, dedicated attention row, `HintContext`, `STOP`, fleet watts, terminal hold summary), read-side `stats --by-phase` (`queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail`), `HostFacts` + `evidence` in `diff.rs`, `"attempt k of n only"` disclosure, fault/counter evaluation harness, and `spec-reference.md:1194` curl-example cleanup.
  - Fold `[Unreleased]` changelog fixes, add author ORCIDs, confirm CI + `just test-linux` + `just dev-cluster-e2e` green, tag **`v0.4.0`**, and merge the automated `Formula/hpc-compose.rb` PR.
- [ ] **M7 (Dec 19, 2026 – Jan 10, 2027) — Real Pinned A100 Campaigns & Publish-Safe Export**
  - Execute 1-rep pilot then full repeated campaigns strictly with tagged `v0.4.0` on pinned single-node HAICORE `normal` A100 (~40–50 GPU-h): Blocked Perturbation & NVML Fidelity (Table 1), Load-Transition Blackout & Analytic Fault-Honesty / Recovery / Integrity Campaign (Table 2), and 1m/5m/20m Coupled `vLLM` + `lm_eval` Phase Amortization (Figure 2).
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
- [ ] Confirm site permission (e.g., HAICORE@KIT) to publish redacted telemetry/`sacct` run archives and exact acknowledgment wording.
- [ ] Confirm paper co-authors, add author **ORCID ID(s)** to `CITATION.cff`, `.zenodo.json`, and `codemeta.json`, and confirm the named institutional maintainer for SPEC RG.
- [ ] Confirm travel/budget plan for ICPE 2027's mandatory **in-person presentation and full-rate registration** in Gothenburg.
- [ ] Reserve the **Zenodo DOI** before submission and add it to `CITATION.cff`.
- [ ] Identify one non-author colleague to perform the clean-machine `./check.sh all` walkthrough.
- [ ] Check whether an audited cluster usage record or external/second-site Slurm adoption story can be documented in Section 5.
