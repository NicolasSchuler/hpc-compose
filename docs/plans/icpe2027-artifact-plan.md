# ICPE 2027 Artifact Evaluation Track Plan (Standalone Tool Artifact)

This document tracks the execution plan for submitting `hpc-compose` as a standalone **Tool Artifact** to the **ICPE 2027 Artifact Evaluation Track** (18th ACM/SPEC International Conference on Performance Engineering, Gothenburg, Sweden, May 24–28, 2027).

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
- **ACM Policy Compliance:** ORCID IDs for all authors, MIT license, and explicit AI-tool disclosure per the [ACM Policy on Authorship](https://www.acm.org/publications/policies/new-acm-policy-on-authorship).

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

1. **Inspectable-by-Construction Compilation & Stateless Reconciliation:** `plan --show-script`, `explain`, `validate`, `lint`, `preflight`, and `up --dry-run` let researchers audit the exact generated `#SBATCH` script before burning GPU-hours. Architecturally, **Slurm (`slurmctld`/`slurmdbd`) remains the durable control plane**, while `hpc-compose` provides a stateless `kubectl`-like declarative UX (`up`, `diff --against-spec --fail-on-change`, `status --verify`, `down`, `down --graceful`, `cancel`, `shell --service`) coupled with an **ephemeral in-allocation supervisor** and a shared-storage file control channel (no persistent login-node daemon).
2. **Built-In Experiment Artifact Management (`x-slurm.artifacts` + `artifacts` + `pull`):** Declarative teardown collection (`collect: always|on_success|on_failure`) with opt-in compute-node hashing (`x-slurm.artifacts.digests: true`), named `bundles` (e.g., `metrics`, `checkpoints`), versioned teardown `ArtifactManifest` (schema v4, distinct from export `ArtifactBundleProvenance` schema v2), lock-protected per-target rename publication with rollback, standard `sha256sum -c` `.sha256` sidecars and `--tarball` hashes (`_hpc-compose/bundles/<bundle>.{json,sha256}`), and read-only print-only `pull` (`pull --remote --exported`) emitting working `rsync` commands — turning every Slurm run into a self-describing, verifiable artifact bundle automatically (a standout meta-capability for an Artifact Evaluation Track).
3. **Dual-Role Cluster CLI & One-OTP Laptop Thin Client (`--remote`):** The exact same static binary runs natively on the cluster login node *and* on a researcher's macOS/Linux laptop as a thin client (`up/status/ps/watch/logs/stats/debug/cancel/down/pull/diff/artifacts/reach --remote`), featuring **one-OTP-per-session SSH ControlMaster multiplexing** (verified end-to-end in `scripts/devcluster_otp_e2e.sh`), version-pinned self-bootstrapping `--remote-install`, confirmation-gated `rsync` sync, laptop-side `diff --remote --against-spec`, local foreground port-forwarding via `reach --remote`, and SSH-friendly interactive tools (`watch` TUI with OSC-52 clipboard, `logs --tmux`, `shell --service`, `notebook`, `reach`). None of the compared ICPE tools addresses 2FA-protected HPC login-node ergonomics.
4. **Epistemic Honesty in Observability:**
   - `CollectorCoverage` explicitly records `scope: allocation | batch_node | unknown` plus `degraded: bool`, `reason`, `degraded_ticks`, and per-interval `coverage.jsonl` entries (with sticky degradation in `meta.json`) whenever multi-node `srun` fan-out fails or drops a node.
   - Always-on allowlisted `<job>/host.json` captures redaction-safe hardware/Slurm/runtime facts, while `stats --summary` and `diff --jobs --format csv` compute deterministic time-integrated telemetry rollups (`observed_seconds`, `uncovered_seconds`, `idle_gpu_seconds`, `ready_at` phase timings) both live and offline via read-only `--archive-root`.
   - Two-stage cgroup-based per-service GPU attribution obeys **"null, never guess"** on shared GPUs, MIG slices, or unrecognized cgroups.
   - `status --verify` cross-checks Slurm accounting vs. local `state.json` without mutating state.
   - Advisory `watchdog` warnings distinguish `resident_idle` vs. `idle` and `io_wait_like` vs. `wrapper_stuck` over sustained history windows.
5. **Formal Extension & Maintainability Contracts (ACM `Reusable` Hook):**
   - Single static Rust binary (no Python/venv cliffs on login nodes), strict acyclic module DAG enforced by `tests/architecture_contracts.rs`, ~1,800+ unit/integration tests, and 92% line / 91% region / 88% function core coverage gates (`justfile`).
   - **45 versioned JSON output schemas** (`schema/outputs/`, validating CLI `--format json` command outputs — not raw on-disk runtime files), documented [JSON Output Stability Policy](../src/json-output-stability.md), typed exit-code catalog (`docs/src/exit-codes.md`), JSON Schema for specs (`schema/hpc-compose.schema.json`), and `ClusterProfile` portability.
6. **Explicit Non-Goals, Management-Layer Boundary & Terminology Discipline:**
   - Explicitly state non-goals in the paper: single allocation only, **no persistent cluster/login-node Kubernetes-style control plane or cross-allocation scheduler** (login nodes kill long-running user daemons and rotate across login hosts; keeping zero external daemon is a core clarity advantage over `Theodolite`/`DMBench`), no custom container networking, no built-in statistical sweep/plotting engine, and no code-level tracing or hardware counter profiling.
   - Note the lifecycle command boundary clearly: `cancel` sends `scancel` and keeps tracked metadata; `down` cancels/reaps tracked state (auto-exporting collected artifacts unless `--no-export` is set); `down --graceful` (and `cancel --graceful`) writes a shared-storage control request so the in-allocation supervisor stops services cleanly, saves state/artifacts, and exits before cleanup.
   - Structure reproducibility claims along ACM's three levels (matching `benchkit`): **Repeatability** (same cluster, warm cache, repeated runs with CIs), **Reproducibility** (reviewer bundle + redacted archive), and **Replicability** (optional second backend/site).
   - Keep wording strictly faithful to code:
     - *Local sources* are SHA-256 content-addressed; *dataset cache keys* use URI+revision+kind with opportunistic digests (`src/cache/dataset.rs`); *base images* are reference-keyed with resolved registry digests recorded when available.
     - `diff` (pairwise, N-way `--jobs` matrix, and `--against-spec --fail-on-change`) compares outcome, provenance, resources, effective config, and (in `--jobs`) a fixed set of measured run-level summary metrics (`queue_wait_s`, `time_to_ready_s`, `wall_s`, `gpu_util_mean_pct`, `gpu_mem_peak_mib`, `idle_gpu_s`, `observed_s`, `uncovered_s`) — not custom user metrics or scores.
     - Telemetry is sampled periodically in the same tick with per-node, per-interval coverage recorded (no cross-node clock-sync claim).

---

## 3. Pre-Freeze `v0.4.0` Additive Improvements & Release Hygiene

> [!IMPORTANT]
> **Golden Rule:** Complete all additive improvements, fix doc/version drift, and **tag `v0.4.0` BEFORE running the final GPU cluster campaigns**, so every number in the paper and every archive file comes from the exact published release binary. (Milestones `M0`–`M6` shipped across `v0.3.0` and `v0.4.0` on `main`.)

### 3.1 Milestone-Gated `v0.3.0` Improvements (`M0`–`M6`)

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
7. **M6 — Dev-Cluster Integration, Offline Archive Replay & `v0.3.0` Freeze (`dev-cluster/`, `scripts/devcluster*_e2e.sh`, `tests/archive_replay.rs`, `examples/`):**
   - Upgrade `dev-cluster/specs/multi-service.yaml` (`complete_on: [client]`, `x-slurm.metrics: [cpu]`), `scripts/devcluster_e2e.sh`, and `scripts/devcluster_otp_e2e.sh` (end-to-end single-OTP proof including `artifacts --remote --tarball`, `diff --remote`, `reach --remote`, `pull --remote --exported`, `rsync`, and `sha256sum -c`).
   - Add `tests/archive_replay.rs` verifying `--archive-root` replay and mutation rejection; digest-pin `dev-cluster/Dockerfile` and benchmark examples; prepare and verify `v0.3.0`.

### 3.2 Release Hygiene & Drift Cleanup Checklist (Before Tagging `v0.4.0`)

- [x] Bump versions consistently across `Cargo.toml`, `CITATION.cff`, `README.md` citation block, `CHANGELOG.md`, `.zenodo.json`, and `codemeta.json` (currently `0.4.0`; `Formula/hpc-compose.rb` updates via the release workflow's automated formula PR once `v0.4.0` is tagged).
- [x] Add `.zenodo.json` and `codemeta.json` to the repository root.
- [x] Purge references to deleted commands (`new`, `setup`) and the non-existent Language Server from `docs/src/`; add a `project_contracts` test verifying every documented CLI subcommand exists in Clap help output.
- [x] Pin all benchmark/artifact example image references by `@sha256:` digest (`vllm-openai`, `eval-harness`, `dev-cluster/Dockerfile`).
- [ ] Add reserved Zenodo DOI to `CITATION.cff`, confirm `just ci` / `just docs-check` / `just examples-check` / `just dev-cluster-e2e` pass, tag **`v0.4.0`**, and merge the automated Homebrew formula PR.

---

## 4. Empirical Evaluation & "Success Stories" (Zero Invented Novelty)

Rather than qualitative feature tours or confounded single runs, run **three compact, statistically sound measurement studies** of `hpc-compose` itself on the production Pyxis/Enroot GPU Slurm cluster (plus optional enhancers if schedule allows).

### Experimental Hygiene Rules (Every Study)

- **Hold hardware constant:** Run compared configurations back-to-back on the **same pinned node(s)** (e.g., via `hpc-compose alloc` or fixed nodelist). Never confound an experimental factor with scheduler node assignment.
- **Repeat & randomize:** At least **10 repetitions** per cell for short runs (**5** for cold-cache pulls), randomized run order; report **mean, 95% confidence interval**, and ship full raw data.
- **Pin & record everything:** Pin all container images by `@sha256:` digest; capture GPU model, driver, Slurm version, OS/kernel, and `v0.3.0` commit in the archive.
- **State transfer conditions:** Explicitly state what should replicate quantitatively vs. qualitatively on other hardware.
- **Pilot first:** Run 1 repetition end-to-end and verify all analysis scripts parse before launching full campaigns.

### Core Studies (Must-Have Minimum Viable Set)

| Study | Core Question | Design & Repetitions | Reported Metrics | Reviewer Verification |
| :--- | :--- | :--- | :--- | :--- |
| **1. Sampler Overhead & Fidelity** *(Table 1)* | What does periodic `srun` telemetry cost the job/scheduler, and how accurate is it? | Sampler `off`, `30s`, `5s` (default), `1s` on fixed-work CPU and GPU inference runs across 1, 2 (and 4 if available) nodes; 10 reps/cell. | Wall-time & throughput delta (95% CI), sampler CPU-s, `srun` steps/hr, error vs. independent `nvidia-smi` log & `sacct` totals. *(Null result within noise—like `benchkit`'s <2.2%—is a strong positive result; if `1s` fan-out shows cost, report it and recommend an interval!)* | Reduced CPU study live in Slurm container (trend only, with VM/container timing caveat) + full Table 1 regenerated from GPU archive. |
| **2. LLM-Serving Allocation Lifecycle & Coverage Honesty** *(Figure 2)* | Where do GPU-seconds go in a coupled `vLLM` + eval client Slurm job, and does coverage degrade honestly? | 10 reps on fixed GPU node(s) using Listing 1 spec (with declarative teardown vs. legacy 5s sentinel loop); plus 1 controlled degraded-coverage run where fan-out fails on one node. | Per-phase timeline (prep, boot-to-ready, client eval, teardown) overlaid with GPU utilization; ICPE '26 LLM metrics (**makespan, JCT, tail TTFT**), allocated-but-idle GPU-s, before/after teardown waste, and explicit degraded coverage flag in `stats`. | Live synthetic server/client + degraded-coverage test in Slurm container + Figure 2 regenerated from GPU archive. |
| **3. Hand-Written `sbatch` Equivalence Baseline & Cache Savings** *(Table 2)* | Does `hpc-compose` add startup/teardown cost over a clean expert script, and what does warm caching save? | Minimal, **functionally equivalent** hand-written `sbatch` (shipped in `baseline/`) vs. `hpc-compose` (10 randomized reps each); plus 5 cold vs. 10 warm image/model prep runs. | Time-to-ready, client-exit-to-job-end, idle GPU-s, fair user-authored LoC (YAML vs. equivalent hand-written script—*never* vs. the ~1,000-line generated supervisor), static errors caught pre-submit (`validate`/`lint`/`preflight`), and cold vs. warm prep times (labeled network-dependent). | Reduced baseline comparison live in Slurm container + Table 2 regenerated from GPU archive. |

### Optional Enhancers & Concrete "Success Stories" (Cut First If Time Runs Tight)

- **In-Allocation Concurrency Sweep & `diff`:** 4 client-concurrency levels × 5 reps on one pinned node; show throughput/tail latency and `hpc-compose diff` confirming only the varied parameter changed.
- **Cross-Backend / Second-Site Replicability Check:** Same spec on Apptainer (or a second Slurm cluster) verifying equal state transitions and telemetry schema.
- **Auditable Cluster Usage Record:** Scripted aggregate count from real tracked runs / `sacct` (jobs submitted, GPU-hours, specs, backends — subject to site policy approval).
- **Independent Clean-Machine Replication:** Have one researcher outside the author group execute `./check.sh all` on a fresh laptop before submission and document the outcome in Section 5.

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
├── baseline/               # Functionally equivalent hand-written sbatch scripts
├── archive/                # Redacted GPU cluster run archives + redact.py + REDACTION.md
├── analysis/               # Deterministic script per paper figure & table + expected/
├── image/                  # Digest-pinned Dockerfiles + build logs (+ offline tarballs in Zenodo)
├── video/                  # <=5:00 demo video file archived directly in Zenodo
├── paper/                  # Submitted 4-page PDF
└── LICENSE  CITATION.cff  .zenodo.json  codemeta.json  SHA256SUMS
```

### 5.2 Four-Stage Zero-Slurm Reviewer Path (Target: ~35 min Total; Replace with Measured Times)

| Stage | Command | What It Verifies | Target Time | Requirements |
| :--- | :--- | :--- | :--- | :--- |
| **Quick Check** | `./check.sh quick` | Pre-built multi-arch image starts, `hpc-compose --version` matches `v0.3.0`, Listing 1 compiles deterministically, first claim prints `PASS`. | ~2 min (after image load) | Rootful Docker or rootful Podman (`amd64` or `arm64`) |
| **Step 1: Static & Pre-Built Tests** | `./check.sh static` | `validate`, `lint`, `plan --show-script`, `render`, `explain --format json`, plus **pre-compiled** `cli_authoring`, `cli_runtime` (fake Slurm/Enroot), and `project_contracts` test binaries (zero cold Cargo compile!). | ~10 min | Same container |
| **Step 2: Live Slurm in Container** | `./check.sh slurm` | Real `slurmctld`/`slurmd`/`slurmdbd` on a login node and two compute nodes: multi-service `depends_on`, readiness gates, declarative teardown, multi-node placement, `x-slurm.metrics` CPU sampling, degraded coverage, site policy (partitions, account, QOS limits), simulated-GPU scheduling and telemetry, synthetic server+client workload, reduced overhead/baseline trends, `status`/`stats`/`logs`/`down`. | ~15 min | Three unprivileged containers (no `privileged: true`, no added capabilities; ~4 GB RAM) |
| **Step 3: GPU Archive Replay & Plots** | `./check.sh archive` | Replay shims (`sacct`/`squeue`/`sstat`) over redacted GPU cluster archive: `status`, `stats`, `diff` (pairwise & N-way), `logs`, JSON schema validation of every archive file, and automated regeneration of Figure 2, Table 1, and Table 2 matching `expected/`. | ~8 min | Same container |
| **Step 4 (Optional): Repurpose Guide** | README Sec. 9 | Guided 10-minute exercise: modify a spec, run `plan`/`lint`/`diff --against-spec`, execute on live Slurm container (or reviewer's own cluster). Directly evidences ACM `Reusable`. | ~10 min | Same container |

### 5.3 Mandatory `ARTIFACT_README.md` Sections (Single Guiding File)

0. **Header:** Paper title, `v0.3.0`, reserved Zenodo DOI, MIT license, contact, badges requested, measured total time & disk/RAM.
1. **What This Artifact Demonstrates:** Numbered paper claims mapped to paper sections.
2. **Artifact Inventory:** Every top-level path with size and SHA-256 checksum.
3. **Requirements & Tested Platforms:** Exact OS/engine versions tested (Apple Silicon macOS + x86_64 Linux + cloud VM), RAM/disk, a statement that no privileged container is needed, explicit statement of zero external network/telemetry after image load, and what is *not* needed (no Slurm account, no GPU).
4. **Quick Check (~2 min):** Single command + expected last lines.
5. **Step-by-Step Evaluation:** Commands, input/output dirs, measured durations, expected terminal lines.
6. **Claims → Commands → Expected Outputs Matrix:** One row per paper claim, checked automatically by `check.sh`.
7. **Regenerating Figures & Tables:** Exact script, input dir, output file, and expected comparison file for Figure 2, Table 1, Table 2.
8. **Tracked Layout, Schemas & Archive Redaction:** `.hpc-compose/` structure, 45 JSON schemas, `jobs export` / `redact.py` rules.
9. **Reusing & Repurposing `hpc-compose`:** 10-minute hands-on extension walkthrough + links to spec reference, JSON stability policy, exit codes, and `ClusterProfile`.
10. **Scope & Limitations (Non-Claims):** Explicitly list what the container cannot validate (Pyxis/Enroot/Apptainer nesting, physical GPUs — the container cluster's two GPUs are simulated and their numbers are not measurements —, cgroup-enforced CPU/memory limits, >2 nodes, absolute timing inside virtualized containers).
11. **Troubleshooting Table:** `Symptom | Cause | Fix` (e.g., port 2222 clash, Podman machine RAM, project directory not writable by the cluster user).
12. **ACM Badge Self-Assessment:** Explicit paragraphs arguing *Available*, *Functional* (documented, consistent, complete, exercisable + CI verification evidence), and *Reusable*.
13. **License, Citation & Review Change Log:** MIT, `CITATION.cff`, exact `v0.3.0` commit, log of any fixes applied during interactive AEC review.

### 5.4 Redaction & Zenodo Archival Blueprint

- **Cluster Data Redaction (`archive/redact.py` + `archive/REDACTION.md`):**
  - Confirm with cluster operators (e.g., HAICORE@KIT) that redacted telemetry/`sacct` data may be published and record required acknowledgment text.
  - Capture runs from a fixed neutral submit path so paths stay clean.
  - Consistently pseudonymize usernames, account/project names, host/node names (preserving node identity across `CollectorCoverage` and `diff`), strip or filter `metrics/diagnostics/` (`nvidia-smi -q` serials/UUIDs, `ibstat`/`ucx_info` fabric IDs), and scan logs/snapshots for tokens. Label the archive **"redacted"**, not "anonymized".
- **Zenodo Record:**
  - Create a **Zenodo draft and reserve the DOI BEFORE February 4, 2027** so the submitted PDF already cites it.
  - Archive: source tarball at `v0.3.0`, static Linux `amd64` + `arm64` binaries + `SHA256SUMS`, offline `docker save | zstd` tarballs for **both `linux/amd64` and `linux/arm64`** (zero dependency on DockerHub/GHCR longevity), redacted GPU archive, `ARTIFACT_README.md` + PDF, `analysis/` + `expected/`, `check.sh`, and the <=5:00 demo video file.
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
| **3. Measurement, Artifacts & Interaction Model** | **0.45** | Collectors, tick interval, `srun` fan-out, `CollectorCoverage` degradation, "null, never guess" GPU attribution, declarative `x-slurm.artifacts` SHA-256 bundles, `SubmissionRecord` + `diff` scope, and dual-role cluster/one-OTP thin-client workflow. | Defines the measurement, artifact, and interaction model honestly. |
| **4. Evaluation** | **1.20** | **Table 1** (Sampler overhead & fidelity at `1s`/`5s`/`30s`, 95% CIs); **Figure 2** (LLM-serving lifecycle timeline with GPU util, idle GPU-s, and declarative-teardown savings); **Table 2** (Functionally equivalent hand-written `sbatch` baseline + cold/warm cache savings). | Quantified benefits, negligible overhead, trust in telemetry. |
| **5. Usage, Reusability & Artifact** | **0.40** | Usage record / independent clean-machine replication, 3-sentence bundle summary, maintainability contracts (static binary, 45 JSON schemas, 92% coverage, MIT), SPEC RG maintenance horizon. | Success stories & `Reusable` / SPEC RG criteria. |
| **6. Related Work & Limitations** | **0.40** | Positioned vs. `benchkit`, `KLUE`, `AutoBench`, `Theodolite`, `Continuum`, `Kieker`, `LIKWID`, `PARAGRAPH`, `ReFrame`, `JUBE`, `Singularity Compose`; explicit **Limitations** paragraph (single allocation, job-level granularity, dev-cluster non-claims, single-site evaluation). | ICPE community grounding & candor. |
| **7. Conclusion** | **0.05** | 2 crisp takeaway sentences (+ ACM AI-use disclosure note). | Clean close. |
| **References** | **<=1.00** | ~28–35 references (matching `Reusable` exemplars: 22–48 refs). | — |

**Explicitly excluded from the 4-page paper:** installation steps, full CLI catalog, backend matrix, internal crate module map, and cache directory internals — all deferred to `ARTIFACT_README.md` and the published manual.

### 6.2 Demo Video Storyboard (<=5:00 Maximum)

*Single takeaway:* A ~20-line declarative spec becomes a measured multi-service GPU experiment on Slurm, and every paper claim and figure regenerates on a laptop without Slurm or a GPU.

| Timestamp | On Screen | Message / Claim Shown |
| :--- | :--- | :--- |
| **0:00–0:25** | Scroll a messy hand-written server+client `sbatch` script; pose *"how long was the GPU idle before request #1?"* | Motivation: brittle multi-service Slurm glue & blind allocations. |
| **0:25–1:05** | Listing 1 spec → `hpc-compose plan --show-script` → `explain --field x-slurm.time` → `diff --against-spec --fail-on-change` | Inspectable compilation & pre-submit clarity. |
| **1:05–2:05** | `./check.sh slurm` in container: real `up` → line watch → readiness gate → synthetic client → declarative teardown → `COMPLETED` | Live Slurm execution on a laptop (no cluster needed). |
| **2:05–2:50** | `hpc-compose stats` CPU telemetry + `CollectorCoverage` block + controlled degraded-coverage run | Honest, degradation-aware observability. |
| **2:50–3:50** | Redacted GPU cluster archive: `status`, `stats`, regenerating Figure 2 timeline; `diff` comparing runs | Real GPU measurements regenerated deterministically. |
| **3:50–4:30** | Overhead Table 1 & hand-written `sbatch` Baseline Table 2 (one crisp sentence each) | Quantified overhead & baseline equivalence. |
| **4:30–4:55** | `./check.sh all` final summary (`PASS` lines + measured total duration) | One-command, ~35-min reviewer verification. |
| **4:55–5:00** | End card: reserved Zenodo DOI, GitHub repo, MIT license | Permanent availability. |

*Production rules:* Record directly from the published reviewer image; large 1080p-readable font; burn-in captions (reviewers often mute); display elapsed wall-clock whenever time-lapsing; show redacted hostnames only; archive the MP4/WebM directly in Zenodo plus a streaming link.

---

## 7. Chair Email, Execution Schedule & Open Logistics

### 7.1 Chair Confirmation Email (Send Week 1 — Dec 7–13)

Bundle all four process questions into one short email to **Lishan Yang** and **Gabriele Russo Russo**:
1. **Double-anonymous exemption:** Confirm that a standalone Tool Artifact paper includes author names and links to our public GitHub repository per the Double-Anonymous FAQ.
2. **Inaccessible GPU Slurm hardware:** Confirm that a live Slurm-in-Docker container (functional lifecycle + CPU telemetry + degraded coverage) paired with a redacted real-cluster GPU run archive and figure-regeneration scripts satisfies the *"specialized hardware"* clause.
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
- [x] **M6 (Dec 24–27, 2026) — Dev-Cluster E2E, Archive Replay & `v0.4.0` Feature Freeze**
  - Upgraded `dev-cluster/` to three unprivileged Slurm 25.11 nodes, shipped `jobs export` + overlays + multi-cluster profiles + `restart` in `0.4.0`, added `tests/archive_replay.rs`, and digest-pinned Dockerfile/examples. *(Remaining before M7: get CI green and tag **`v0.4.0`**.)*
- [ ] **M7 (Dec 28, 2026 – Jan 6, 2027) — Real GPU Cluster Campaigns & Redaction**
  - Execute 1-rep pilot then full repeated campaigns strictly with tagged `v0.4.0` on pinned GPU node(s): Sampler Overhead & Fidelity (Study 1), LLM-Serving Lifecycle + Coverage Honesty (Study 2), Hand-Written `sbatch` Equivalence Baseline + Cold/Warm Cache (Study 3).
  - Run `jobs export` / `redact.py` + verify `REDACTION.md` and `--archive-root` replay.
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

- [ ] Confirm site permission (e.g., HAICORE@KIT) to publish redacted telemetry/`sacct` run archives and exact acknowledgment wording.
- [ ] Confirm paper co-authors (with ORCIDs) and the named institutional maintainer for SPEC RG.
- [ ] Identify one non-author colleague to perform the Week 6 clean-machine walkthrough.
- [ ] Check whether any external/student/colleague usage or second Slurm site can be documented in Section 5.
