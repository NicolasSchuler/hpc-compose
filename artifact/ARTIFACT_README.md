# `hpc-compose` ICPE 2027 Artifact Evaluation Guide

This repository-integrated verification bundle accompanies the ICPE 2027 Artifact Evaluation Track paper:

> Nicolas Schuler, Vincenzo Scotti, and Raffaela Mirandola (KIT). *hpc-compose: Declarative, Fault-Honest Multi-Service Performance Experiments on Shared Slurm Clusters.*

- **Tool repository:** <https://github.com/NicolasSchuler/hpc-compose>
- **Archival concept DOI:** <https://doi.org/10.5281/zenodo.25294788>
- **Evaluated release:** `v0.5.4+` (single static MIT-licensed Rust binary; sealed 77-run RTX 4090 campaign archive collected on `v0.5.2` and replayed offline with `v0.5.4+` undersampling gates)

---

## 1. Zero-Install Offline HTML Reports

All exported HTML reports work 100% offline with zero external CDN requests. After extracting [`archive.tar.gz`](archive.tar.gz) (or running `./artifact/check.sh offline`), you can open the bundled 77-run campaign report or regenerate the two single-run reports featured in Figure 1:

```bash
tar -xzf artifact/archive.tar.gz -C /tmp
# Campaign summary report across all 77 RTX 4090 runs:
#   /tmp/archive/report.html

# Regenerate the two Figure 1 single-run reports on demand (offline, read-only):
hpc-compose stats --archive-root /tmp/archive --job-id 205 --by-phase --html /tmp/report-job-205.html
hpc-compose stats --archive-root /tmp/archive --job-id 194 --html /tmp/report-job-194.html
```

- **Job 205** (`vLLM` CUDA-graph + `lm_eval` `GSM8K`): phase-attributed timeline separating declared `model_load` idle from active `eval`.
- **Job 194** (30 s injected `nvidia-smi` blackout): hatched `no telemetry` gap without interpolation, `>= 2.97 Wh` lower bound, and `71.2%` telemetry uptime (below the 95% threshold, so the run is excluded automatically).

---

## 2. Requirements and Quickstart

- **Offline verification (`./artifact/check.sh offline`, ~13 s):**
  - Python **3.11+** (standard library only; zero `pip` installs)
  - `hpc-compose` binary (`v0.5.4+`, including undersampling energy-comparison gating) built from the repository root (`cargo build --release --locked`) or pointed to via `HPC_COMPOSE_BIN=/path/to/hpc-compose`
  - Optional: `ssh-keygen` (OpenSSH 8.0+) for detached `SSHSIG` verification (built-in Rust verifier also checks `archive/SIGNATURES`)
- **Live 3-node Slurm drills (`./artifact/check.sh slurm` or `./artifact/check.sh all`, ~4-6 min):**
  - Docker or Podman + `docker compose` (runs the repository's unprivileged 3-node Slurm 25.11 [`../dev-cluster/`](../dev-cluster/README.md) with simulated GPUs — no physical GPU or HPC cluster required)

Run the offline verifier from the repository root:

```bash
cargo build --release --locked
./artifact/check.sh offline
```

Or specify a locally built binary explicitly:

```bash
HPC_COMPOSE_BIN=/path/to/hpc-compose ./artifact/check.sh offline
```

To run both offline replay verification and live 3-node Slurm container drills (set `DEVCLUSTER_REPS=3` for 3-repetition statistical verification, emitting structured per-repetition numeric JSON via `check.sh slurm` / `--reps 3 --out`, and `DEVCLUSTER_E2E_DOWN=1` to tear down containers afterward):

```bash
./artifact/check.sh all
```

---

## 3. Repository-Integrated Artifact Layout

`artifact/` stores only the non-duplicated campaign evidence, expected outputs, and exercise specs; verification scripts, JSON schemas, and the 3-node `dev-cluster` live in their canonical repository locations.

| Path | Purpose |
| --- | --- |
| [`check.sh`](check.sh) | One-command verifier (`offline`, `slurm`, `all`); verifies `archive.tar.gz.sha256` and extracts `archive.tar.gz` into a temporary directory on the fly |
| [`REDACTION.md`](REDACTION.md) | Hardware disclosure, allowlist policy, pseudonymization rules, and residual boundaries |
| [`archive.tar.gz`](archive.tar.gz) (+ `.sha256`, `.sshsig`, `campaign_ed25519.pub`) | Sealed 77-run RTX 4090 archive (`SHA256SUMS`, `SIGNATURES`, `ro-crate-metadata.json`, `provenance-statement.json`, `report.html`), digest, detached Ed25519 signature, and public key |
| `truth/`, [`campaign_manifest.json`](campaign_manifest.json), [`campaign_SHA256SUMS`](campaign_SHA256SUMS) | Redacted out-of-band 1 Hz NVML truth, paired `manual.csv`, latency JSONs, `sdiag` deltas, and cross-bound checksum manifest (unpack `archive.tar.gz` before running `sha256sum -c campaign_SHA256SUMS` manually) |
| [`canary_audit.json`](canary_audit.json), [`pilot_report.json`](pilot_report.json), `devcluster_*.json` | Live redaction/tamper/drift audit, 5-point hardware preflight report, and 3-node `dev-cluster` drill summary/metrics (`./artifact/check.sh slurm` / `scripts/devcluster_eval_drills.sh --reps 3 --out` generates structured per-repetition numeric JSON) |
| `expected/` | Expected `table1.{json,tex,md}`, `table2.{json,tex,md}`, `paper_macros.tex`, `phase_breakdown_data.json`, and `phase_breakdown.svg` |
| `specs/` | Validated Listing 1 spec ([`listing1-vllm-phase-eval.yaml`](specs/listing1-vllm-phase-eval.yaml)) plus the Repurpose Exercise starter and solution specs |
| `../scripts/benchmark/` | Pure-Python analysis, plotting, baseline scoring, and RO-Crate 1.1 (Process Run Crate 0.5) / canary verification scripts |
| `../scripts/devcluster_eval_drills.sh` | Live 3-node Slurm drill runner emitting structured per-repetition JSON (`--reps N --out PATH`) |
| `../schema/`, [`../agent-command-policy.json`](../agent-command-policy.json) | Core YAML/settings JSON schemas, `design-tokens.json`, `agent-command-policy.json`, and all 53 versioned CLI output JSON schemas (`../schema/outputs/`) |
| [`../dev-cluster/`](../dev-cluster/README.md) | Self-contained 3-node Slurm 25.11 container cluster with simulated GPUs (`simgpu`) |

---

## 4. Paper Claims-to-Evidence Mapping

| Paper Claim / Artifact | Automated Check in `./artifact/check.sh` | Source Evidence |
| --- | --- | --- |
| **Listing 1** (valid `version: "2"` `vLLM` + `lm_eval` spec with phases, extraction, and profiler `wrap`) | `offline`: runs `validate`, `lint`, `render`, and `shellcheck` on `artifact/specs/listing1-vllm-phase-eval.yaml` | [`specs/listing1-vllm-phase-eval.yaml`](specs/listing1-vllm-phase-eval.yaml) |
| **Table 1** (p99 latency within `+/-0.6%`, TOST `+/-5.0%`, `manual_loop` `+0.9%` steady / `+0.6%` bursty, `30s` `-30.8%` undersampled `†` vs. `5s` `+3.4%` bursty `‡`, `4.3x` RPC jump at `1s`) | `offline`: regenerates `table1.tex` and diffs byte-for-byte against `expected/table1.tex` | `archive.tar.gz` + `truth/` + `campaign_manifest.json` |
| **Table 2** (30s undersampled 6-7 sample gate `11/11` across 6 fidelity + 5 perturbation trials, 30 s & 120 s RTX 4090 blackouts: `5/5` B/D/G for both careful 95%-gated script & `hpc-compose` vs. `0/5` naive, `0` false exclusions across 46 adequately sampled clean trials; Pyxis/Enroot vs. Apptainer start-up vs. eval row; 15/15 redaction canaries, 2/2 boundaries, 1-byte tamper, `slurm.time` drift, RO-Crate 1.1 / Process Run Crate 0.5) | `offline`: runs per-job `stats`/`diff` undersampling checks, regenerates `table2.tex`, runs `jobs export --verify`, independent RO-Crate 1.1 check (`764` hashes), 1-byte tamper test, and live `verify_integrity.py canary-audit` | `archive.tar.gz`, `truth/`, `canary_audit.json`, `../scripts/benchmark/verify_integrity.py` |
| **Simulated-cluster drills (Section 3.2)** (3/3 across 5 multi-node & lifecycle drills + 2-node 30 s step scaling `8/18/60`) | `offline`: verifies `devcluster_lifecycle_results.json`; `slurm`: re-runs all 5 drills live on 3-node `dev-cluster` via `scripts/devcluster_eval_drills.sh --reps N --out PATH` to generate structured per-repetition numeric JSON | `devcluster_lifecycle_results.json`, `devcluster_extra_metrics.json`, `../dev-cluster/` |
| **Figure 1** (Job 205 phase attribution & Job 194 30 s blackout lower bound) | `offline`: verifies Job 205 and Job 194 telemetry via `hpc-compose stats --archive-root` | `archive/.hpc-compose/205/`, `archive/.hpc-compose/194/` |
| **Figure 2** (CI-verified within-tier whole-job vs. `eval`-only ranking inversion on `vLLM` + `GSM8K`) | `offline`: regenerates `paper_macros.tex`, `phase_breakdown_data.json`, and `phase_breakdown.svg`, diffing byte-for-byte against `expected/` | `archive.tar.gz` + `campaign_manifest.json` |
| **Backend portability** (Pyxis / Enroot 4.2.0 vs. Apptainer 1.6.0 identical 21,042 MiB VRAM & 5-phase conservation) | `offline`: inspects portability trials in `campaign_manifest.json` & extracted `archive/` | `archive/.hpc-compose/221..224/`, `../scripts/benchmark/specs/apptainer-overlay.yaml` |
| **Contract reusability** (53 versioned JSON schemas + `agent-command-policy.json`) | `offline`: validates JSON syntax of all 53 output schemas and policy file | `../schema/outputs/`, [`../agent-command-policy.json`](../agent-command-policy.json) |

---

## 5. 10-Minute Repurpose Exercise

This exercise tests adapting `hpc-compose` to a new coupled multi-service workload with custom semantic phases and regex metric extraction (no GPU required).

1. **Inspect and validate the starter spec** ([`specs/repurpose-starter.yaml`](specs/repurpose-starter.yaml), which runs a Python HTTP server and a client without phases or metric extraction):

   ```bash
   hpc-compose validate -f artifact/specs/repurpose-starter.yaml
   hpc-compose plan -f artifact/specs/repurpose-starter.yaml
   ```

2. **Add custom phases and extraction:** Copy `artifact/specs/repurpose-starter.yaml` to `my-experiment.yaml` and add under `slurm:`:
   - `phases:` defining `startup` (`server:started` -> `server:healthy`, `expect_idle: [gpu]`), `warmup` (`client:started` -> `client:marker`), `compute` (`client:marker` -> `client:exited`), and `teardown` (`client:exited` -> `server:exited`).
   - `extract:` capturing `Throughput:\s*(?P<value>[0-9]+(?:\.[0-9]+)?)\s*items/s` from service `client` with unit `items/s` and `direction: higher_is_better`.
   Compare with the reference solution in [`specs/repurpose-solution.yaml`](specs/repurpose-solution.yaml).

3. **Compile and inspect the generated Slurm script (offline, zero cluster required):**

   ```bash
   hpc-compose validate -f artifact/specs/repurpose-solution.yaml
   hpc-compose render -f artifact/specs/repurpose-solution.yaml --output /tmp/repurpose.sbatch
   head -n 60 /tmp/repurpose.sbatch
   ```

4. **Optional (with Docker/Podman):** Execute `artifact/specs/repurpose-solution.yaml` live inside `dev-cluster/`, then inspect phase-attributed stats and extracted throughput via `hpc-compose stats --by-phase --format json` and export a redacted bundle via `hpc-compose jobs export --report`.
