# Redaction, Privacy Policy, and Hardware Disclosure

This document records the hardware provenance, redaction rules, and residual privacy boundaries of the ICPE 2027 artifact corpus in `artifact/` accompanying:

> Nicolas Schuler, Vincenzo Scotti, and Raffaela Mirandola (KIT). *hpc-compose: Declarative, Fault-Honest Multi-Service Performance Experiments on Shared Slurm Clusters.* ICPE '27 Companion, Artifact Evaluation Track.

## 1. Measurement Hardware and Software Environment

- **Bare-metal GPU Slurm host (77-trial randomized-complete-block campaign, 3 h 38 m, 0 failures):**
  - Scheduler: Slurm `26.05.5`, `CgroupJobIdPaths=yes`
  - OS / Kernel: Arch Linux, Linux `6.18`
  - CPU / Memory: Intel Core i9-14900KF (pinned to 16 P-core threads), 64 GiB RAM, local NVMe
  - GPU / Driver: NVIDIA GeForce RTX 4090 (24 GiB VRAM), driver `620.85.02`, persistence mode enabled
  - Container runtimes: NVIDIA Pyxis / Enroot `4.2.0` and Apptainer `1.6.0`
  - Tool version: 77-trial RTX 4090 archive collected on `hpc-compose v0.5.2` (sealed `host.json` records `runtime_backend: "pyxis"` with Enroot's `runtime_version: "4.2.0"`, prefixed `"enroot 4.2.0"` from `v0.5.4`), verified and replayed offline with `hpc-compose v0.5.4` (including the undersampling comparison gate)
  - Pre-flight sensor verification (`pilot_report.json`): 1 Hz NVML cumulative energy counter (`14/14` unique steps, `0.0 s` flat streak), `40.3 ms` p95 idle sampler tick latency.
- **Containerized multi-node cluster (`../dev-cluster/`, 3-node Slurm `25.11` with `simgpu`):**
  - Used for multi-node 1-of-2-node GPU collector outage, Slurm `TIMEOUT` reconciliation, warm-server `restart` + `complete_on` + `cancel --graceful` artifact salvage, marker+log phase conservation, and 2-node 30 s `srun` step-count scaling.

## 2. Publish-Safe Export Allowlist (`archive.tar.gz`)

`archive.tar.gz` was generated directly by `hpc-compose jobs export --ro-crate --tarball --report --sign` and is shipped **byte-for-byte untouched** so reviewers can verify its cryptographic digests (`archive/SHA256SUMS`), RO-Crate 1.1 (Process Run Crate 0.5) metadata (`archive/ro-crate-metadata.json`), SLSA Provenance v1 (`archive/provenance-statement.json`), and Ed25519 `SSHSIG` signatures (`archive/SIGNATURES`, `archive.tar.gz.sha256.sshsig`) using `campaign_ed25519.pub`.

By default, `hpc-compose jobs export` enforces a strict allowlist:

- **Included (pseudonymized):** structured job records, GPU/CPU/Slurm telemetry JSONL, coverage logs, lifecycle event logs, sanitized spec summaries, `bundle-receipt.json`, `redaction-report.json`, SLSA Provenance v1, RO-Crate 1.1 (Process Run Crate 0.5) JSON-LD, `SHA256SUMS`, `SIGNATURES`, and self-contained zero-CDN `report.html`.
- **Excluded by default (only SHA-256 digests retained in `bundle-receipt.json`):** raw `.sbatch` scripts, diagnostic dumps, `gpu_processes.jsonl` (host process names), `.env` files, raw phase-marker payloads, raw stdout/stderr logs, and raw job artifacts.
- **Deterministic pseudonymization:** cluster hostnames (`node-01`), GPU UUIDs (`gpu-01`), filesystem paths, Slurm billing accounts, and credential/token patterns are deterministically pseudonymized and audited in `archive/redaction-report.json`.

## 3. Out-of-Band Ground Truth Redaction (`truth/` and `campaign_manifest.json`)

Because `truth/` and `campaign_manifest.json` were captured out-of-band by the benchmark harness (external 1 Hz NVML reference `nvml_ref.jsonl`, paired `nvidia-smi --loop=1` `manual.csv`, `sdiag` deltas, and `hpc-compose up` stdout), those files originally contained the local lab hostname, username, GPU UUID, and local scratch paths. Before packaging this artifact bundle, all raw identifiers in `truth/` and `campaign_manifest.json` were deterministically replaced using the same pseudonyms as `archive/`:

| Raw site identifier category | Deterministic pseudonym in bundle |
| --- | --- |
| Lab host / FQDN | `node-01` / `node-01.example.invalid` |
| GPU hardware UUID | `gpu-01` |
| Local username / home path | `researcher` / `/home/researcher` |
| Local repository / campaign / cache paths | `<repo>`, `<campaign>`, `<campaign-root>`, `<cache-dir>/base` |

All numeric telemetry columns (`ts_unix`, `monotonic_s`, `total_energy_mj`, `delta_energy_j`, `power_mw`, `util_gpu_pct`, latencies, and `sdiag` counters) are completely unaltered; `truth/SHA256SUMS` and `campaign_SHA256SUMS` seal the redacted files, and `./artifact/check.sh offline` verifies byte-identical table/macro/figure recomputation.

## 4. Audited Canary Coverage and Documented Residual Boundaries

`canary_audit.json` records a live audit injecting 15 in-policy secret/identifier canaries (API tokens, URL credentials, `#SBATCH --mail-user`, hostnames, accounts, GPU UUIDs, home paths) plus 2 documented policy boundaries:

- **15/15 in-policy canaries caught** (redacted or excluded by allowlist).
- **2/2 documented boundaries verified:**
  1. Short environment values (`< 8` characters) are not heuristically scrubbed unless matched by a sensitive key name.
  2. Opt-in `--include-artifacts` explicitly includes user-selected artifact payloads when requested by the exporter.
- **Zero raw host/user/UUID leaks:** `./artifact/check.sh offline` runs an automated structural pattern scan across the extracted archive and artifact bundle to confirm zero residual raw GPU UUIDs, non-pseudonymized user home paths, or workstation hostnames.
