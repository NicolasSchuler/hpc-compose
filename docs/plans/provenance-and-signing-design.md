# Provenance Chain, Cryptographic Signing & Container Trust Architecture

**Status:** Decision recorded — **Option 1** implemented in `v0.4.0`; **Option 2** implemented in `v0.5.0`; **Option 3** (multi-party witness quorum, multi-role `/etc/hpc-compose/trust.toml` RBAC, `/run/secrets` mounts, isolated-runner & TEE-paired) preserved below as a deferred roadmap specification
**Target audiences:** ICPE 2027 Artifact Evaluation / SPEC RG, regulated & air-gapped HPC enclaves, institutional cluster operators

---

## 0. Scope Decision: Option 1 (`v0.4.0`) vs. Options 2 & 3 (Deferred Roadmap)

Evaluating this architecture critically against the existing ACM/ICPE badging workflow (immutable Zenodo DOIs + ACM Digital Library badge pages) and our `v0.4.0` release timeline leads to a disciplined three-option roadmap:

- **Why defer full cryptographic signing right now:** Under Tier 1 (author holds the signing key without an isolated evaluation runner or hardware TEE), a dishonest researcher could still alter files *before* running `--sign`. Meanwhile, for ICPE Artifact Evaluation, Zenodo already guarantees post-submission immutability via DOI checksums and ACM DL already acts as the badge authority. Full cryptographic signing delivers its decisive payoff once paired with an isolated Tier-3 evaluation runner, regulated air-gapped enclave handoffs, or future hardware Confidential Computing (TEE) attestation.
- **What delivers immediate, non-marginal trustworthiness right now (Option 1):** Closing real provenance breaks in the codebase (`prepare` base→recipe derivation, `artifacts/manifest.json` ↔ `SHA256SUMS` cross-check, standalone `artifacts` provenance hashing), making `ro-crate-metadata.json` pass Workflow Run RO-Crate 0.5 validation cleanly, emitting standard `in-toto` / SLSA Provenance v1 (`provenance-statement.json`), fixing the `/proc/<pid>/cmdline` secret leak, and catching hardcoded credentials statically (`HPC017`).

| Option | Target Release | Scope | Primary Benefit |
| :--- | :--- | :--- | :--- |
| **Option 1 — Lean Provenance & Hygiene *(Selected for `v0.4.0`)*** | **`v0.4.0`** | • Fix 4 Workflow Run RO-Crate 0.5 conformance bugs (`src/job/bundle.rs`)<br>• Emit standard `in-toto` Statement v1 / SLSA Provenance v1 (`provenance-statement.json`) inside `SHA256SUMS`<br>• Chain `base_artifact_sha256` + `prepare_recipe_sha256` across `prepare` → `cache` → `JobProvenance` → `bundle-receipt.json`<br>• Cross-check `artifacts/manifest.json` `file_digests` against `SHA256SUMS`; include enriched `<name>.json` in standalone `artifacts` `<name>.sha256`<br>• Canonicalize Enroot `#` URIs for `SifBackend::import_base_image`<br>• Eliminate `/proc/<pid>/cmdline` secret exposure (`src/render/service.rs`) + add `HPC017` plaintext-secret lint | Highest reproducibility & trustworthiness ROI for ICPE 2027 (`Artifacts Evaluated – Reusable` & SPEC RG) with zero new dependencies and zero delay to the `v0.4.0` freeze and GPU campaigns. |
| **Option 2 — Simple 1-Key Signing & Container Verify *(Shipped in `v0.5.0`)*** | **`v0.5.0`** | • Everything in Option 1, plus:<br>• 1-flag `jobs export --sign` / `--verify --verify-key <pub>` and `artifacts --sign` / `--verify` using pure-Rust `ssh-key` (`SSHSIG`, RHEL 8 compatible, smart SSH key auto-discovery)<br>• Opt-in `runtime.verify` (`@sha256:` pinning, air-gapped `cosign verify` / `apptainer verify --local/--key`, detached `.sqsh` `SSHSIG` via `cache sign`, cache-hit SHA-256 re-check, `at_launch` digest guard)<br>• Opt-in portable container hardening (`services.<svc>.read_only`, `runtime.isolation.mount_home: false`, `runtime.isolation.remap_root: false`) and non-circular HTML `"Provenance & Chain of Custody"` panel | Serves regulated/air-gapped HPC enclaves, automated lab CI runners, and non-Zenodo bundle handoffs with minimal UX ceremony. |
| **Option 3 — Multi-Role Trust Anchors & `/run/secrets` *(Documented Roadmap)*** | Post-ICPE / Enterprise | • Everything in Options 1–2, plus:<br>• Multi-party append-only `SIGNATURES/` + witness `--cosign` (`Role A` / `Role B` / `Role C` 5-namespace RBAC, distinct-key quorum)<br>• Layered `/etc/hpc-compose/trust.toml` & `--trust-root <name>` cluster/conference trust anchors + Tier-3 isolated eval-runner / `Epilog` attestation guide (and future TEE integration)<br>• Compose-standard `services.<svc>.secrets` → `/run/secrets/<name>:ro` (`0700`/`0600` cluster staging & optional multi-node `/dev/shm` tmpfs fan-out) | Full separation-of-duties (Five Safes / clinical TREs / conference eval servers) and zero-`.sbatch` / zero-`environ` secret mounts. |

The sections below retain the **complete technical specification for all three options** so Options 2 and 3 can be implemented directly without re-deriving the security analysis or threat model, plus **Section 10**, which documents a post-ICPE research extension combining split-leaf Merkle trees (verifiable selective redaction) with Slurm-witnessed append-only transparency logs.

---

## 1. Executive Summary & Motivation

`hpc-compose` already provides strong **content-integrity hashing** across a Slurm job's lifecycle: pinned container digests (`ResolvedImageDigest`), sealed `.sbatch` scripts (`script_sha256`), hardware/system facts (`host.json`), multi-collector telemetry (`gpu.jsonl`, `cpu.jsonl`, `slurm.jsonl`, `coverage.jsonl`), application metrics (`app_metrics.jsonl`), allowlisted redaction (`redaction-report.json`), offline interactive reports (`report.html`), Workflow Run RO-Crate metadata (`ro-crate-metadata.json`), and bundle manifests (`SHA256SUMS` + `bundle-receipt.json`).

However, **hashes alone are self-asserted**:

1. Anyone who edits exported telemetry, app metrics, or reports can recompute `SHA256SUMS` and still pass `jobs export --verify`.
2. Container images are not cryptographically authenticated before `enroot import`, `apptainer build`, or `sbatch` launch, and cached `.sqsh`/`.sif` files are reused by sidecar key match without re-verifying content digests.
3. Local `x-runtime.prepare` image mutations drop their link to the upstream base image (`base_artifact_sha256`) and recipe (`prepare_recipe_sha256`).
4. Secrets declared under top-level `secrets:` currently interpolate into `service.environment`, causing plaintext credentials to enter `.sbatch`, `slurmctld` spool, `/proc/<pid>/cmdline`, and `/proc/<pid>/environ`.

This document specifies a unified, air-gap-native, zero-HTTP-client **Cryptographic Provenance Chain** and **Container Trust Architecture** that closes all four gaps while remaining 100% compatible with `hpc-compose`'s core invariants ([`ARCHITECTURE.md`](../../ARCHITECTURE.md)):

- **Synchronous Rust, zero HTTP client, zero login-node daemon.**
- **Zero vendor lock-in:** bundles remain independently verifiable with standard OS tools (`ssh-keygen -Y verify` + `sha256sum -c`) without even installing `hpc-compose`.
- **RHEL 8+ air-gap readiness:** pure-Rust `SSHSIG` verification (`ssh-key` crate, MIT/Apache-2.0) works on RHEL/Rocky/Alma 8 login nodes whose OpenSSH `8.0p1` lacks `ssh-keygen -Y`, while still interoperating with OpenSSH `>= 8.1`, `ssh-agent`, and FIDO2 hardware keys (`sk-ssh-ed25519`).
- **Trust-anchor readiness:** the exact same architecture supports self-attested researcher bundles (SLSA L1), conference/auditor witness co-signing (cryptographic Artifact Evaluation badges), and isolated cluster/CI/Epilog signing (SLSA L2).

### Positioning Against Prior Art

| Ecosystem | What It Solves Well | Last-Mile Gap `hpc-compose` Closes |
| :--- | :--- | :--- |
| **GNU Guix / Nix** | Hermetic build-time software provenance | Does not orchestrate multi-service Slurm allocations, collect GPU/CPU runtime telemetry, or emit publish-safe redacted run bundles. |
| **Spack / E4S** | HPC build dependency graphs & PGP-signed buildcaches | Build/distribution provenance only; no job execution evidence or telemetry sealing. |
| **Apptainer / Singularity signing** | Embedded PGP/keypair signatures inside `.sif` images | Covers only `.sif` images (Enroot `.sqsh` has no native signing at all); does not bind compose specs, `script_sha256`, telemetry, or output artifacts. |
| **SLSA / in-toto / Cosign / Witness** | Cloud-native CI/CD supply-chain attestations | Assumes internet OIDC/Rekor or hosted builders; poor fit for air-gapped Slurm login nodes and blind to multi-service GPU telemetry & redaction policies. |
| **ReproZip / SciUnit / Popper** | Syscall capture or CI workflow runners | High overhead / brittle on multi-node Slurm+MPI+GPU containers; no cryptographic provenance or disclosure-controlled export. |

`hpc-compose` fills the **last-mile Slurm runtime provenance gap**: linking verified container inputs → sealed `.sbatch` execution → hardware & application telemetry → disclosure-controlled artifacts & reports → multi-party cryptographic signatures inside one offline-replayable bundle.

---

## 2. Threat Model, Trust Ladder & Honest Boundaries

### 2.1 The Four-Tier Trust Ladder

A client CLI running as the researcher cannot hold a secret signing key inside its binary (anyone can extract an embedded private key). Trust rises cleanly as the **holder of the private key** moves outside the author's control, while public keys (**trust anchors**) are distributed via explicit `allowed_signers` files or root-owned `/etc/hpc-compose/` drop-ins:

| Tier | Who Holds the Private Key | What a Verifier Must Trust | Concrete Guarantees |
| :--- | :--- | :--- | :--- |
| **Tier 0** *(current)* | Nobody (SHA-256 only) | Author + storage + download channel | Accidental file corruption only. |
| **Tier 1 — Author-Signed** *(SLSA Build L1)* | Researcher (`~/.ssh/id_ed25519` or YubiKey) | Researcher's honesty prior to sealing | Post-seal tamper resistance, container provenance record, signer attribution, signed redaction/omission disclosure. |
| **Tier 2 — Witness Co-Signed** *(Cryptographic AE Badge / Five Safes)* | Researcher **+** Conference AEC / Data Steward (trust anchor) | Conference AEC / auditor | Independent third-party verification cryptographically bound to the exact bundle & metrics—replacing easily forged PDF badge PNG images. |
| **Tier 3 — Cluster / CI / Epilog-Signed** *(SLSA Build L2)* | Isolated Cluster Slurm `Epilog`, Lab CI Runner, or Conference Eval Runner (unreachable by author) | Cluster operator / runner (**not** the author) | **Closes pre-seal metric fabrication:** proves hardware telemetry, app metrics, and artifacts genuinely originated from a real Slurm run on that machine. |

All four tiers use the **exact same** on-disk format, `allowed_signers` trust store, and verification engine.

### 2.2 Explicit Honesty Boundary

Every verification output (`hpc-compose jobs export --verify`) and paper claim explicitly separates what is **checked** from what is **not checked**:

- **Proven:**
  1. Input container authenticity against declared trust policy (Role A / Cosign / Apptainer) and exact digest continuity across `x-runtime.prepare`.
  2. Cryptographic binding from inputs (`git`, `source_content_hash`, container digests, `staged_inputs`, `script_sha256`) → runtime telemetry (`host.json`, `events.jsonl`, `metrics/*.jsonl`, `app_metrics.jsonl`) → outputs (`artifacts/manifest.json`, `report.html`, `ro-crate-metadata.json`, `redaction-report.json`).
  3. Post-seal tamper-evidence and multi-party signer attribution (`Role B` authorship + optional `Role C` distinct-key witness quorum).
  4. Explicit redaction & omission accounting (`redaction-report.json` signed inside `SHA256SUMS`).
- **Not claimed:**
  1. **Stopping a malicious author from tampering *before* signing under Tier 1.** If the researcher holds the Role-B signing key and controls the cluster account, they can edit `gpu.jsonl`, `app_metrics.jsonl`, artifacts, or even `bundle-receipt.json` *before* calling `jobs export --sign` ("garbage in, signed garbage out"). Tier 1 provides accountability, attribution, and post-seal tamper resistance—not adversarial fraud prevention. Closing pre-seal tampering requires **Tier 3** (isolated cluster `Epilog` / conference runner holding the signing key) combined with **Role-A blessed evaluation containers** (`blessed_only`) or inspectable `source_content_hash` / `git.sha` code review.
  2. **Hardware TEE / Confidential Computing attestation** (Intel TDX / AMD SEV-SNP / NVIDIA Confidential GPU). Even Tier 3 trusts the cluster operator / runner host OS.
  3. **Trusted wall-clock timestamping** in pure offline mode. Local clocks (`exported_at_unix`) can be backdated unless paired out-of-band with an RFC 3161 TSA (`.tsr`) or Rekor transparency log.
  4. **Bitwise numerical equivalence** on re-execution across different GPU/CUDA stacks (consistent with existing `RunBundleVerifyReport::text_lines()`).

---

## 3. Cryptographic Architecture & Combined Signing Design

### 3.1 Why OpenSSH `SSHSIG` + Pure-Rust `ssh-key` Is the Primary Mechanism

| Mechanism | Air-Gap & HPC UX | RHEL 8 (`OpenSSH 8.0p1`) | Hardware Keys / Agent | Independent OS CLI Verify | `deny.toml` & Zero-HTTP Fit |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **OpenSSH `SSHSIG` (hybrid pure-Rust `ssh-key` + `ssh-keygen -Y`)** | Every HPC user already has SSH keys + flat `allowed_signers` file | **Works** (pure-Rust `ssh-key` verifies & signs Ed25519 without `-Y`) | Native `sk-ssh-ed25519` & `ssh-agent` (`ssh-keygen -Y sign -U`; pure-Rust `ssh-key` **verifies** `sk-*`) | `ssh-keygen -Y verify` (OpenSSH `>= 8.1`) | **Ideal:** `ssh-key` is MIT/Apache-2.0, synchronous, zero HTTP |
| **Sigstore / `cosign`** | Keyed offline (`--key --insecure-ignore-tlog` or `--trusted-root`) works; keyless needs internet/TUF | Needs external Go binary | PKCS#11 / KMS / PIV | `cosign verify-blob` | Keep external/subprocess only (`sigstore-rs` pulls HTTP/async) |
| **OpenPGP / GPG** | Keyrings, trustdb, `pinentry` SSH hangs | Works via `gpgv`, poor UX | Complex OpenPGP smartcard setup | `gpgv` | Avoid (`sequoia-openpgp` is LGPL-2.0+, blocked by `deny.toml`) |

**Hybrid signing & verification dispatch:**

- **Verification (`SSHSIG`):** Always **100% pure Rust** using RustCrypto `ssh-key` (`features = ["alloc", "ed25519", "std"]`, MIT/Apache-2.0) + a strict pure-Rust `allowed_signers` parser. Works offline on RHEL 8, RHEL 9, Ubuntu, Arch, and macOS with zero subprocess calls, verifying software Ed25519, ECDSA, RSA, and hardware `sk-ssh-ed25519` signatures.
- **Signing (`SSHSIG`):**
  1. Unencrypted software Ed25519 private key → **pure-Rust `ssh-key`** (works on RHEL 8 and headless CI without `ssh-keygen -Y`).
  2. Encrypted key, `.pub` handle backed by `ssh-agent`, or FIDO2 `sk-*` hardware key → **subprocess `ssh-keygen -Y sign`** (`-U` for agent/pubkey handles) with explicit OpenSSH `>= 8.1` capability check, `SSH_ASKPASS_REQUIRE=never`, closed stdin when non-TTY, and bounded timeout via `process_probe::PipeReader`.

### 3.2 Cryptographic RBAC: Five Namespaces & Three Roles

OpenSSH `SSHSIG` signs `"SSHSIG" || string(namespace) || string("") || string("sha512") || string(SHA512(message))`. Five distinct namespaces enforce strict role separation inside a single standard `allowed_signers` file—eliminating cross-context signature replay without custom PKI:

| Namespace | Role | Signed Subject | Can Forge Other Roles? |
| :--- | :--- | :--- | :--- |
| `hpc-compose:container:v1` | **Role A** (Cluster admin / lab release / SPEC RG) | Raw `.sqsh` or `.sif` image bytes | Cannot sign bundles, tarballs, artifacts, or witness |
| `hpc-compose:bundle:v1` | **Role B** (Researcher / CI / Epilog runner) | `<bundle>/SHA256SUMS` | Cannot sign blessed containers or self-witness |
| `hpc-compose:tarball:v1` | **Role B** (Researcher / CI / Epilog runner) | `<bundle>.tar.gz.sha256` | Bound strictly to tarball checksum file |
| `hpc-compose:artifact:v1` | **Role B** (Researcher / CI / Epilog runner) | `_hpc-compose/bundles/<name>.sha256` | Bound strictly to standalone artifact manifest |
| `hpc-compose:witness:v1` | **Role C** (Conference AEC / auditor / peer reviewer) | `<bundle>/SHA256SUMS` (or tarball/artifact checksum) | Can only co-sign; quorum requires key disjoint from Role B |

Example `allowed_signers` file:

```text
# Role A: Cluster admin / benchmark curator (containers only)
lab-release@inst.edu namespaces="hpc-compose:container:v1",valid-after="20260101",valid-before="20270601" ssh-ed25519 AAAAC3...

# Role B: Researcher or isolated cluster CI / Epilog runner (bundles, tarballs, artifacts)
alice@inst.edu       namespaces="hpc-compose:bundle:v1,hpc-compose:tarball:v1,hpc-compose:artifact:v1" ssh-ed25519 AAAAC3...
slurm-epilog@inst.edu namespaces="hpc-compose:bundle:v1,hpc-compose:tarball:v1,hpc-compose:artifact:v1" ssh-ed25519 AAAAC3...

# Role C: Conference AEC / data steward (independent witness co-signing only)
aec@icpe2027.spec.org namespaces="hpc-compose:witness:v1",valid-after="20270101",valid-before="20271231" ssh-ed25519 AAAAC3...
```

### 3.3 Hybrid Combined Signing & Acyclic Sealing DAG

**Key cryptographic rule (`SSHSIG` vs. `DSSE`):** OpenSSH `SSHSIG` always wraps its payload in the `SSHSIG` preamble and cannot emit raw `DSSEv1` PAE signatures. Never fake DSSE with `ssh-keygen`. Instead, use a **Hybrid Root**:

1. **`SHA256SUMS`** is the **content Merkle root** of the bundle (exact sorted `<64-hex>  <relpath>\n`, rejecting missing or unlisted extra files).
2. **`bundle-receipt.json`** (inside `SHA256SUMS`) is the **semantic provenance graph** binding every job record, `script_sha256`, container verification receipts, `base → prepare → runtime` derivations, metrics, `app_metrics.jsonl`, `artifacts/manifest.json`, and `report.html`.
3. **`ro-crate-metadata.json`** (inside `SHA256SUMS`, `--ro-crate`) is the **Workflow Run RO-Crate 0.5** scholarly projection.
4. **`provenance-statement.json`** (inside `SHA256SUMS`, optional `--attestation`) is a canonical **`https://in-toto.io/Statement/v1`** JSON with **`https://slsa.dev/provenance/v1`** predicate (`buildType: "https://hpc-compose.dev/slurm-run/v1"`). Because it sits inside `SHA256SUMS`, it is transitively signed by `SSHSIG` and can also be wrapped externally in DSSE/Sigstore via `cosign attest-blob` without adding an HTTP client to `hpc-compose`.
5. **`SIGNATURES/`** (outside `SHA256SUMS`) is an **append-only, strictly validated flat directory** holding standalone `.sshsig` files. Role C appends `02-witness-<fp16>.sshsig` without mutating a single byte of `SHA256SUMS` or Role B's signature.

```text
[Role A] Signed Base Image (.sqsh / .sif / OCI@sha256)
   │  verified at prepare/up under build lock
   ▼
[Prepare Derivation]  base_artifact_sha256 + prepare_recipe_sha256 (+ base_verification)
   │                  ──► runtime_artifact_sha256 (stored in CacheEntryManifest & JobProvenance)
   ▼
[Sealed Execution]    .hpc-compose/jobs/<id>.json (git, source_content_hash, script_sha256,
   │                  service_images, staged_inputs) + telemetry + app_metrics + artifacts
   ▼
[Bundle Staging — steps 1..8 all hashed into SHA256SUMS]
  1. Copy/redact allowlisted job records, host.json, state.json, events.jsonl,
     metrics/*, app_metrics.jsonl, optional logs/*, annotations.jsonl, artifacts/*
  2. Offline replay self-check (`verify_archive_replay_in_dir`)
  3. Render `report.html` (pre-seal: shows recorded provenance; never claims sig validity)
  4. Write `bundle-receipt.json` (binds all per-job digests, image chain, report_html_sha256)
  5. Write `redaction-report.json`
  6. Write optional `ro-crate-metadata.json` (validator-clean Workflow Run RO-Crate 0.5)
  7. Write optional `provenance-statement.json` (in-toto Statement v1 / SLSA Provenance v1)
  8. Seal `SHA256SUMS` over ALL files from steps 1..7
════════════════════════════════════════════════════════════════════════════════════
[Detached Post-Seal Layer — OUTSIDE SHA256SUMS, append-only]
  9. [Role B] Sign `SHA256SUMS` ──► `SIGNATURES/01-author-<fp16>.sshsig`  (bundle:v1)
 10. If `--tarball`: pack deterministic `<out>.tar.gz` (including `SIGNATURES/`),
     write `<out>.tar.gz.sha256`, and sign it ──► `<out>.tar.gz.sha256.sshsig` (tarball:v1)
 11. [Role C] `jobs export --cosign <bundle>` runs full integrity+replay check, then
     appends `SIGNATURES/02-witness-<fp16>.sshsig` (witness:v1) without touching Role B!
```

### 3.4 Existing Codebase Provenance & Conformance Gaps Closed by This Design

Auditing the codebase revealed **four concrete gaps** that Phase 1–3 close directly:

1. **Workflow Run RO-Crate 0.5 conformance bugs (`src/job/bundle.rs:2919-3029`):**
   - Root Data Entity (`./`) currently omits required `description`, `datePublished` (ISO 8601), and `license`.
   - `@context` only includes `https://w3id.org/ro/crate/1.1/context`, leaving `"sha256"` undefined; must add `https://w3id.org/ro/terms/workflow-run/context`.
   - `conformsTo` references `https://w3id.org/ro/wfrun/process/0.5` without a matching `@type: "CreativeWork"` entity in `@graph`.
   - `CreateAction` omits `startTime`/`endTime`/`actionStatus`/`containerImage` and omits `events.jsonl`, `app_metrics.jsonl`, `artifacts/manifest.json`, and `report.html`.
   - **Fix:** Emit all required properties, add `ContainerImage` entities (with `sha256` from `JobProvenance::image_digests`) and a Five-Safes-style `CheckAction` (`#verify-bundle` linking `bundle-receipt.json` → `redaction-report.json`), and gate with `rocrate-validator` in CI.
2. **Prepare derivation drop (`src/prepare.rs:156-166`, `src/cache/manifest.rs:39-78`, `src/job/provenance.rs:29-38`):**
   - `run_prepared_artifact_transaction` currently drops `base_content_digest` and `prepare_recipe_sha256`.
   - **Fix:** Persist `base_content_digest`, `prepare_recipe_sha256`, `prepare_mounts_sha256`, and `base_verification` in `CacheEntryManifest` and propagate into `ResolvedImageDigest` and `JobBundleReceiptEntry` (never writing plaintext `prepare.commands`/`prepare.env` into shared sidecars).
3. **Artifact payload cross-binding gaps (`src/job/bundle.rs:2665-2674`, `src/job/artifacts.rs:680-715`):**
   - `verify_run_bundle` verifies `artifact_manifest_sha256`, but does not cross-check `artifacts/manifest.json`'s `file_digests` against `SHA256SUMS`'s `artifacts/payload/**`. **Fix:** Enforce exact digest equality between compute-node teardown `file_digests` and sealed bundle payloads.
   - Standalone `artifacts` writes `_hpc-compose/bundles/<name>.sha256` without hashing `_hpc-compose/bundles/<name>.json`, and omits `script_sha256`, `git`, `source_content_hash`, and `image_digests` from `ArtifactBundleProvenance`. **Fix:** Enrich `<name>.json`, write it *before* `<name>.sha256`, include `<name>.json` inside `<name>.sha256`, and sign `<name>.sha256` with the unified signing engine.
4. **Enroot `#` image URI canonicalization (`src/prepare/backend.rs:551-568`):**
   - `SifBackend::import_base_image` passes `docker://reg#repo` verbatim to `apptainer build`, and `cosign verify` also rejects both `docker://` and `#`. **Fix:** Canonicalize OCI refs per tool (`reg/repo@sha256:...` for `cosign`, `docker://reg/repo@sha256:...` for `apptainer`, `docker://reg#repo@sha256:...` for `enroot`).

### 3.5 Unified On-Disk Layout Across All Four Targets

```text
# 1. Run Evidence Bundle (`jobs export --out ./exp1 --report --ro-crate --tarball --attestation --sign`)
exp1/
├── .hpc-compose/
│   ├── latest.json
│   ├── jobs/<job_id>.json
│   └── <job_id>/{host.json, state.json, events.jsonl, app_metrics.jsonl, metrics/*, artifacts/*}
├── report.html
├── bundle-receipt.json
├── redaction-report.json
├── ro-crate-metadata.json
├── provenance-statement.json            # optional --attestation (in-toto Statement v1 / SLSA v1)
├── SHA256SUMS                           # exact sorted manifest covering everything above
└── SIGNATURES/                          # EXCLUDED from SHA256SUMS; flat, strictly validated
    ├── 01-author-<keyfp16>.sshsig       # Role B (hpc-compose:bundle:v1)
    ├── 02-witness-<keyfp16>.sshsig      # Role C --cosign (hpc-compose:witness:v1)
    └── optional external sidecars       # allowlisted: *.tsr (RFC 3161), *.sigstore.json
exp1.tar.gz
exp1.tar.gz.sha256
exp1.tar.gz.sha256.sshsig                # Role B (hpc-compose:tarball:v1)

# 2. Standalone Workload Artifacts (`artifacts --sign`)
<export_dir>/_hpc-compose/bundles/
├── <name>.json                          # enriched ArtifactBundleProvenance
├── <name>.sha256                        # covers <name>.json + payloads + optional <name>.tar.gz
└── <name>.sigs/
    ├── 01-author-<keyfp16>.sshsig       # Role B (hpc-compose:artifact:v1)
    └── 02-witness-<keyfp16>.sshsig      # Role C (hpc-compose:witness:v1)

# 3. Container Image Sidecars & Cache
/shared/blessed/pytorch-24.08.sqsh
/shared/blessed/pytorch-24.08.sqsh.sshsig        # Role A (hpc-compose:container:v1)
/shared/blessed/pytorch-24.08.sqsh.cosign.bundle # optional offline Cosign bundle
<cache_dir>/prepared/<hash>-app.sqsh.json        # CacheEntryManifest (+ base/recipe/verification)
```

### 3.6 Independent & Out-of-Band Ecosystem Interop (Zero HTTP Client)

Without installing `hpc-compose`, any reviewer or auditor can verify a signed bundle offline:

```bash
ssh-keygen -Y verify -f allowed_signers -I alice@inst.edu \
  -n hpc-compose:bundle:v1 -s exp1/SIGNATURES/01-author-*.sshsig < exp1/SHA256SUMS \
  && (cd exp1 && sha256sum -c SHA256SUMS)
```

Users who want external timestamping or transparency logs can attach allowlisted post-seal sidecars without altering core `hpc-compose`:

- **RFC 3161 TSA (regulated enclaves / 21 CFR Part 11):** `openssl ts -query -data exp1/SHA256SUMS -sha256 -cert | curl ... > exp1/SIGNATURES/SHA256SUMS.tsr`
- **Sigstore / Rekor (connected public release):** `cosign sign-blob --bundle exp1/SIGNATURES/SHA256SUMS.sigstore.json exp1/SHA256SUMS`

---

## 4. Container Trustworthiness, Verification & Prepare Provenance

### 4.1 Per-Backend Verification Mechanics

| Container Artifact | Verifier Backend | Exact Invocation & Air-Gap Contract |
| :--- | :--- | :--- |
| **Remote OCI** (`docker://...`) | `Cosign` | Canonicalize `docker://reg#repo@sha256:...` → `reg/repo@sha256:...`. Run `cosign verify` **before** `enroot import` / `apptainer build`:<br>• Keyed offline: `--key <pub.pem> --insecure-ignore-tlog=true` (or `--trusted-root <trusted_root.json>`).<br>• Keyless OIDC (`offline: false` or `--trusted-root`): `--certificate-identity[-regexp]` + `--certificate-oidc-issuer`.<br>**Hard invariant:** Under `enforce`, require explicit `@sha256:<64-hex>` (reject mutable tags and `dockerd://`/`podman://` at spec validation) to eliminate verify→pull TOCTOU and multi-arch index digest mismatch. |
| **Local `.sif`** (Apptainer / Singularity) | `ApptainerSif` *(native)* or `SshSig` | Native: `apptainer verify --local <file.sif>` (PGP keyring) or `apptainer verify --key <pub.pem> <file.sif>` (Apptainer `>= 1.3`, zero GPG state) or X.509 `--certificate-roots`. **Never** pass `--ocsp-verify` in offline mode. Must run **before** `apptainer build --sandbox` (since `build` strips embedded SIF signatures). |
| **Local / Prepared `.sqsh`** (Pyxis / Enroot) | `SshSig` *(default)* or `CosignOffline` | Pure-Rust `SSHSIG` verification of `<file.sqsh>.sshsig` (ns `hpc-compose:container:v1`) against `allowed_signers`, or `cosign verify-blob --key <pub.pem> [--bundle <file.sqsh.cosign.bundle> \| --signature <file.sqsh.sig>] --insecure-ignore-tlog=true <file.sqsh>`. |

### 4.2 Cache-Hit Integrity & Queue-Wait TOCTOU

- **Stale cache receipt prevention:** `ContainerVerificationReceipt` records `verified_artifact_sha256`, `verified_artifact_size_bytes`, and `trust_root_sha256` (SHA-256 of `allowed_signers` / pubkey). Under any active container policy (`warn`, `blessed_base`, `blessed_only`), `prepare` **always** re-hashes the cached `.sqsh`/`.sif` under `acquire_image_artifact_build_lock` and checks both `artifact_sha256` and `trust_root_sha256`—invalidating the cached receipt on any mutation or trust-root rotation.
- **`x-runtime.prepare` provenance chain:** Mutating a verified base image never falsely inherits the upstream vendor signature. Instead:
  - `blessed_base`: requires Role-A verification on the `base_image` and records `base_artifact_sha256` + `prepare_recipe_sha256` → `runtime_artifact_sha256`.
  - `blessed_only`: requires Role-A verification on the **executed `runtime_image` itself** (disallowing unsigned local `prepare` mutations).
  - `hpc-compose prepare --sign` (or `hpc-compose cache sign <image>`) lets Role A sign a prepared `.sqsh` (`SSHSIG`) or `.sif` (`apptainer sign --key` / `SSHSIG`).
- **Optional compute-node launch guard (`verify_containers_at_launch: true`):** Emits a `sha256sum` check of each service's `.sqsh`/`.sif` inside the rendered `.sbatch` before `srun`, closing the shared-FS TOCTOU window between `sbatch` submission and compute-node start.

---

## 5. Container Runtime Hardening & Secret Isolation

### 5.1 Immediate Security Fixes (Zero Schema Risk)

1. **Eliminate `/proc/<pid>/cmdline` secret leak (`src/render/service.rs:701`):**
   - Today: `exec env "${launch_env[@]}" "${srun_cmd[@]}" ...` exposes every `KEY=VALUE` briefly in `env`'s argv (`/proc/<pid>/cmdline`).
   - Fix: inside the already-isolated launch subshell `(` ... `) &`, run `export "${launch_env[@]}"` followed by `exec "${srun_cmd[@]}" ...`. Zero behavioral change, eliminates argv exposure completely.
2. **`HPC017` static plaintext-secret lint (`src/lint/`):**
   - Inspects pre-interpolation raw YAML (`environment`, `x-runtime.prepare.env`, `command`, `script`) for:
     - Credential-named keys (`crate::domain::is_sensitive_name`) assigned a literal non-empty value rather than `${...}` interpolation.
     - High-confidence secret prefixes (`hf_`, `ghp_`, `gho_`, `sk-`, `AKIA`, `-----BEGIN ... PRIVATE KEY-----`) and inline URL credentials (`scheme://user:pass@host`).
   - **Strict safety rule:** Finding messages **never** print the matched secret value.
3. **Preflight secret hygiene checks (`src/preflight/`):**
   - Warn when `secrets.<name>.file` has group/world permissions (`mode & 0o077 != 0`).
   - Warn when `secrets.<name>.file` is a relative path inside the project tree that `up --remote` would `rsync` to persistent `~/.hpc-compose-remote/`.

### 5.2 Portable Container Hardening (Opt-In, Probed in Preflight)

Expose backend-neutral hardening fields (Compose-standard per-service `read_only: true`, plus `runtime.isolation` / per-service `x-runtime.isolation`):

| Spec Field | Pyxis / Enroot | Apptainer / Singularity | Host Backend |
| :--- | :--- | :--- | :--- |
| `read_only: true` *(service)* | `--container-readonly` | Default RO (validate against `writable_tmpfs`) | Validation error |
| `mount_home: false` | `--no-container-mount-home` | `--no-home` | Validation error |
| `remap_root: false` | `--no-container-remap-root` | No-op (already unprivileged) | Validation error |

- **Preflight capability probe (`src/preflight/tools.rs`):** Probe `srun --help` for `--container-readonly`, `--no-container-mount-home`, `--no-container-remap-root`.
- **Lint/preflight guardrails:** Warn when `read_only: true` is set without `x-slurm.scratch` or a writable `/tmp` mount (prevents `EROFS` in PyTorch/Triton/Python `tempfile`), and inherit identical isolation flags in `hpc-compose shell --service`.
- **Explicitly deferred (documented rationale):**
  - Apptainer `--cleanenv` / `--containall` & Pyxis `--container-unshare=ipc,net`: breaks `srun`-injected `SLURM_*`/`CUDA_VISIBLE_DEVICES`/`PMIX_*`, breaks intra-node NCCL `/dev/shm` and PMIx sockets, and `--container-unshare` requires Pyxis `>= v0.24.0`.
  - Default `ENROOT_RESTRICT_DEV=y`: breaks AMD ROCm (`/dev/kfd`) and Cray Slingshot (`/dev/cxi*`); keep user/profile opt-in.

### 5.3 File-Mounted Secrets (`/run/secrets/<name>:ro`)

Add Compose-standard per-service `secrets: [hf_token]` for `file:`-backed top-level `secrets:` (keeping existing `${secret}` interpolation for backwards compatibility):

- **Delivery mechanism:** At compute-node bootstrap (never embedded in `.sbatch`!), under `umask 077`:
  - Stage a `0700` job-private directory (`$JOB_TMP/secrets` by default, or node-local `/dev/shm/hpc-compose-secrets-$UID-$SLURM_JOB_ID` fanned out across nodes via `srun --ntasks=$N --ntasks-per-node=1` when `secrets_tmpfs: true` is requested).
  - Copy each declared cluster-side `file:` secret into that directory with mode `0600`, preserving raw bytes verbatim (supporting multiline PEM keys, unlike `.trim()` env interpolation).
  - Bind-mount the `0700` directory read-only at `/run/secrets:ro` (avoids single-file bind-mount failures when `/run/secrets` does not exist in a read-only image).
- **Security properties:** Secret bytes **never** enter `.sbatch`, `slurmctld` spool, `sacct --batch-script`, `/proc/<pid>/cmdline`, or `/proc/<pid>/environ`.
- **Teardown & requeue safety:** `cleanup()` removes the ephemeral staging dir (fanned out across nodes for `/dev/shm`), while **never** unlinking the user's source `file:` so Slurm `--requeue` and `x-slurm.resume` succeed on attempt 2+. Document that guaranteed cleanup after `SIGKILL`/OOM requires site Slurm `Epilog` or `job_container/tmpfs`.
- **Validation:** Reject `env:`-backed secrets in file-mount mode (cannot cross async `sbatch` without leaking into `.sbatch` or Slurm env), and reject container `/run/secrets` mounts on `runtime.backend: host` unless `HPC_COMPOSE_SECRETS_DIR` is used explicitly.

---

## 6. Module Architecture, Rust Types & Schema Compatibility

### 6.1 Strict Acyclic Module Placement (`ARCHITECTURE.md` & `tests/architecture_contracts.rs`)

All additions preserve strict downward layering and sibling-direct imports:

| Layer | Module | Dependencies | Responsibility |
| :--- | :--- | :--- | :--- |
| **Layer 0** | `domain` | None | Pure digest/fingerprint token validation helpers. |
| **Layer 0b** | `trust` *(new)* | `domain`, `ssh-key` | **Zero-I/O, zero-subprocess** pure trust core: `SignatureNamespace`, `ContainerVerificationReceipt`, `TrustPolicy`, `BundleTrustReport`, `InTotoStatement` / SLSA v1 builder, pure-Rust `ssh-key` `SSHSIG` verification & `allowed_signers` parser, strict `SIGNATURES/` filename validator, combined 4-link policy evaluator. |
| **Layer 1** | `spec`, `planner`, `lint` | `domain`, `trust` | `runtime.verify`, `runtime.isolation`, `services.<svc>.read_only`, `services.<svc>.secrets`; validation chokepoints (`enforce` ⇒ `@sha256:`); `HPC017` plaintext-secret lint. |
| **Layer 2** | `context` | `domain`, `trust`, `spec` | `TrustSettings` (defaults + profile), `/etc/hpc-compose/` layered trust-root discovery, `ssh_keygen` & `cosign` in `BinaryOverrides`. |
| **Layer 2** | `signing` *(new, strict DAG)* | `domain`, `trust`, `secure_io`, `process_probe`, `time_util` | Submodule DAG (`backend` → `ssh_sig`, `cosign`, `apptainer`, `store` → `mod`): pure-Rust Ed25519 signing + `ssh-keygen -Y sign` agent/FIDO2 fallback, `cosign verify/verify-blob`, `apptainer verify/sign`, `SignatureStore` (`Directory` / `SiblingFiles`) with symlink/size/count DoS guards. |
| **Layer 2** | `cache::manifest` | `trust` *(0 sibling deps)* | Additive `base_content_digest`, `prepare_recipe_sha256`, `prepare_mounts_sha256`, `verification` fields. |
| **Layer 2** | `prepare`, `preflight`, `render` | `signing`, `trust` | Container verification under lock, `prepare --sign`, Pyxis flag & verifier tool probes, isolation flags, `/run/secrets:ro`, subshell `export`, optional compute-node SHA-256 guard. |
| **Layer 2** | `job::{provenance, bundle, artifacts}` | `signing`, `trust` | Extended `ResolvedImageDigest`; unified signing/co-signing/verification; RO-Crate 0.5 fixes; `artifacts/manifest.json` cross-check; `provenance-statement.json`. |
| **Layer 3** | `insight` | `trust`, `job` | Pure per-run container verification summary for `stats`/`jobs list`. |
| **Layer 4** | `report::html`, `output`, `cli`, `commands` | Downward only | Non-circular `"Provenance & Chain of Custody"` panel in `report.html`; additive `schema_version = 1` output contracts; CLI flags & exit mapping. |

**`Cargo.toml` / `deny.toml` impact:** Only **one** new direct crate: `ssh-key` (`features = ["alloc", "ed25519", "std"]`, dual MIT / Apache-2.0, zero HTTP/async dependencies, passes `deny.toml` cleanly).

### 6.2 Core Rust Types (Strictly Additive Under `schema_version = 1`)

```rust
// Layer 0b: src/trust.rs

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SignatureNamespace {
    ContainerV1, // "hpc-compose:container:v1"
    BundleV1,    // "hpc-compose:bundle:v1"
    TarballV1,   // "hpc-compose:tarball:v1"
    ArtifactV1,  // "hpc-compose:artifact:v1"
    WitnessV1,   // "hpc-compose:witness:v1"
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum VerificationBackendKind {
    SshSig,
    ApptainerSif,
    CosignOffline,
    CosignKeyless,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ContainerTrustPolicy {
    #[default]
    Off,
    Warn,
    BlessedBase,
    BlessedOnly,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct ContainerVerificationReceipt {
    pub backend: VerificationBackendKind,
    pub verified_artifact_sha256: String,
    pub verified_artifact_size_bytes: u64,
    pub verified_at_unix: u64,
    pub principal: String,
    pub key_fingerprint: String, // e.g. "SHA256:..."
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust_root_sha256: Option<String>,
    pub offline: bool,
}

// Additive fields on ResolvedImageDigest (src/job/provenance.rs):
//   base_artifact_sha256: Option<String>
//   prepare_recipe_sha256: Option<String>
//   prepare_mounts_sha256: Option<String>
//   base_verification: Option<ContainerVerificationReceipt>
//   runtime_verification: Option<ContainerVerificationReceipt>

// Additive fields on JobBundleReceiptEntry (src/job/bundle.rs):
//   source_git_sha: Option<String>
//   source_git_dirty: Option<bool>
//   source_content_hash: Option<String>
//   service_images: BTreeMap<String, ResolvedImageDigest>
//   staged_input_digests: BTreeMap<String, String>
//   included_logs_sha256: BTreeMap<String, String>

// Additive fields on RunBundleReceipt (src/job/bundle.rs):
//   report_html_sha256: Option<String>
//   attestation_included: bool

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SignatureStatus {
    Unsigned,
    PresentUnverified,
    Verified,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct BundleTrustReport {
    pub bundle_root_sha256: String, // sha256(SHA256SUMS)
    pub signature_status: SignatureStatus,
    pub author_signatures: Vec<VerifiedSignatureRecord>,
    pub witness_signatures: Vec<VerifiedSignatureRecord>,
    pub container_chain: Vec<ServiceContainerTrustVerdict>,
    pub policy_satisfied: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<String>,
}
```

---

## 7. Complete UX, Configuration & Deployment Specification

The UX is designed around **progressive disclosure and zero everyday friction**:

1. **Zero overhead by default:** `up`, `watch`, `stats`, and `jobs export` work identically to today when signing/verification is not configured—no key prompts, no setup ceremonies, and no alarming "UNSIGNED!" banners.
2. **One-flag common paths with smart auto-discovery:** `--sign`, `--verify-key`, and `--cosign` cover 95% of workflows without multi-flag incantations.
3. **Plain `.pub` keys everywhere:** Users and admins configure human-readable `.pub` files (or raw key strings) in TOML or CLI flags; `hpc-compose` synthesizes namespace-scoped OpenSSH `allowed_signers` rules automatically under the hood (while still accepting raw `allowed_signers` files for power users).

### 7.1 Smart SSH Key Auto-Discovery & Layered Trust-Root Discovery

**Signing key resolution (`--sign` / `--cosign`):**

1. Explicit `--sign-key <PATH>`
2. `.hpc-compose/settings.toml` (`[defaults.trust].signing_key`) or `HPC_COMPOSE_SIGNING_KEY`
3. `git config user.signingkey` *(when `gpg.format = ssh`, reusing existing Git SSH signing automatically)*
4. Active key in `ssh-agent` *(when unambiguous)*
5. `~/.ssh/id_ed25519`

**Trust-root resolution (`--verify` / `prepare`):**

1. **CLI flag:** `--verify-key <PUB_OR_STRING>`, `--allowed-signers <FILE>`, or `--trust-root <NAME>` (resolving `/usr/share/hpc-compose/trust-roots/<NAME>.{toml,allowed_signers}` or `/etc/hpc-compose/trust-roots/<NAME>.{toml,allowed_signers}`) — highest precedence; passing any of these **automatically implies fail-closed signature verification** (no redundant `--require-signed` needed).
2. **Project settings:** `.hpc-compose/settings.toml` (`[defaults.trust]` / `[profiles.<p>.trust]`).
3. **System / site drop-in:** `/etc/hpc-compose/trust.toml` and `/etc/hpc-compose/allowed_signers` (root-owned on managed clusters, conference VMs, or clinical enclaves—zero per-user setup, easy key rotation).

### 7.2 `.hpc-compose/settings.toml` & `compose.yaml` UX

Human-readable role lists in `.hpc-compose/settings.toml` (or `/etc/hpc-compose/trust.toml`) replace hand-written OpenSSH namespace strings:

```toml
# .hpc-compose/settings.toml
[defaults.binaries]
ssh_keygen = "ssh-keygen"
cosign = "cosign"

[defaults.trust]
sign = false                                     # set true to auto-sign every export
signing_key = "auto"                             # git ssh key -> ssh-agent -> ~/.ssh/id_ed25519
authors = ["trust/alice.pub"]                    # auto-scoped to bundle/tarball/artifact namespaces
witnesses = ["trust/icpe2027-aec.pub"]           # auto-scoped to witness namespace
container_signers = ["trust/lab-release.pub"]    # auto-scoped to container namespace
# allowed_signers = ".hpc-compose/allowed_signers" # optional raw OpenSSH allowed_signers override
containers = "off"                               # off | warn | blessed_base | blessed_only
min_author_signatures = 1
min_witness_signatures = 0
require_distinct_witness_keys = true
verify_containers_at_launch = false
```

In `compose.yaml`, container verification supports a **1-line string shorthand** (`verify: blessed_base`) as well as an expanded mapping when custom `cosign`/`apptainer` keys are needed:

```yaml
# compose.yaml (opt-in verification, isolation, and file-mounted secrets)
runtime:
  backend: pyxis
  verify: blessed_base                   # 1-line shorthand! (or full mapping with method/key/trusted_root/offline)
  isolation:
    mount_home: false
    remap_root: false

secrets:
  hf_token:
    file: /shared/project/secrets/hf.token

services:
  vllm:
    image: docker://nvcr.io/nvidia/vllm@sha256:0123...
    read_only: true
    secrets: [hf_token]                  # mounted read-only at /run/secrets/hf_token
```

### 7.3 CLI Surface (Zero New Top-Level Command Sprawl)

All operations extend existing commands, keeping the 39-command core CLI intact:

- **Role B — Author export & sign (1 flag):**
  - `hpc-compose jobs export --out ./exp1 --report --ro-crate --tarball --sign`
    - Auto-discovers SSH key, automatically includes `provenance-statement.json` (in-toto / SLSA v1), signs `SHA256SUMS` and `<out>.tar.gz.sha256`, and prints a single copy-paste verification command for READMEs/Zenodo.
  - `hpc-compose artifacts --sign`
- **Role C — Witness / Conference AEC co-signing (1 flag):**
  - `hpc-compose jobs export --cosign ./exp1` *(runs full integrity + offline replay first, auto-discovers key, appends `SIGNATURES/<seq>-witness-<fp16>.sshsig` without touching Role B)*
- **Combined 4-link verification (1 flag for reviewers; 0 flags when trust config exists):**
  - `hpc-compose jobs export --verify ./exp1 --verify-key ./author.pub` *(also works directly on `./exp1.tar.gz` before untarring!)*
  - `hpc-compose jobs export --verify ./exp1 --trust-root icpe-2027`
  - Power-user / CI overrides: `--allowed-signers <FILE>`, `--require-signed`, `--min-witnesses <N>`, `--container-policy off|blessed-base|blessed-only`, `--container-store <DIR>`, `--verify-time <TS|receipt>`
  - `hpc-compose artifacts --verify <EXPORT_DIR> [--bundle <NAME>] [--verify-key <PUB> | --allowed-signers <FILE>]`
- **Role A — Container verify & sign:**
  - `hpc-compose preflight` (verifies tool versions, key readability, `@sha256:` pinning, secret file `0600` perms, Pyxis isolation flags)
  - `hpc-compose prepare [--verify-containers off|warn|blessed-base|blessed-only] [--sign]`
  - `hpc-compose cache sign <IMAGE_PATH>` (signs a blessed `.sqsh` or `.sif` artifact)

Example verification output:

```text
Bundle integrity verified: ./exp1 (19 files match SHA256SUMS; 2 job(s) load offline: 11, 12)
  link 1 (integrity):  OK — SHA256SUMS, receipt bindings, artifact payload digests, RO-Crate, replay
  link 2 (author):     VERIFIED — 1/1 (alice@inst.edu, SHA256:a1b2c3..., hpc-compose:bundle:v1)
  link 3 (witness):    VERIFIED — 1/1 distinct (aec@icpe2027.spec.org, SHA256:d4e5f6..., hpc-compose:witness:v1)
  link 4 (containers): VERIFIED (attested by bundle) — 2/2 services match blessed_base
                         vllm:   base sha256:9f8e... verified by lab-release@inst.edu (direct)
                         client: base sha256:7a6b... verified by lab-release@inst.edu + prepare recipe 3c4d...
  not checked:         compute-node hardware TEE attestation; external TSA timestamp; numerical equivalence
```

*(If `--container-store /shared/images` is also supplied, Link 4 re-verifies Role A's signature directly on disk and upgrades the label from `attested by bundle` to `directly re-verified on disk`. On an unsigned bundle with no trust policy configured, `--verify` prints the clean 3-line integrity pass with zero nagging.)*

### 7.4 Non-Circular `report.html` Provenance Panel

Because `report.html` sits **inside** `SHA256SUMS` during `jobs export --report`, it can never embed or verify the detached signature of `SHA256SUMS`, and its `CSP: default-src 'none'` browser context has no access to external `allowed_signers`.

- **Single-run & comparison `report.html`** adds a compact `"Provenance & Chain of Custody"` section (plus a subtle header pill) showing strictly truthful, non-circular facts:
  1. Per-service image chain: `image_ref` → `base_artifact_sha256` → recorded Role-A badge (`Recorded: verified by lab-release@inst.edu` or `Unverified`) → `prepare_recipe_sha256` → `runtime_artifact_sha256`.
  2. Execution anchors: `git_sha` (+ dirty flag), `source_content_hash`, `submitted_script_source_sha256`, `effective_config_sha256`, `dataset_sha256`.
  3. **Honest external verification banner** (neutral styling, never a false green checkmark): *"Sealed inside bundle — verify detached signatures externally via CLI"* + copyable `hpc-compose jobs export --verify` and standalone `ssh-keygen -Y verify` commands.
  4. When rendered post-seal (`stats/diff --archive-root <bundle> --html out.html --allowed-signers ...`), `out.html` may show the CLI-observed signature summary explicitly labeled *"Observed at render time from archive `<label>`; this standalone HTML file itself is unsigned."*

### 7.5 Cluster `Epilog` / Dedicated Eval Runner Deployment Pattern (Tier 3 / SLSA L2)

To achieve Tier 3 (builder-attested execution where the author cannot access the signing key) **without** requiring hardware TEEs:

- **Recommended pattern — Dedicated Eval / CI Runner Account (zero Slurm daemon changes):** The author submits only their git commit and `compose.yaml`. A dedicated evaluation server or CI runner (under a separate Linux UID whose private key and job directory the author cannot write to) pulls the repo, verifies Role-A containers, runs `hpc-compose up`, and immediately signs the exported bundle. Standard OS user isolation suffices for SLSA Build L2/L3 (the same trust model used by GitHub Actions, PyPI Trusted Publishers, and official SPEC benchmark runs).
- **Shared-cluster Slurm `Epilog` caveat:** If the author submits directly under their own UID on a shared cluster, processes inside the job share that UID; a root `Epilog` alone prevents post-job tampering, whereas preventing in-job telemetry edits requires telemetry/receipts to be written into a root/service-owned directory or executed under an isolated runner account.
- **Tier-2 Witness Handoff (~600-byte `.sshsig`):** When a conference reviewer co-signs an author's existing bundle via `--cosign`, the output is a single ~600-byte `02-witness-<fp16>.sshsig` file that drops into `exp1/SIGNATURES/` (or alongside the Zenodo tarball) without re-uploading a multi-hundred-MB archive.
- **Hypothetical Tier 4 (Hardware TEE):** Hardware Confidential Computing (Intel TDX / AMD SEV-SNP / NVIDIA Confidential GPU) is only needed when the verifier does not even trust the eval server or cluster administrator (root on the host).

Example isolated runner / `Epilog` export invocation:

```bash
hpc-compose jobs export --job "$SLURM_JOB_ID" --out "$ATTEST_OUT/$SLURM_JOB_ID" \
  --ro-crate --report --sign --sign-key /etc/hpc-compose/epilog_ed25519
```

---

## 8. Security Edge-Case & Attack-Mitigation Matrix

| Threat / Edge Case | Concrete Mitigation |
| :--- | :--- |
| **Silent downgrade: unsigned bundle + `--allowed-signers` / policy** | Fail closed (exit `1`): `"Bundle is unsigned; policy requires >=1 author signature"`. |
| **Silent downgrade: signed bundle WITHOUT `--allowed-signers`** | Integrity checks still run, but output prints `signature: PRESENT BUT UNVERIFIED` (never "verified"), while structurally validating `SIGNATURES/`. `--require-signed` without a trust root fails with `UsageError` (exit `2`). |
| **Unlisted extra files or rogue files in `SIGNATURES/`** | `collect_bundle_relative_files` excludes **only** top-level `SHA256SUMS` and direct regular files in `SIGNATURES/` matching `^[a-z0-9][a-z0-9._-]{0,120}\.(sshsig\|tsr\|sigstore\.json)$`. Nested subdirs, dotfiles, or extra files anywhere fail verification immediately. |
| **Cross-context / role signature replay** | Five distinct OpenSSH namespaces (`container:v1`, `bundle:v1`, `tarball:v1`, `artifact:v1`, `witness:v1`); `SHA256SUMS` transitively binds `job_id`, `submitted_at`, and `script_sha256`. |
| **Backdated `verify-time` bypassing expired keys** | Never auto-pass `exported_at_unix` from `bundle-receipt.json` as `verify-time`. Default strictly to **current wall clock**; historical check requires explicit `--verify-time <YYYYMMDD[HHMMSS]\|receipt>` and annotates `time_basis = "self_asserted_receipt"`. |
| **Sybil / alias double-counting in multi-sig quorum** | Parse each `SSHSIG`'s embedded public key and compute its SHA-256 fingerprint (`SHA256:<b64>`); deduplicate author & witness quorums strictly by **`key_fingerprint`**, and enforce `author_fingerprints ∩ witness_fingerprints == ∅` when `require_distinct_witness_keys = true`. |
| **Symlink, FIFO, path traversal & DoS in signature paths** | `fs::symlink_metadata` rejects symlinks/FIFOs/sockets/devices; `Component::Normal` only; enforce `MAX_SIGNATURE_FILE_BYTES = 64 KiB` and `MAX_SIGNATURES_PER_TARGET = 64`; spawn subprocesses via `Command::new` (never a shell) with bounded `PipeReader` timeouts. |
| **Non-interactive passphrase / FIDO2 hangs** | Set `SSH_ASKPASS_REQUIRE=never` and close stdin when non-TTY; return an actionable remediation error pointing to `ssh-agent` or unencrypted CI keys instead of hanging. |
| **Unsupported `allowed_signers` directives** | Pure-Rust parser explicitly enforces `namespaces=`, `valid-after=`, `valid-before=` and **fails closed** on unsupported directives (e.g., `cert-authority`) rather than silently ignoring them. |
| **Stale cached container verification receipts** | Re-hash cached `.sqsh`/`.sif` and check `trust_root_sha256` under build lock before reusing a receipt. |

---

## 9. Phased Implementation Plan & Verification Matrix

Each phase leaves `just check` 100% green and is independently shippable:

### Phase 1 — Trust Foundation, RO-Crate & Correctness Fixes

- Add `ssh-key` (`features = ["alloc", "ed25519", "std"]`) to `Cargo.toml` and verify `cargo deny check`.
- Create Layer 0b `src/trust.rs` (pure types, `allowed_signers` parser, pure-Rust `SSHSIG` verifier, `in-toto` Statement v1 / SLSA Provenance v1 builder, 4-link policy evaluator) and Layer 2 `src/signing/` (`ssh_sig`, `store`, bounded timeouts).
- Add architecture contract tests in `tests/architecture_contracts.rs` (`trust` pure leaf; `signing` strict acyclic submodule DAG).
- Fix the 4 RO-Crate 0.5 conformance bugs in `src/job/bundle.rs` (add `rocrate-validator` contract test).
- Cross-check `artifacts/manifest.json` `file_digests` against `SHA256SUMS` in `verify_run_bundle`, and include enriched `_hpc-compose/bundles/<name>.json` inside `<name>.sha256` in `src/job/artifacts.rs`.
- Apply the 2-line `/proc/<pid>/cmdline` fix in `src/render/service.rs:701` (`export` inside subshell) and add `HPC017` plaintext-secret lint in `src/lint/`.

### Phase 2 — Combined Bundle, Tarball & Artifact Signing (Role B + Role C)

- Add `TrustSettings` (with plain `.pub` role lists `authors`/`witnesses`/`container_signers` + smart SSH key auto-discovery), `/etc/hpc-compose/` layered trust-root discovery, and `ssh_keygen` / `cosign` binary overrides in `src/context.rs`.
- Wire `jobs export --sign` (auto-emitting `provenance-statement.json` and signing `--tarball`), `--cosign`, `--verify` (directory + `.tar.gz`), `--verify-key`, `--allowed-signers`, `--trust-root`, `--require-signed`, `--min-witnesses`, `--verify-time`, and `artifacts --sign / --verify`.
- Update `src/report/html.rs` with the non-circular `"Provenance & Chain of Custody"` panel and **visually verify** light, dark, comparison, and mobile PNG renders via headless Chrome.
- Update JSON schemas (`schema/outputs/*.schema.json`, `schema/hpc-compose.schema.json`), manpages, and docs.
- Add end-to-end behavioral tests using real temp Ed25519 keys (Role B + Role C), verifying downgrade/tamper/replay/quorum/Sybil/extra-file/symlink failure modes and independent `ssh-keygen -Y verify` interop.

### Phase 3 — Container Verification, `prepare` Derivation & `cache sign` (Role A)

- Add `runtime.verify` / `x-runtime.verify` spec schema & validation (`enforce` ⇒ mandatory `@sha256:`; Enroot `#` URI canonicalization fixing `SifBackend::import_base_image`).
- Add `cosign` and `apptainer` verifier adapters in `src/signing/` (`cosign verify` / `verify-blob` air-gap flags; `apptainer verify --local/--key` without `--ocsp-verify`).
- Extend `CacheEntryManifest`, `prepare`, and `JobProvenance` with `base_artifact_sha256`, `prepare_recipe_sha256`, `prepare_mounts_sha256`, and `ContainerVerificationReceipt` + cache-hit re-hashing under lock.
- Wire `prepare --verify-containers / --sign`, `cache sign`, `preflight` checks, `jobs export --verify --container-policy [off|blessed-base|blessed-only] [--container-store <DIR>]`, and optional compute-node `verify_containers_at_launch` SHA-256 guard.
- Add fake-binary (`cosign`, `enroot`, `apptainer`) + real `ssh-keygen` end-to-end 3-role chain tests (Role A → `prepare` → `up` → Role B `jobs export --sign` → Role C `--cosign` → `--verify`).

### Phase 4 — Container Hardening & `/run/secrets` File Mounts + Live `ssh gpu` Verification

- Add Compose-standard `services.<svc>.read_only`, `runtime.isolation` (`mount_home`, `remap_root`) + Pyxis `srun --help` preflight probes + `read_only`-without-scratch lint warning + `shell --service` parity.
- Add Compose-standard `services.<svc>.secrets` → `/run/secrets/<name>:ro` (`0700`/`0600` cluster-side `file:` staging, optional multi-node `/dev/shm` fan-out, teardown cleanup, requeue safety, preflight `0600` & `up --remote` rsync warnings).
- Run live end-to-end verification on `ssh gpu` across **both Pyxis/Enroot `4.2.0` and Apptainer `1.6.0`**: signed `.sqsh` + signed `.sif` + `read_only: true` + `/run/secrets/token` + `jobs export --ro-crate --report --tarball --attestation --sign` + witness `--cosign` + independent `ssh-keygen -Y verify` + headless Chrome visual inspection of rendered reports.

---

## 10. Post-ICPE Research Extension: Verifiable Selective Redaction (Split-Leaf Merkle Trees) & Slurm-Witnessed Append-Only Transparency Logs

### 10.1 Motivation: Two Unsolved Tensions in Scientific HPC Reproducibility

Standard post-hoc bundle signing (Options 2–3) and archival DOIs (Zenodo) leave two realistic integrity gaps in empirical HPC/AI research:

1. **The Redaction vs. Authenticity Paradox:** Shared HPC centers forbid publishing raw hostnames, internal usernames, account codes, network topology, `.env` secrets, or raw logs. Because redacting a run changes file bytes and SHA-256 digests, any cluster-side signature computed over raw run files breaks on export — whereas signing *after* redaction on a laptop cannot distinguish legitimate secret stripping from quietly editing telemetry values (e.g., halving reported GPU energy).
2. **Silent Cherry-Picking & Post-Hoc Backdating ("File Drawer" Problem):** Signing a bundle only at paper-submission time snapshots whichever runs the author chose to keep. It cannot prove *when* a run executed, whether its spec and container were fixed *before* observing results, or whether 15 noisy/unfavorable runs in the same campaign were quietly deleted.

### 10.2 Why Merkle Transparency Logs Instead of a Cryptocurrency Blockchain

Public blockchains (Ethereum, smart contracts, proof-of-stake tokens) introduce gas fees, wallets, non-deterministic network dependencies, and reviewer skepticism while offering **no security advantage** over **Certificate-Transparency-style append-only Merkle logs** (e.g., **Sigstore Rekor**, **Sigsum**, or **C2SP `tlog-tiles` / RFC 6962**):

- Zero transaction fees, zero wallets, native compatibility with `in-toto` / SLSA / `cosign`.
- Produces compact, **offline-verifiable Merkle inclusion proofs** and Signed Tree Heads (STHs), preserving `hpc-compose`'s zero-egress verification model for air-gapped reviewers.
- Can be operated by a university, HPC center, conference artifact evaluation committee, or public transparency log (with independent witness cosigners preventing split-view equivocation).

### 10.3 Architecture: Three-Step Lock-and-Key Flow

This extension pairs a **split-leaf Merkle tree** over each run's outputs with a lightweight (~50-line) cluster-side **Slurm Prolog/Epilog witness** installed by a cluster administrator or conference evaluation cluster.

#### Step 1 — Pre-Registration at Job Start (`Slurm Prolog` -> Transparency Log)

When Slurm allocates the node and before user code executes, the cluster witness hashes the exact inputs Slurm is launching:

- `script_sha256` (exact `.sbatch` spooled by `slurmctld`)
- Container artifact digests (`.sqsh`/`.sif` SHA-256) and `@sha256:` image references
- Node-observed hardware facts (`GPU model`, driver version, allocation geometry, Slurm job ID, UTC timestamp)
- Optional `campaign_id` grouping related study replicates

The witness signs this start commitment with the cluster key and appends `(campaign_id, seq, job_id, start_commitment_sha256, ts_utc)` to the append-only transparency log. Once logged, the run's start inputs and existence cannot be retroactively altered or erased.

#### Step 2 — Split-Leaf Merkle Tree at Job Completion (`Slurm Epilog` -> Transparency Log)

Instead of hashing the raw job directory as one monolithic blob, telemetry and provenance are partitioned into **public pseudonymized leaves** and **private identity/secret leaves** before computing the Merkle root:

```text
                    [ Signed Merkle Root R ]   <-- cluster witness signature + transparency log entry
                     /                    \
         [ Public Subtree ]            [ Private Subtree ]
          /      |       \              /               \
  gpu_anon    phases  artifacts   host_map.json      diagnostics/ + raw logs
(node-01,     events   manifest   (cn0412->node-01,  (IPs, paths, env,
 gpu-01)      stats    digests     GPU-xxx->gpu-01,   gpu_processes.jsonl)
                                   account/user)
```

- **Public Subtree:** Contains scientific measurements (`gpu_anon.jsonl`, `cpu_anon.jsonl`, `slurm_anon.jsonl`, `coverage.jsonl`, `events_anon.jsonl`, `app_metrics.jsonl`, `artifacts/manifest.json`, redacted `config_snapshot_yaml`, `script_sha256`, `host_public.json`) already keyed by deterministic run-local pseudonyms (`node-01`, `gpu-01`).
- **Private Subtree:** Contains the private identity map (`host_map.json` linking real hostnames, GPU UUIDs, Slurm accounts, and usernames to pseudonyms), raw service/batch logs, `metrics/diagnostics/`, `gpu_processes.jsonl`, and any non-exportable scratch metadata.
- **Domain-Separated Merkle Hashing (RFC 6962):** Leaf hashes use `SHA-256(0x00 || canonical_path || 0x00 || file_bytes)` and interior nodes use `SHA-256(0x01 || left_hash || right_hash)` to prevent second-preimage and leaf/interior confusion attacks.
- The `Slurm Epilog` witness computes Merkle root `R`, signs `(job_id, start_commitment_sha256, R, slurm_exit_state, end_ts_utc)`, and appends the completion entry to the transparency log, saving the log's Merkle inclusion proof and Signed Tree Head alongside the job metadata.

#### Step 3 — Verifiable Selective Redaction (`jobs export` & Offline `--verify`)

When exporting a run for publication or artifact evaluation:

1. `hpc-compose jobs export` **drops the entire Private Subtree** so zero hostnames, GPU UUIDs, accounts, raw logs, or secrets leave the cluster.
2. In place of the dropped subtree, the bundle stores a compact `merkle-proof.json` carrying the **opaque 32-byte sibling digest** `H(Private Subtree)` (plus `tlog-inclusion.json` with the transparency-log inclusion proof and Signed Tree Head).
3. Offline on a reviewer's machine (`hpc-compose jobs export --verify`, zero network required):
   - Re-hashes every exported file in the Public Subtree using the domain-separated leaf rule.
   - Combines the computed Public Subtree root with the opaque 32-byte `H(Private Subtree)` sibling hash to reconstruct the **exact original Merkle root `R`**.
   - Verifies the cluster witness signature over `R` against the configured cluster trust anchor (`/etc/hpc-compose/trust.toml` or `--trust-root`).
   - Verifies the Merkle inclusion proof linking the start and completion commitments to the transparency log's Signed Tree Head (confirming exact timestamps, valid key window, and campaign sequence continuity).

### 10.4 Security Properties & Honest Threat-Model Boundaries

| Property | What It Guarantees | Honest Limit / Non-Claim |
| :--- | :--- | :--- |
| **Verifiable redaction** | Proves exported telemetry, phases, energy inputs, and artifact digests came byte-for-byte from a witnessed cluster job even after private files were removed. | Requires pseudonymized telemetry to be emitted into separate leaves at runtime/epilog; rewriting bytes inside a leaf after sealing breaks that leaf's hash. |
| **Anti-cherry-picking** | Within a witnessed `campaign_id` or institutional allocation, gaps or unclosed start commitments in the append-only log reveal omitted or failed runs. | Cannot stop a determined adversary from tuning secretly on a separate unwitnessed machine before launching an official witnessed campaign. |
| **Anti-backdating & key-rotation resilience** | Transparency log inclusion proves the commitment existed before timestamp `T` and before a key was rotated or revoked. | Still requires trusting the log's append-only property (mitigated by independent witness cosigning of Signed Tree Heads, e.g., Sigsum/C2SP witnesses). |
| **Oracle boundary (malicious user code)** | Binds exact container digests, `script_sha256`, and node-observed GPU/Slurm hardware telemetry to the witnessed run. | **Does not prevent malicious application logic inside the container** (e.g., a script hardcoding a fake accuracy number). Code authenticity relies on publishing inspectable pinned code/containers or independent re-execution; witnessing makes discrepancies between claimed workload and observed GPU behavior much harder to fake. |
| **Deployment privilege boundary** | Core `hpc-compose` stays 100% unprivileged; offline verification stays zero-egress. | Tamper-resistant witnessing requires a cluster admin (or conference evaluation cluster) to deploy the `Slurm Prolog`/`Epilog` hook. Author-only transparency logging still provides timestamping and Merkle redaction, but not resistance against a malicious author. |

### 10.5 Roadmap & Research Positioning

- **Not in `v0.4.0` (ICPE 2027 Tool Artifact):** Keep `v0.4.0` strictly unprivileged and focused on Option 1 + empirical evaluation.
- **Follow-up research track (post-ICPE / Option 3+):** Bridging HPC observability, privacy-preserving Merkle selective redaction, and SLSA/Rekor/Sigsum transparency logs via a minimal Slurm Prolog/Epilog witness is a standalone systems/security research contribution (well suited to an SC, EuroSys, or ICPE main-track paper) and tracked as long-horizon backlog candidate `MOON-07` in [`2026-07-feature-brainstorm.md`](2026-07-feature-brainstorm.md).
