#!/usr/bin/env bash
set -euo pipefail

# One-command artifact verification script for hpc-compose (ICPE 2027 Artifact Track).
# Usage:
#   ./artifact/check.sh [offline|slurm|all]
#
# Environment overrides:
#   HPC_COMPOSE_BIN   Path to hpc-compose binary (defaults to target/release/hpc-compose,
#                     target/debug/hpc-compose, or hpc-compose on PATH).
#   DEVCLUSTER_REPS   Number of repetitions per live dev-cluster drill (default: 1).
#   DEVCLUSTER_E2E_DOWN  Set to 1 to tear down the dev-cluster after slurm drills.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
MODE="${1:-offline}"

case "$MODE" in
  offline|slurm|all) ;;
  -h|--help)
    cat <<'EOF'
Usage: ./artifact/check.sh [offline|slurm|all]

Modes:
  offline  Verify archive.tar.gz checksum, extract archive into a temporary directory,
           verify campaign_SHA256SUMS, truth/SHA256SUMS, sealed RTX 4090 archive
           digests & Ed25519 SSHSIG signature, RO-Crate 1.1 (Process Run Crate 0.5)
           hashes, 1-byte tamper rejection, live redaction canaries & spec-drift
           detection, read-only --archive-root replay, byte-identical regeneration of
           Tables 1-2, macros, and Figure 2, Listing 1 & Repurpose Exercise specs,
           53 JSON output schemas, and zero raw host/user/UUID leaks.
  slurm    Run live 3-node Slurm dev-cluster fault-injection and lifecycle drills
           (requires Docker or Podman with compose support).
  all      Run both offline and slurm checks.
EOF
    exit 0
    ;;
  *)
    echo "Unknown mode: $MODE (expected offline, slurm, or all)" >&2
    exit 2
    ;;
esac

TMP_DIRS=()
cleanup() {
  (( ${#TMP_DIRS[@]} > 0 )) || return 0
  local d
  for d in "${TMP_DIRS[@]}"; do
    if [[ -n "$d" && -d "$d" ]]; then
      rm -rf "$d"
    fi
  done
}
trap cleanup EXIT

resolve_bin() {
  if [[ -n "${HPC_COMPOSE_BIN:-}" ]]; then
    if [[ -x "$HPC_COMPOSE_BIN" ]]; then
      printf '%s\n' "$HPC_COMPOSE_BIN"
      return
    fi
    local resolved
    if resolved="$(command -v "$HPC_COMPOSE_BIN" 2>/dev/null)" && [[ -x "$resolved" ]]; then
      printf '%s\n' "$resolved"
      return
    fi
    echo "ERROR: HPC_COMPOSE_BIN is not executable: $HPC_COMPOSE_BIN" >&2
    exit 1
  fi
  local candidate
  for candidate in \
    "$REPO_ROOT/target/release/hpc-compose" \
    "$REPO_ROOT/target/debug/hpc-compose"; do
    if [[ -x "$candidate" ]]; then
      printf '%s\n' "$candidate"
      return
    fi
  done
  if command -v hpc-compose >/dev/null 2>&1; then
    command -v hpc-compose
    return
  fi
  echo "ERROR: hpc-compose binary not found. Build from repo root with \`cargo build --release --locked\` or set HPC_COMPOSE_BIN=/path/to/hpc-compose." >&2
  exit 1
}

verify_sha256_manifest() {
  local base_dir="$1"
  local manifest_file="$2"
  local archive_extract_root="${3:-}"
  python3 - "$base_dir" "$manifest_file" "$archive_extract_root" <<'PY'
import hashlib, pathlib, sys
base = pathlib.Path(sys.argv[1])
manifest = pathlib.Path(sys.argv[2])
extract_root = pathlib.Path(sys.argv[3]) if sys.argv[3] else None
checked = 0
for raw in manifest.read_text(encoding="utf-8").splitlines():
    line = raw.strip()
    if not line:
        continue
    expected, rel = line.split(None, 1)
    rel = rel.strip().removeprefix("./")
    if extract_root is not None and rel.startswith("archive/"):
        target = extract_root / rel
    else:
        target = base / rel
    if not target.is_file():
        print(f"MISSING: {rel} (looked at {target})", file=sys.stderr)
        sys.exit(1)
    h = hashlib.sha256()
    with target.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    actual = h.hexdigest()
    if actual != expected.lower():
        print(f"MISMATCH: {rel} expected={expected} actual={actual}", file=sys.stderr)
        sys.exit(1)
    checked += 1
print(f"verified {checked} SHA-256 entries in {manifest.name}")
PY
}

step() {
  printf '\n[%s] %s\n' "$1" "$2"
}

run_offline() {
  local bin tmp_dir archive_dir
  bin="$(resolve_bin)"
  tmp_dir="$(mktemp -d)"
  TMP_DIRS+=("$tmp_dir")
  archive_dir="$tmp_dir/archive"

  echo "=== hpc-compose ICPE 2027 Artifact Verification (offline) ==="
  echo "Binary: $bin ($("$bin" --version))"
  echo "Python: $(python3 --version)"

  step "1/9" "Verify archive.tar.gz.sha256 & detached SSHSIG, extract archive.tar.gz, and verify campaign & truth SHA256SUMS"
  verify_sha256_manifest "$SCRIPT_DIR" "$SCRIPT_DIR/archive.tar.gz.sha256"
  if command -v ssh-keygen >/dev/null 2>&1; then
    local pub_key_line
    IFS= read -r pub_key_line < "$SCRIPT_DIR/campaign_ed25519.pub"
    printf '%s %s\n' "icpe2027-campaign-signing" "$pub_key_line" > "$tmp_dir/allowed_signers"
    ssh-keygen -Y verify \
      -f "$tmp_dir/allowed_signers" \
      -I icpe2027-campaign-signing \
      -n hpc-compose:tarball:v1 \
      -s "$SCRIPT_DIR/archive.tar.gz.sha256.sshsig" \
      < "$SCRIPT_DIR/archive.tar.gz.sha256"
  else
    echo "NOTE: ssh-keygen not installed; skipping detached archive.tar.gz.sha256.sshsig verification"
  fi
  tar -xzf "$SCRIPT_DIR/archive.tar.gz" -C "$tmp_dir"
  if [[ ! -d "$archive_dir" ]]; then
    echo "ERROR: expected extracted archive directory at $archive_dir" >&2
    exit 1
  fi
  verify_sha256_manifest "$SCRIPT_DIR" "$SCRIPT_DIR/campaign_SHA256SUMS" "$tmp_dir"
  verify_sha256_manifest "$SCRIPT_DIR/truth" "$SCRIPT_DIR/truth/SHA256SUMS"

  step "2/9" "Verify sealed RTX 4090 archive digests & Ed25519 SSHSIG signature"
  "$bin" jobs export --verify "$archive_dir" --verify-key "$SCRIPT_DIR/campaign_ed25519.pub"

  step "3/9" "Run independent RO-Crate 1.1 (Process Run Crate 0.5) validator"
  python3 "$REPO_ROOT/scripts/benchmark/verify_integrity.py" validate-ro-crate \
    "$archive_dir" --out "$tmp_dir/ro_crate_check.json"
  python3 - "$tmp_dir/ro_crate_check.json" <<'PY'
import json, pathlib, sys
res = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
assert res.get("valid") is True, res
assert res.get("file_hashes_verified", 0) == 764, res
print(
    f"PASS: RO-Crate 1.1 (Process Run Crate 0.5) valid={res['valid']} "
    f"file_hashes_verified={res['file_hashes_verified']}/{res['file_entities_checked']} "
    f"warnings={len(res.get('warnings', []))}"
)
PY

  step "4/9" "Verify 1-byte tamper rejection on a temporary archive copy"
  cp -R "$archive_dir" "$tmp_dir/tampered_archive"
  python3 - "$tmp_dir/tampered_archive/bundle-receipt.json" <<'PY'
import pathlib, sys
p = pathlib.Path(sys.argv[1])
data = bytearray(p.read_bytes())
data[-1] ^= 0x01
p.write_bytes(bytes(data))
PY
  local rc=0
  "$bin" jobs export --verify "$tmp_dir/tampered_archive" >/dev/null 2>&1 || rc=$?
  if [[ "$rc" -ne 1 ]]; then
    echo "ERROR: tampered archive verification exited with status $rc (expected 1)!" >&2
    exit 1
  fi
  echo "PASS: 1-byte tamper rejected with exit code 1"

  step "5/9" "Run live redaction-canary (15/15), boundary (2/2), tamper, and spec-drift audit"
  python3 "$REPO_ROOT/scripts/benchmark/verify_integrity.py" canary-audit \
    --hpc-compose-bin "$bin" --out "$tmp_dir/canary_audit.json"
  python3 - "$tmp_dir/canary_audit.json" <<'PY'
import json, pathlib, sys
res = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
assert res["in_policy_detected"] == 15 and res["in_policy_injected"] == 15, res
b = res.get("documented_boundaries", {})
b_ok = int(bool(b.get("short_env_value_lt8_preserved"))) + int(bool(b.get("opt_in_include_artifacts_preserved")))
assert b_ok == 2, b
assert res["one_byte_tamper_rejected"] is True, res
assert res["single_field_spec_drift_detected"] is True, res
print(
    f"PASS: canaries={res['in_policy_detected']}/{res['in_policy_injected']} "
    f"boundaries={b_ok}/2 "
    f"tamper_rejected={res['one_byte_tamper_rejected']} "
    f"drift_detected={res['single_field_spec_drift_detected']}"
)
PY

  step "6/9" "Verify read-only offline --archive-root replay (Job 205 phases, Job 194 blackout, N-way diff)"
  "$bin" stats --archive-root "$archive_dir" --job-id 205 --summary --by-phase --format json > "$tmp_dir/job205.json"
  "$bin" stats --archive-root "$archive_dir" --job-id 194 --summary --format json > "$tmp_dir/job194.json"
  "$bin" diff --archive-root "$archive_dir" --jobs 205,206 --by-phase --format json > "$tmp_dir/diff_205_206.json"
  python3 - "$tmp_dir/job205.json" "$tmp_dir/job194.json" "$tmp_dir/diff_205_206.json" <<'PY'
import json, pathlib, sys
j205 = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
j194 = json.loads(pathlib.Path(sys.argv[2]).read_text(encoding="utf-8"))
diff = json.loads(pathlib.Path(sys.argv[3]).read_text(encoding="utf-8"))
phases_obj = j205.get("phases") or {}
phases_list = phases_obj.get("phases") if isinstance(phases_obj, dict) else phases_obj
assert isinstance(phases_list, list) and len(phases_list) >= 3, f"expected phase breakdown on Job 205, got keys={list(j205.keys())}"
j194_txt = json.dumps(j194)
assert "lower_bound" in j194_txt or "outage_excluded" in j194_txt, "expected outage-honest disclosure on Job 194"
assert len(diff.get("runs", [])) == 2, diff.keys()
print(f"PASS: offline --archive-root replay verified (Job 205: {len(phases_list)} phases; Job 194 blackout lower_bound; 2-way phase diff)")
PY

  step "7/9" "Regenerate Tables 1-2, paper_macros.tex, and Figure 2 SVG offline and diff against expected/"
  mkdir -p "$tmp_dir/regen"
  python3 "$REPO_ROOT/scripts/benchmark/analyze_campaign.py" \
    --manifest "$SCRIPT_DIR/campaign_manifest.json" \
    --archive-root "$archive_dir" \
    --truth-dir "$SCRIPT_DIR/truth" \
    --canary-audit-json "$tmp_dir/canary_audit.json" \
    --lifecycle-json "$SCRIPT_DIR/devcluster_lifecycle_results.json" \
    --hpc-compose-bin "$bin" \
    --out-dir "$tmp_dir/regen"
  python3 "$REPO_ROOT/scripts/benchmark/plot_phase_breakdown.py" \
    --in "$tmp_dir/regen/phase_breakdown_data.json" \
    --out "$tmp_dir/regen/phase_breakdown.svg" \
    --tokens "$REPO_ROOT/schema/design-tokens.json"

  local artifact_file
  for artifact_file in \
    table1.json table1.tex table1.md \
    table2.json table2.tex table2.md \
    paper_macros.tex \
    phase_breakdown_data.json \
    phase_breakdown.svg; do
    diff -u "$SCRIPT_DIR/expected/$artifact_file" "$tmp_dir/regen/$artifact_file"
  done
  echo "PASS: all 9 regenerated paper tables, macros, JSON, and SVG match expected/ byte-for-byte"

  step "8/9" "Validate 53 versioned JSON output schemas, policy file, Listing 1, and Repurpose Exercise specs"
  python3 - "$REPO_ROOT/schema" "$REPO_ROOT/agent-command-policy.json" <<'PY'
import json, pathlib, sys
schema_dir = pathlib.Path(sys.argv[1])
policy_path = pathlib.Path(sys.argv[2])
outputs = sorted((schema_dir / "outputs").glob("*.json"))
assert len(outputs) == 53, f"expected 53 output schemas, found {len(outputs)}"
for p in outputs + [
    policy_path,
    schema_dir / "design-tokens.json",
    schema_dir / "hpc-compose.schema.json",
    schema_dir / "hpc-compose-settings.schema.json",
    schema_dir / "annotations.schema.json",
]:
    json.loads(p.read_text(encoding="utf-8"))
print(f"PASS: parsed {len(outputs)} output schemas + 5 core schema/policy files")
PY
  local spec_file stem out_sbatch
  local sbatch_files=()
  for spec_file in "$SCRIPT_DIR"/specs/*.yaml; do
    stem="$(basename "${spec_file%.yaml}")"
    out_sbatch="$tmp_dir/${stem}.sbatch"
    env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "$bin" validate -f "$spec_file" >/dev/null
    env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "$bin" lint -f "$spec_file" >/dev/null
    env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "$bin" render -f "$spec_file" --output "$out_sbatch" >/dev/null
    sbatch_files+=("$out_sbatch")
  done
  if [[ "${#sbatch_files[@]}" -eq 0 ]]; then
    echo "ERROR: no specs found under $SCRIPT_DIR/specs/*.yaml" >&2
    exit 1
  fi
  if command -v shellcheck >/dev/null 2>&1; then
    shellcheck -e SC2034 -x -s bash "${sbatch_files[@]}"
  fi
  echo "PASS: all ${#sbatch_files[@]} artifact specs validate, lint, and render cleanly"

  step "9/9" "Scan extracted archive and artifact bundle for raw GPU UUIDs, user home paths, or workstation hosts"
  python3 - \
    "$archive_dir" \
    "$SCRIPT_DIR/truth" \
    "$SCRIPT_DIR/campaign_manifest.json" \
    "$SCRIPT_DIR/canary_audit.json" \
    "$SCRIPT_DIR/pilot_report.json" \
    "$SCRIPT_DIR/devcluster_lifecycle_results.json" \
    "$SCRIPT_DIR/devcluster_extra_metrics.json" \
    "$SCRIPT_DIR/expected" \
    "$SCRIPT_DIR/specs" \
    "$REPO_ROOT/schema" <<'PY'
import pathlib, re, sys

PATTERNS = [
    ("raw_gpu_uuid", re.compile(r"GPU-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")),
    ("raw_linux_home", re.compile(r"/home/(?!researcher\b|user\b|ubuntu\b|hpc\b|runner\b)[a-z][a-z0-9._-]{1,31}")),
    ("raw_macos_home", re.compile(r"/Users/(?!researcher\b|user\b)[A-Za-z][A-Za-z0-9._-]{1,31}")),
    ("raw_lab_workstation", re.compile(r"\b(?:[a-z][0-9]{2}pc[0-9]+|[a-z]{2,4}-ws-[0-9]+)\b")),
]

hits = []
for arg in sys.argv[1:]:
    root = pathlib.Path(arg)
    files = [root] if root.is_file() else sorted(p for p in root.rglob("*") if p.is_file())
    for path in files:
        if path.suffix in {".png", ".pdf", ".gz", ".tar", ".sshsig"}:
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for label, pat in PATTERNS:
            m = pat.search(text)
            if m:
                hits.append(f"{label} in {path}")
if hits:
    print("ERROR: potential unredacted cluster/user identifier(s) detected:", file=sys.stderr)
    for h in hits[:20]:
        print(f"  - {h}", file=sys.stderr)
    sys.exit(1)
print("PASS: 0 raw GPU UUID, user home path, or workstation host leaks detected across bundle")
PY

  echo ""
  echo "ALL OFFLINE CHECKS PASSED."
}

run_slurm() {
  echo "=== hpc-compose ICPE 2027 Artifact Verification (live 3-node Slurm dev-cluster) ==="
  if ! command -v docker >/dev/null 2>&1 && ! command -v podman >/dev/null 2>&1; then
    echo "ERROR: Docker or Podman is required for './artifact/check.sh slurm'." >&2
    exit 1
  fi
  local out_dir out_json status
  out_dir="$(mktemp -d "${TMPDIR:-/tmp}/devcluster-drills-XXXXXX")"
  out_json="$out_dir/devcluster-drills.json"

  status=0
  DEVCLUSTER_E2E_DOWN="${DEVCLUSTER_E2E_DOWN:-0}" \
    bash "$REPO_ROOT/scripts/devcluster_eval_drills.sh" \
    --reps "${DEVCLUSTER_REPS:-1}" \
    --out "$out_json" || status=$?

  if [[ "${DEVCLUSTER_E2E_DOWN:-0}" == "1" ]]; then
    "$REPO_ROOT/scripts/devcluster.sh" down >/dev/null 2>&1 || true
  fi

  if [[ "$status" -ne 0 ]]; then
    echo "ERROR: live dev-cluster drills exited with status $status (report: $out_json)" >&2
    exit "$status"
  fi

  if [[ ! -s "$out_json" ]]; then
    echo "ERROR: expected non-empty JSON report at $out_json" >&2
    exit 1
  fi

  python3 - "$out_json" <<'PY'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
doc = json.loads(p.read_text(encoding="utf-8"))
assert doc.get("all_passed") is True, f"expected all_passed == true: {doc}"
drills = doc.get("drills") or []
assert len(drills) == 5, f"expected 5 drills, got {len(drills)}"
print(
    f"PASS: verified structured drill report ({len(drills)} drills, "
    f"reps={doc.get('reps')}, all_passed={doc.get('all_passed')})"
)
PY
  echo "Live dev-cluster drill report written to: $out_json"
  echo "ALL SLURM DEV-CLUSTER CHECKS PASSED."
}

case "$MODE" in
  offline) run_offline ;;
  slurm)   run_slurm ;;
  all)     run_offline && run_slurm ;;
esac
