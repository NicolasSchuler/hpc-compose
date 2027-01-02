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
  local -a args=(
    "$REPO_ROOT/scripts/benchmark/verify_integrity.py"
    verify-manifest
    --base-dir "$base_dir"
    --manifest "$manifest_file"
  )
  if [[ -n "$archive_extract_root" ]]; then
    args+=(--extract-root "$archive_extract_root")
  fi
  python3 "${args[@]}"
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
    "$archive_dir" \
    --out "$tmp_dir/ro_crate_check.json" \
    --expect-file-hashes 764 \
    --print-summary

  step "4/9" "Verify 1-byte tamper rejection on a temporary archive copy"
  cp -R "$archive_dir" "$tmp_dir/tampered_archive"
  python3 "$REPO_ROOT/scripts/benchmark/verify_integrity.py" tamper-byte \
    "$tmp_dir/tampered_archive/bundle-receipt.json"
  local rc=0
  "$bin" jobs export --verify "$tmp_dir/tampered_archive" >/dev/null 2>&1 || rc=$?
  if [[ "$rc" -ne 1 ]]; then
    echo "ERROR: tampered archive verification exited with status $rc (expected 1)!" >&2
    exit 1
  fi
  echo "PASS: 1-byte tamper rejected with exit code 1"

  step "5/9" "Run live redaction-canary (15/15), boundary (2/2), tamper, and spec-drift audit"
  python3 "$REPO_ROOT/scripts/benchmark/verify_integrity.py" canary-audit \
    --hpc-compose-bin "$bin" \
    --out "$tmp_dir/canary_audit.json" \
    --print-summary

  step "6/9" "Verify read-only offline --archive-root replay (Job 205 phases, Job 194 blackout, N-way diff)"
  "$bin" stats --archive-root "$archive_dir" --job-id 205 --summary --by-phase --format json > "$tmp_dir/job205.json"
  "$bin" stats --archive-root "$archive_dir" --job-id 194 --summary --format json > "$tmp_dir/job194.json"
  "$bin" diff --archive-root "$archive_dir" --jobs 205,206 --by-phase --format json > "$tmp_dir/diff_205_206.json"
  python3 "$REPO_ROOT/scripts/benchmark/verify_integrity.py" check-offline-replay \
    --job205 "$tmp_dir/job205.json" \
    --job194 "$tmp_dir/job194.json" \
    --diff "$tmp_dir/diff_205_206.json"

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

  step "8/9" "Validate versioned JSON output schemas, policy file, Listing 1, and Repurpose Exercise specs"
  python3 "$REPO_ROOT/scripts/benchmark/verify_integrity.py" check-schemas \
    --schema-dir "$REPO_ROOT/schema" \
    --policy-file "$REPO_ROOT/agent-command-policy.json" \
    --min-outputs 53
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
  python3 "$REPO_ROOT/scripts/benchmark/verify_integrity.py" scan-leaks \
    "$archive_dir" \
    "$SCRIPT_DIR/truth" \
    "$SCRIPT_DIR/campaign_manifest.json" \
    "$SCRIPT_DIR/canary_audit.json" \
    "$SCRIPT_DIR/pilot_report.json" \
    "$SCRIPT_DIR/devcluster_lifecycle_results.json" \
    "$SCRIPT_DIR/devcluster_extra_metrics.json" \
    "$SCRIPT_DIR/expected" \
    "$SCRIPT_DIR/specs" \
    "$REPO_ROOT/schema"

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

  python3 "$REPO_ROOT/scripts/benchmark/verify_integrity.py" check-drill-report \
    "$out_json" --expect-drills 5
  echo "Live dev-cluster drill report written to: $out_json"
  echo "ALL SLURM DEV-CLUSTER CHECKS PASSED."
}

case "$MODE" in
  offline) run_offline ;;
  slurm)   run_slurm ;;
  all)     run_offline && run_slurm ;;
esac
