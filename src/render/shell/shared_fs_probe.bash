#!/bin/bash
#SBATCH --job-name=hpc-compose-fs-probe
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --time=00:01:00

set -euo pipefail

PROBE_ROOT=@PROBE_ROOT@
LOGIN_TOKEN=@LOGIN_TOKEN@
RESULT="$PROBE_ROOT/result.env"

fail() {
  tmp_result="$RESULT.tmp.$$"
  printf 'status=error\nmessage=%s\n' "$1" > "$tmp_result"
  mv "$tmp_result" "$RESULT"
  exit 1
}

login_sentinel="$PROBE_ROOT/login-sentinel"
[[ -f "$login_sentinel" ]] || fail "login sentinel is not visible on the compute node"
observed="$(cat "$login_sentinel")"
[[ "$observed" == "$LOGIN_TOKEN" ]] || fail "login sentinel contents changed before compute read"

compute_tmp="$PROBE_ROOT/compute-sentinel.tmp"
compute_final="$PROBE_ROOT/compute-sentinel"
printf 'compute:%s\n' "${SLURM_JOB_ID:-unknown}" > "$compute_tmp"
mv "$compute_tmp" "$compute_final"
[[ -f "$compute_final" ]] || fail "compute-to-login rename target was not created"

rename_tmp="$PROBE_ROOT/rename.tmp"
rename_final="$PROBE_ROOT/rename.final"
printf 'rename-ok\n' > "$rename_tmp"
mv "$rename_tmp" "$rename_final"
[[ "$(cat "$rename_final")" == "rename-ok" ]] || fail "rename atomicity check read unexpected contents"

available_kb=""
if command -v df >/dev/null 2>&1; then
  available_kb="$(df -Pk "$PROBE_ROOT" 2>/dev/null | awk 'NR==2 {print $4}')" || available_kb=""
fi

tmp_result="$RESULT.tmp"
printf 'status=ok\navailable_kb=%s\n' "$available_kb" > "$tmp_result"
mv "$tmp_result" "$RESULT"
