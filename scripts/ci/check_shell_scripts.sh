#!/usr/bin/env bash
# Run shellcheck across every tracked repository shell script, including CI and release helpers.
set -euo pipefail

shopt -s nullglob

ci_scripts=(scripts/ci/*.sh)
release_scripts=(scripts/release/*.sh)

if (( ${#ci_scripts[@]} == 0 )); then
  echo "expected shell scripts under scripts/ci/*.sh" >&2
  exit 1
fi
if (( ${#release_scripts[@]} == 0 )); then
  echo "expected shell scripts under scripts/release/*.sh" >&2
  exit 1
fi

scripts=(
  .githooks/pre-commit
  install.sh
  docs/brand/render.sh
  artifact/check.sh
  scripts/benchmark/pilot_preflight.sh
  scripts/cluster_smoke.sh
  scripts/devcluster.sh
  scripts/devcluster_engine.sh
  scripts/devcluster_collect_evidence.sh
  scripts/devcluster_case.sh
  scripts/devcluster_local_case.sh
  scripts/devcluster_eval_drills.sh
  scripts/devcluster_e2e.sh
  scripts/devcluster_remote_e2e.sh
  scripts/devcluster_otp_e2e.sh
  scripts/remote_gpu_e2e.sh
  scripts/test_linux.sh
  "${ci_scripts[@]}"
  "${release_scripts[@]}"
  dev-cluster/entrypoint.sh
  dev-cluster/otp-sim.sh
  dev-cluster/simgpu/nvidia-smi
  companions/hpc-compose-bar/macos/scripts/bundle-app.sh
)

shellcheck "${scripts[@]}"
