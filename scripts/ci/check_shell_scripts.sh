#!/usr/bin/env bash
# Run shellcheck across every tracked repository shell script and embedded shell/Python template.
set -euo pipefail

shopt -s nullglob

ci_scripts=(scripts/ci/*.sh)
release_scripts=(scripts/release/*.sh)
render_shell_templates=(src/render/shell/*.bash)
doctor_smoke_templates=(src/commands/doctor/smoke/*.bash)

if (( ${#ci_scripts[@]} == 0 )); then
  echo "expected shell scripts under scripts/ci/*.sh" >&2
  exit 1
fi
if (( ${#release_scripts[@]} == 0 )); then
  echo "expected shell scripts under scripts/release/*.sh" >&2
  exit 1
fi
if (( ${#render_shell_templates[@]} == 0 )); then
  echo "expected shell templates under src/render/shell/*.bash" >&2
  exit 1
fi
if (( ${#doctor_smoke_templates[@]} == 0 )); then
  echo "expected smoke templates under src/commands/doctor/smoke/*.bash" >&2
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
  scripts/lib/devcluster_common.sh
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
  src/render/shell/rstudio_launch.sh
)

shellcheck -x "${scripts[@]}"
shellcheck -s bash -e SC2034 "${render_shell_templates[@]}"
shellcheck -s bash \
  src/commands/completions/bash_dynamic.bash \
  "${doctor_smoke_templates[@]}"
python3 -m py_compile src/render/shell/amd_smi_rows.py
