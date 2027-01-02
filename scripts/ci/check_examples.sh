#!/usr/bin/env bash
# Validate, lint artifact specs, render, and shellcheck all shipped examples and artifact specs.
set -euo pipefail

run_validate_one() {
  local hpc_bin="$1" spec="$2"
  echo "Validating ${spec}"
  env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "${hpc_bin}" validate -f "${spec}"
}

run_lint_one() {
  local hpc_bin="$1" spec="$2"
  echo "Linting ${spec}"
  env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "${hpc_bin}" lint -f "${spec}"
}

run_render_one() {
  local hpc_bin="$1" out_dir="$2" spec="$3"
  local stem="${spec%.yaml}"
  local out="${out_dir}/${stem//\//_}.sbatch"
  echo "Rendering ${spec}"
  env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "${hpc_bin}" render -f "${spec}" --output "${out}"
}

case "${1:-}" in
  --validate-one)
    run_validate_one "$2" "$3"
    exit 0
    ;;
  --lint-one)
    run_lint_one "$2" "$3"
    exit 0
    ;;
  --render-one)
    run_render_one "$2" "$3" "$4"
    exit 0
    ;;
esac

self="${BASH_SOURCE[0]}"
cargo build --locked --bin hpc-compose
hpc_bin="${CARGO_TARGET_DIR:-target}/debug/hpc-compose"

printf '%s\0' examples/*.yaml artifact/specs/*.yaml \
  | xargs -0 -n 1 -P 8 "${self}" --validate-one "${hpc_bin}"

printf '%s\0' artifact/specs/*.yaml \
  | xargs -0 -n 1 -P 4 "${self}" --lint-one "${hpc_bin}"

tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT

printf '%s\0' examples/*.yaml artifact/specs/*.yaml \
  | xargs -0 -n 1 -P 8 "${self}" --render-one "${hpc_bin}" "${tmpdir}"

printf '%s\0' "${tmpdir}"/*.sbatch \
  | xargs -0 -n 4 -P 8 shellcheck -e SC2034 -x -s bash
