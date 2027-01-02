#!/usr/bin/env bash
# Smoke-test authoring commands (validate, render, schema) on the built debug binary.
set -euo pipefail

hpc_bin="${CARGO_TARGET_DIR:-target}/debug/hpc-compose"
tmp_dir="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/hpc-compose-smoke.XXXXXX")"
trap 'rm -rf "${tmp_dir}"' EXIT

"${hpc_bin}" validate -f examples/minimal-batch.yaml
"${hpc_bin}" render -f examples/minimal-batch.yaml --output "${tmp_dir}/minimal.sbatch"
"${hpc_bin}" schema > "${tmp_dir}/hpc-compose.schema.json"
python3 -m json.tool "${tmp_dir}/hpc-compose.schema.json" >/dev/null
