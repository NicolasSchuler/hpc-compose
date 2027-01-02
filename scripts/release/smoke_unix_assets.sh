#!/usr/bin/env bash
# Extract and smoke-test a packaged Unix release tarball.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"
: "${MATRIX_TARGET:?MATRIX_TARGET is required}"
: "${MATRIX_BINARY_NAME:?MATRIX_BINARY_NAME is required}"

version="${RELEASE_TAG}"
asset="hpc-compose-${version}-${MATRIX_TARGET}.tar.gz"
smoke_dir="$(mktemp -d)"
trap 'rm -rf "${smoke_dir}"' EXIT

tar -C "${smoke_dir}" -xzf "dist/${asset}"
"${smoke_dir}/${MATRIX_BINARY_NAME}" --version >/dev/null
test -f "${smoke_dir}/share/man/man1/hpc-compose.1"
test -f "${smoke_dir}/share/man/man1/hpc-compose-up.1"
test -f "${smoke_dir}/examples/minimal-batch.yaml"
