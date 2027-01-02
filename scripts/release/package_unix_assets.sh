#!/usr/bin/env bash
# Package a Unix release tarball (binary, README, manpages, examples) and its SHA-256 sidecar.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"
: "${MATRIX_TARGET:?MATRIX_TARGET is required}"
: "${MATRIX_BINARY_NAME:?MATRIX_BINARY_NAME is required}"

version="${RELEASE_TAG}"
asset="hpc-compose-${version}-${MATRIX_TARGET}.tar.gz"
checksum="${asset}.sha256"
stage_dir="$(mktemp -d)"
trap 'rm -rf "${stage_dir}"' EXIT

mkdir -p dist
cp "target/${MATRIX_TARGET}/dist/${MATRIX_BINARY_NAME}" "${stage_dir}/"
cp README.md "${stage_dir}/"
mkdir -p "${stage_dir}/share/man"
cp -R man/man1 "${stage_dir}/share/man/"
cp -R examples "${stage_dir}/examples"
tar -C "${stage_dir}" -czf "dist/${asset}" "${MATRIX_BINARY_NAME}" README.md share/man/man1 examples
hash="$(shasum -a 256 "dist/${asset}" | cut -d ' ' -f 1)"
printf '%s  %s\n' "${hash}" "${asset}" > "dist/${checksum}"
