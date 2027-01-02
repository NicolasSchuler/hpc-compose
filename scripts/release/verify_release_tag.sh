#!/usr/bin/env bash
# Verify RELEASE_TAG matches [package].version across the root and companion Cargo manifests.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"

for manifest in Cargo.toml companions/hpc-compose-bar/Cargo.toml companions/hpc-compose-mcp/Cargo.toml; do
  crate_version="$(scripts/release/read_cargo_version.sh "${manifest}")"
  expected_tag="v${crate_version}"
  if [ "${RELEASE_TAG}" != "${expected_tag}" ]; then
    echo "release tag/version mismatch: RELEASE_TAG=${RELEASE_TAG}, ${manifest} version=${crate_version}" >&2
    echo "expected release tag ${expected_tag}" >&2
    exit 1
  fi
done
