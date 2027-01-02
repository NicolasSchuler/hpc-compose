#!/usr/bin/env bash
# Update Formula/hpc-compose.rb and .github/latest-published-release from dist/SHA256SUMS.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"

version="${RELEASE_TAG#v}"
arm64_asset="hpc-compose-${RELEASE_TAG}-aarch64-apple-darwin.tar.gz"
x86_64_asset="hpc-compose-${RELEASE_TAG}-x86_64-apple-darwin.tar.gz"
linux_arm64_asset="hpc-compose-${RELEASE_TAG}-aarch64-unknown-linux-musl.tar.gz"
linux_x86_64_asset="hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.tar.gz"

arm64_sha="$(awk -v asset="${arm64_asset}" '$2 == asset { print $1 }' dist/SHA256SUMS)"
x86_64_sha="$(awk -v asset="${x86_64_asset}" '$2 == asset { print $1 }' dist/SHA256SUMS)"
linux_arm64_sha="$(awk -v asset="${linux_arm64_asset}" '$2 == asset { print $1 }' dist/SHA256SUMS)"
linux_x86_64_sha="$(awk -v asset="${linux_x86_64_asset}" '$2 == asset { print $1 }' dist/SHA256SUMS)"

[ -n "${arm64_sha}" ] || { echo "missing checksum for ${arm64_asset}" >&2; exit 1; }
[ -n "${x86_64_sha}" ] || { echo "missing checksum for ${x86_64_asset}" >&2; exit 1; }
[ -n "${linux_arm64_sha}" ] || { echo "missing checksum for ${linux_arm64_asset}" >&2; exit 1; }
[ -n "${linux_x86_64_sha}" ] || { echo "missing checksum for ${linux_x86_64_asset}" >&2; exit 1; }

python3 scripts/update_homebrew_formula.py \
  --version "${version}" \
  --arm64-sha256 "${arm64_sha}" \
  --x86-64-sha256 "${x86_64_sha}" \
  --linux-arm64-sha256 "${linux_arm64_sha}" \
  --linux-x86-64-sha256 "${linux_x86_64_sha}"
ruby -c Formula/hpc-compose.rb

# Canonical offline record of the latest GitHub release with published
# assets. Keep it in the formula-refresh PR: Cargo.toml may describe
# unreleased work on main, while this marker must only advance after
# the release assets and their checksums exist.
printf '%s\n' "${RELEASE_TAG}" > .github/latest-published-release
