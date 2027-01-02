#!/usr/bin/env bash
# Install a digest-pinned shellcheck binary on Linux CI runners.
set -euo pipefail

: "${SHELLCHECK_VERSION:?SHELLCHECK_VERSION is required}"
: "${SHELLCHECK_SHA256:?SHELLCHECK_SHA256 is required}"
: "${GITHUB_PATH:?GITHUB_PATH is required}"

work_dir="${RUNNER_TEMP:-/tmp}"
archive="${work_dir}/shellcheck.tar.xz"
curl -fsSL \
  "https://github.com/koalaman/shellcheck/releases/download/v${SHELLCHECK_VERSION}/shellcheck-v${SHELLCHECK_VERSION}.linux.x86_64.tar.xz" \
  -o "${archive}"
echo "${SHELLCHECK_SHA256}  ${archive}" | sha256sum --check --strict
tar -xJf "${archive}" -C "${work_dir}"
echo "${work_dir}/shellcheck-v${SHELLCHECK_VERSION}" >> "${GITHUB_PATH}"
