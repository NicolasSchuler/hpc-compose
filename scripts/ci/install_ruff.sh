#!/usr/bin/env bash
# Install a digest-pinned ruff binary on Linux CI runners.
set -euo pipefail

: "${RUFF_VERSION:?RUFF_VERSION is required}"
: "${RUFF_SHA256:?RUFF_SHA256 is required}"
: "${RUNNER_TEMP:?RUNNER_TEMP is required}"
: "${GITHUB_PATH:?GITHUB_PATH is required}"

archive="${RUNNER_TEMP}/ruff-x86_64-unknown-linux-musl.tar.gz"
curl -fsSL -o "${archive}" \
  "https://github.com/astral-sh/ruff/releases/download/${RUFF_VERSION}/ruff-x86_64-unknown-linux-musl.tar.gz"
echo "${RUFF_SHA256}  ${archive}" | sha256sum --check --strict
tar -xzf "${archive}" -C "${RUNNER_TEMP}"
echo "${RUNNER_TEMP}/ruff-x86_64-unknown-linux-musl" >> "${GITHUB_PATH}"
