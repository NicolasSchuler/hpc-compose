#!/usr/bin/env bash
# Install a digest-pinned actionlint binary on Linux CI runners.
set -euo pipefail

: "${ACTIONLINT_VERSION:?ACTIONLINT_VERSION is required}"
: "${ACTIONLINT_SHA256:?ACTIONLINT_SHA256 is required}"
: "${RUNNER_TEMP:?RUNNER_TEMP is required}"

archive="${RUNNER_TEMP}/actionlint_${ACTIONLINT_VERSION}_linux_amd64.tar.gz"
curl -fsSL -o "${archive}" \
  "https://github.com/rhysd/actionlint/releases/download/v${ACTIONLINT_VERSION}/actionlint_${ACTIONLINT_VERSION}_linux_amd64.tar.gz"
echo "${ACTIONLINT_SHA256}  ${archive}" | sha256sum -c -
tar -xzf "${archive}" -C "${RUNNER_TEMP}" actionlint
sudo install -m 0755 "${RUNNER_TEMP}/actionlint" /usr/local/bin/actionlint
