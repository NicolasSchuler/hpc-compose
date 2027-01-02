#!/usr/bin/env bash
# Install digest-pinned betterleaks and scan the relevant Git revision range.
set -euo pipefail

: "${BETTERLEAKS_VERSION:?BETTERLEAKS_VERSION is required}"
: "${BETTERLEAKS_SHA256:?BETTERLEAKS_SHA256 is required}"
: "${RUNNER_TEMP:?RUNNER_TEMP is required}"

EVENT_NAME="${EVENT_NAME:-}"
BASE_SHA="${BASE_SHA:-}"
HEAD_SHA="${HEAD_SHA:-}"
BEFORE_SHA="${BEFORE_SHA:-}"
CURRENT_SHA="${CURRENT_SHA:-}"

archive="${RUNNER_TEMP}/betterleaks.tar.gz"
curl -fsSL -o "${archive}" \
  "https://github.com/betterleaks/betterleaks/releases/download/v${BETTERLEAKS_VERSION}/betterleaks_${BETTERLEAKS_VERSION}_linux_x64.tar.gz"
echo "${BETTERLEAKS_SHA256}  ${archive}" | sha256sum -c -
tar -xzf "${archive}" -C "${RUNNER_TEMP}" betterleaks

config_args=()
if [ -f .betterleaks.toml ]; then
  config_args=(--config .betterleaks.toml)
fi

if [ "${EVENT_NAME}" = "pull_request" ] && [ -n "${BASE_SHA}" ] && [ -n "${HEAD_SHA}" ] \
  && git cat-file -e "${BASE_SHA}^{commit}" 2>/dev/null \
  && git cat-file -e "${HEAD_SHA}^{commit}" 2>/dev/null; then
  rev="${BASE_SHA}..${HEAD_SHA}"
elif [ "${EVENT_NAME}" = "push" ] && [ -n "${BEFORE_SHA}" ] \
  && [ "${BEFORE_SHA}" != "0000000000000000000000000000000000000000" ] \
  && git cat-file -e "${BEFORE_SHA}^{commit}" 2>/dev/null \
  && git cat-file -e "${CURRENT_SHA}^{commit}" 2>/dev/null; then
  rev="${BEFORE_SHA}..${CURRENT_SHA}"
elif git rev-parse --verify HEAD~1 >/dev/null 2>&1; then
  rev="HEAD~1..HEAD"
else
  rev="HEAD"
fi

"${RUNNER_TEMP}/betterleaks" git . --revision "${rev}" "${config_args[@]}" --no-banner --redact
