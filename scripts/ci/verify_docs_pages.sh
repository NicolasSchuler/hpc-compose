#!/usr/bin/env bash
# Verify the live GitHub Pages deployment matches the checked mdBook homepage, icons, and agent files.
set -euo pipefail

: "${PAGES_URL:?PAGES_URL is required}"
: "${INDEX_SHA256:?INDEX_SHA256 is required}"

check_icons() {
  local file
  for file in favicon.svg favicon.png brand/batch.svg; do
    curl -fsSL --max-time 20 "${PAGES_URL%/}/${file}" | cmp "docs/src/${file}" - || return 1
  done
}

tmp_dir="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/docs-pages-verify.XXXXXX")"
trap 'rm -rf "${tmp_dir}"' EXIT
index="${tmp_dir}/index.html"

# A new Pages deployment can briefly serve the previous revision.
for delay in 0 15 45; do
  sleep "${delay}"
  if curl -fsSL --max-time 20 "${PAGES_URL%/}/" -o "${index}" &&
    printf '%s  %s\n' "${INDEX_SHA256}" "${index}" | sha256sum --check &&
    check_icons &&
    python3 scripts/generate_agent_assets.py --check --base-url "${PAGES_URL}"; then
    exit 0
  fi
done

echo "::error::Public documentation still differs from the verified build."
exit 1
