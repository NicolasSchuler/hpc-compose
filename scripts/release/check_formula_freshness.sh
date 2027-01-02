#!/usr/bin/env bash
# Refuse stale or rollback Homebrew formula metadata refreshes against latest published release.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
: "${GH_TOKEN:?GH_TOKEN is required}"

latest_release_tag="$(gh api "repos/${GITHUB_REPOSITORY}/releases/latest" --jq '.tag_name')"
IFS= read -r marker_tag < .github/latest-published-release
if [ "${RELEASE_TAG}" != "${latest_release_tag}" ]; then
  echo "formula refresh for ${RELEASE_TAG} was superseded by latest published release ${latest_release_tag}" >&2
  exit 1
fi

newest_tag="$(printf '%s\n' "${marker_tag}" "${RELEASE_TAG}" | sort -V | tail -n 1)"
if [ "${newest_tag}" != "${RELEASE_TAG}" ]; then
  echo "refusing to roll back published release metadata from ${marker_tag} to ${RELEASE_TAG}" >&2
  exit 1
fi
