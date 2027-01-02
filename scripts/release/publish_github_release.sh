#!/usr/bin/env bash
# Create or update the GitHub Release for RELEASE_TAG and upload packaged assets.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
: "${GH_TOKEN:?GH_TOKEN is required}"

tag="${RELEASE_TAG}"
gh api "repos/${GITHUB_REPOSITORY}/git/ref/tags/${tag}" >/dev/null

if gh release view "${tag}" --repo "${GITHUB_REPOSITORY}" >/dev/null 2>&1; then
  gh release edit "${tag}" --notes-file .tmp/release-notes.md --repo "${GITHUB_REPOSITORY}"
  gh release upload "${tag}" dist/* --clobber --repo "${GITHUB_REPOSITORY}"
else
  gh release create "${tag}" dist/* --notes-file .tmp/release-notes.md --repo "${GITHUB_REPOSITORY}"
fi
