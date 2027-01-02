#!/usr/bin/env bash
# Prepare tag annotation notes and sorted asset list for scripts/render_release_notes.py.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"

mkdir -p .tmp
git tag -l --format='%(contents)' "${RELEASE_TAG}" > .tmp/tag-release-notes.txt
if [ ! -s .tmp/tag-release-notes.txt ]; then
  printf '%s\n' "See the tagged commit history for the user-visible changes in this release." \
    > .tmp/tag-release-notes.txt
fi

find dist -maxdepth 1 -type f -exec basename {} \; | sort > .tmp/release-assets.txt
