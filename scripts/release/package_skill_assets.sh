#!/usr/bin/env bash
# Validate generated agent assets and package the version-matched skill tarball.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"

python3 scripts/generate_agent_assets.py --check
python3 scripts/package_skill.py --version "${RELEASE_TAG}" --output-dir dist
archive="hpc-compose-skill-${RELEASE_TAG}.tar.gz"
(cd dist && shasum -a 256 -c "${archive}.sha256")
tar -tzf "dist/${archive}" | grep -Fx 'hpc-compose/SKILL.md'
tar -tzf "dist/${archive}" | grep -Fx 'hpc-compose/VERSION'
