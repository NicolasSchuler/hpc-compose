#!/usr/bin/env bash
# Verify generated site/agent/skill assets, run Python unit tests, and build mdBook.
set -euo pipefail

python3 scripts/generate_site_guides.py --check
python3 scripts/generate_agent_assets.py --check
python3 scripts/package_skill.py --check
python3 -m unittest discover -s scripts/tests -v
python3 -m unittest discover -s skills/hpc-compose/tests -v
mdbook build docs
python3 scripts/generate_agent_assets.py --site-dir target/mdbook
python3 scripts/generate_agent_assets.py --check --site-dir target/mdbook

if [ -n "${GITHUB_OUTPUT:-}" ]; then
  if command -v sha256sum >/dev/null 2>&1; then
    index_sha="$(sha256sum target/mdbook/index.html | cut -d' ' -f1)"
  else
    index_sha="$(shasum -a 256 target/mdbook/index.html | cut -d' ' -f1)"
  fi
  echo "index_sha256=${index_sha}" >> "${GITHUB_OUTPUT}"
fi
