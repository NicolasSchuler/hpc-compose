#!/usr/bin/env bash
# Check internal and external links across markdown docs and the built mdBook site.
set -euo pipefail

shopt -s globstar nullglob

lychee \
  --no-progress \
  --include-fragments \
  --fallback-extensions md \
  --exclude '^https://github\.com/NicolasSchuler/hpc-compose/edit/main/' \
  --exclude '^https://nicolasschuler\.github\.io/hpc-compose/(raw/|llms-ctx(-full)?\.txt$|agent-command-policy(-v[0-9.]+)?\.json$|schema/)' \
  --exclude '^https://nicolasschuler\.github\.io/hpc-compose/[^#]+\.html#' \
  --exclude-path 'target/mdbook/404\.html$' \
  README.md \
  AGENTS.md \
  ARCHITECTURE.md \
  CHANGELOG.md \
  CONTRIBUTING.md \
  GOVERNANCE.md \
  SECURITY.md \
  CODE_OF_CONDUCT.md \
  llms.txt \
  dev-cluster/README.md \
  artifact/*.md \
  companions/README.md \
  .github/copilot-instructions.md \
  docs/brand/README.md \
  docs/plans/2026-07-feature-brainstorm.md \
  .agents/reviews/**/*.md \
  docs/src/**/*.md \
  examples/**/*.md \
  skills/hpc-compose/**/*.md \
  target/mdbook/**/*.html
