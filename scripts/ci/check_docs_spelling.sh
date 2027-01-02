#!/usr/bin/env bash
# Run typos spell-checking across documentation, guides, examples, and agent assets.
set -euo pipefail

typos \
  docs/src \
  docs/brand \
  docs/plans/2026-07-feature-brainstorm.md \
  examples \
  dev-cluster/README.md \
  artifact/*.md \
  companions/README.md \
  .github/copilot-instructions.md \
  skills/hpc-compose \
  .agents/reviews \
  llms.txt \
  README.md \
  AGENTS.md \
  ARCHITECTURE.md \
  CHANGELOG.md \
  CONTRIBUTING.md \
  GOVERNANCE.md \
  SECURITY.md \
  CODE_OF_CONDUCT.md
