#!/usr/bin/env bash
# Smoke-test an installed Homebrew hpc-compose formula and its manpage.
set -euo pipefail

hpc-compose --version >/dev/null
brew test hpc-compose
prefix="$(brew --prefix hpc-compose)"
test -f "${prefix}/share/man/man1/hpc-compose.1"
