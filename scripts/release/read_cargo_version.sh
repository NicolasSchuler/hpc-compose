#!/usr/bin/env bash
# Print the [package].version string from a Cargo.toml manifest.
set -euo pipefail

manifest="${1:-Cargo.toml}"
version="$(awk '
  BEGIN { in_pkg = 0 }
  $0 == "[package]" { in_pkg = 1; next }
  /^\[/ && in_pkg { in_pkg = 0 }
  in_pkg && $1 == "version" {
    gsub(/"/, "", $3)
    print $3
    exit
  }
' "${manifest}")"

if [ -z "${version}" ]; then
  echo "failed to read [package].version from ${manifest}" >&2
  exit 1
fi

printf '%s\n' "${version}"
