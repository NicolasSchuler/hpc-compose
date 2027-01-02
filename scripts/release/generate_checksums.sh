#!/usr/bin/env bash
# Generate the sorted aggregate dist/SHA256SUMS manifest for packaged release assets.
set -euo pipefail

dist_dir="${1:-dist}"

assets=()
while IFS= read -r -d '' file; do
  assets+=("${file#"${dist_dir}/"}")
done < <(find "${dist_dir}" -maxdepth 1 -type f ! -name '*.sha256' ! -name 'SHA256SUMS' -print0 | sort -z)

: > "${dist_dir}/SHA256SUMS"
for asset in "${assets[@]}"; do
  hash="$(shasum -a 256 "${dist_dir}/${asset}" | cut -d ' ' -f 1)"
  printf '%s  %s\n' "${hash}" "${asset}" >> "${dist_dir}/SHA256SUMS"
done
