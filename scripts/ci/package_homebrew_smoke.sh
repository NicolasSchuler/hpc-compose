#!/usr/bin/env bash
# Package a checkout tarball into a synthetic local Homebrew tap for formula smoke testing.
set -euo pipefail

: "${MATRIX_TARGET:?MATRIX_TARGET is required}"
: "${GITHUB_ENV:?GITHUB_ENV is required}"

target="${MATRIX_TARGET}"
version="$(scripts/release/read_cargo_version.sh Cargo.toml)"

asset_dir="$PWD/.tmp/homebrew-dist"
stage_dir="$PWD/.tmp/homebrew-stage"
# This builds a synthetic local tap to validate the formula content
# (installing from a file:// URL), since the release asset is not yet
# published at PR time. The documented public command
# `brew install NicolasSchuler/tap/hpc-compose` resolves the
# `NicolasSchuler/homebrew-tap` repository and should be verified
# manually on a clean macOS box after each release.
tap_name="hpc-compose/local"
formula_name="hpc-compose"
asset_path="${asset_dir}/hpc-compose-v${version}-${target}.tar.gz"

rm -rf "${asset_dir}" "${stage_dir}"
mkdir -p "${asset_dir}" "${stage_dir}/share/man"

cp "target/${target}/release/hpc-compose" "${stage_dir}/"
cp README.md "${stage_dir}/"
cp -R man/man1 "${stage_dir}/share/man/"
tar -C "${stage_dir}" -czf "${asset_path}" hpc-compose README.md share/man/man1

sha="$(shasum -a 256 "${asset_path}" | cut -d ' ' -f 1)"
brew tap-new --no-git "${tap_name}"
formula_path="$(brew --repo "${tap_name}")/Formula/${formula_name}.rb"
cp Formula/hpc-compose.rb "${formula_path}"
perl -0pi -e 's#url "[^"]+"#url "file://'"${asset_path}"'"#g; s/sha256 "[^"]+"/sha256 "'"${sha}"'"/g' "${formula_path}"

printf 'HPC_COMPOSE_HOMEBREW_FORMULA=%s/%s\n' "${tap_name}" "${formula_name}" >> "${GITHUB_ENV}"
