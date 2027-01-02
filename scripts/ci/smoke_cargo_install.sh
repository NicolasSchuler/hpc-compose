#!/usr/bin/env bash
# Verify the default `cargo install` binary surface excludes feature-gated helper binaries.
set -euo pipefail

install_root="$PWD/.tmp/cargo-install"
rm -rf "${install_root}"
# `--debug` checks the same autobins/feature-gated binary surface without
# spending extra minutes on a redundant thin-LTO release link.
cargo install --debug --path . --locked --offline --root "${install_root}"
test -x "${install_root}/bin/hpc-compose"
test ! -e "${install_root}/bin/gen-manpages"
