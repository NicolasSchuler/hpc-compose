#!/usr/bin/env bash
# Smoke-test packaged Linux .deb and .rpm assets for binary execution and manpages.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"
: "${MATRIX_TARGET:?MATRIX_TARGET is required}"

require_manpage() {
  local root="$1"
  local page="$2"
  local rel="usr/share/man/man1/${page}"

  for suffix in "" ".gz" ".xz" ".bz2" ".zst"; do
    if [ -f "${root}/${rel}${suffix}" ]; then
      return 0
    fi
  done

  echo "missing manpage ${rel} under ${root}" >&2
  find "${root}/usr/share/man/man1" -maxdepth 1 -type f -print | sort >&2 || true
  return 1
}

require_rpm_entry() {
  local contents="$1"
  local pattern="$2"

  if grep -Eq "${pattern}" "${contents}"; then
    return 0
  fi

  echo "missing rpm entry matching ${pattern}" >&2
  cat "${contents}" >&2
  return 1
}

deb_asset="dist/hpc-compose-${RELEASE_TAG}-${MATRIX_TARGET}.deb"
rpm_asset="dist/hpc-compose-${RELEASE_TAG}-${MATRIX_TARGET}.rpm"
smoke_dir="$(mktemp -d)"
trap 'rm -rf "${smoke_dir}"' EXIT
deb_root="${smoke_dir}/deb-root"

dpkg-deb --contents "${deb_asset}" >/dev/null
dpkg-deb --extract "${deb_asset}" "${deb_root}"
"${deb_root}/usr/bin/hpc-compose" --version >/dev/null
require_manpage "${deb_root}" "hpc-compose.1"
require_manpage "${deb_root}" "hpc-compose-up.1"

rpm_contents="${smoke_dir}/rpm-contents.txt"
rpm --query --list --package "${rpm_asset}" >"${rpm_contents}"
require_rpm_entry "${rpm_contents}" '^/usr/bin/hpc-compose$'
require_rpm_entry "${rpm_contents}" '^/usr/share/man/man1/hpc-compose\.1(\.(gz|xz|bz2|zst))?$'
require_rpm_entry "${rpm_contents}" '^/usr/share/man/man1/hpc-compose-up\.1(\.(gz|xz|bz2|zst))?$'
