#!/usr/bin/env bash
# Build Linux .deb and .rpm packages and their SHA-256 sidecars from the dist binary.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"
: "${MATRIX_TARGET:?MATRIX_TARGET is required}"
: "${MATRIX_BINARY_NAME:?MATRIX_BINARY_NAME is required}"

version="${RELEASE_TAG#v}"
target_dir="target/${MATRIX_TARGET}/dist"
mkdir -p dist target/release "target/${MATRIX_TARGET}/release"
cp "${target_dir}/${MATRIX_BINARY_NAME}" target/release/hpc-compose
cp "${target_dir}/${MATRIX_BINARY_NAME}" "target/${MATRIX_TARGET}/release/${MATRIX_BINARY_NAME}"

deb_suffix="$(dpkg --print-architecture)"
case "${MATRIX_TARGET}" in
  x86_64-unknown-linux-musl)
    rpm_arch="x86_64"
    ;;
  aarch64-unknown-linux-musl)
    rpm_arch="aarch64"
    ;;
  *)
    echo "unsupported linux packaging target: ${MATRIX_TARGET}" >&2
    exit 1
    ;;
esac

cargo deb --no-build --no-strip --target "${MATRIX_TARGET}"
deb_src="target/${MATRIX_TARGET}/debian/hpc-compose_${version}-1_${deb_suffix}.deb"
deb_asset="hpc-compose-${RELEASE_TAG}-${MATRIX_TARGET}.deb"
cp "${deb_src}" "dist/${deb_asset}"
deb_hash="$(shasum -a 256 "dist/${deb_asset}" | cut -d ' ' -f 1)"
printf '%s  %s\n' "${deb_hash}" "${deb_asset}" > "dist/${deb_asset}.sha256"

cargo generate-rpm --target "${MATRIX_TARGET}" --payload-compress gzip
rpm_src="target/${MATRIX_TARGET}/generate-rpm/hpc-compose-${version}-1.${rpm_arch}.rpm"
rpm_asset="hpc-compose-${RELEASE_TAG}-${MATRIX_TARGET}.rpm"
cp "${rpm_src}" "dist/${rpm_asset}"
rpm_hash="$(shasum -a 256 "dist/${rpm_asset}" | cut -d ' ' -f 1)"
printf '%s  %s\n' "${rpm_hash}" "${rpm_asset}" > "dist/${rpm_asset}.sha256"
