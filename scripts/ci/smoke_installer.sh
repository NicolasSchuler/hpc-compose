#!/usr/bin/env bash
# End-to-end smoke test of install.sh against a locally served release tarball.
set -euo pipefail

: "${MATRIX_TARGET:?MATRIX_TARGET is required}"

version="v0.0.0-test"
binary_name="hpc-compose"
target="${MATRIX_TARGET}"

install_root="$PWD/.tmp/install-root"
install_dir="${install_root}/bin"
bad_install_root="$PWD/.tmp/install-root-bad"
bad_install_dir="${bad_install_root}/bin"
readonly_root="$PWD/.tmp/install-root-readonly"
readonly_dir="${readonly_root}/bin"
stage_dir="$PWD/.tmp/install-stage"
dist_dir="$PWD/.tmp/install-dist"

log_dir="$(mktemp -d)"
port_file="${log_dir}/port.txt"
server_log="${log_dir}/http.log"
server_pid=""

cleanup() {
  if [ -n "${server_pid}" ]; then
    kill "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  if [ -d "${readonly_root}" ]; then
    chmod 0755 "${readonly_root}" 2>/dev/null || true
  fi
  rm -rf "${log_dir}"
}
trap cleanup EXIT

if [ -d "${readonly_root}" ]; then
  chmod 0755 "${readonly_root}" 2>/dev/null || true
fi
rm -rf "${install_root}" "${bad_install_root}" "${readonly_root}" "${stage_dir}" "${dist_dir}"
mkdir -p "${install_dir}" "${bad_install_dir}" "${stage_dir}/share/man" "${dist_dir}"

asset="${binary_name}-${version}-${target}.tar.gz"
cp "target/${target}/release/${binary_name}" "${stage_dir}/"
cp README.md "${stage_dir}/"
cp -R man/man1 "${stage_dir}/share/man/"
tar -C "${stage_dir}" -czf "${dist_dir}/${asset}" "${binary_name}" README.md share/man/man1

if command -v shasum >/dev/null 2>&1; then
  hash="$(shasum -a 256 "${dist_dir}/${asset}" | cut -d ' ' -f 1)"
else
  hash="$(sha256sum "${dist_dir}/${asset}" | cut -d ' ' -f 1)"
fi
printf '%s  dist/%s\n' "${hash}" "${asset}" > "${dist_dir}/${asset}.sha256"

python3 scripts/serve_docs.py \
  --directory "${dist_dir}" \
  --host 127.0.0.1 \
  --port 0 \
  --port-file "${port_file}" \
  >"${server_log}" 2>&1 &
server_pid=$!

for _ in $(seq 1 50); do
  if [ -s "${port_file}" ]; then
    break
  fi
  sleep 0.1
done
if [ ! -s "${port_file}" ]; then
  cat "${server_log}" >&2 || true
  echo "installer smoke HTTP server did not report a listening port" >&2
  exit 1
fi
IFS= read -r port < "${port_file}"
base_url="http://127.0.0.1:${port}"

ready=0
for _ in $(seq 1 30); do
  if curl -fsS "${base_url}/" >/dev/null; then
    ready=1
    break
  fi
  sleep 0.5
done
if [ "${ready}" -ne 1 ]; then
  cat "${server_log}" >&2 || true
  echo "installer smoke HTTP server did not respond at ${base_url}/" >&2
  exit 1
fi

if HPC_COMPOSE_BASE_URL="${base_url}" sh install.sh >"${log_dir}/install-missing.out" 2>"${log_dir}/install-missing.err"; then
  echo "expected missing-version install to fail" >&2
  exit 1
fi
grep -q "HPC_COMPOSE_VERSION is required when HPC_COMPOSE_BASE_URL is set" "${log_dir}/install-missing.err"

HPC_COMPOSE_BASE_URL="${base_url}" \
  HPC_COMPOSE_VERSION="${version}" \
  HPC_COMPOSE_INSTALL_DIR="${install_dir}" \
  sh install.sh
"${install_dir}/${binary_name}" --help >/dev/null
test -f "${install_root}/share/man/man1/hpc-compose.1"
test -f "${install_root}/share/man/man1/hpc-compose-up.1"

mkdir -p "${readonly_dir}"
chmod 0555 "${readonly_root}"
chmod 0755 "${readonly_dir}"
HPC_COMPOSE_BASE_URL="${base_url}" \
  HPC_COMPOSE_VERSION="${version}" \
  HPC_COMPOSE_INSTALL_DIR="${readonly_dir}" \
  sh install.sh >"${log_dir}/install-readonly.out" 2>"${log_dir}/install-readonly.err"
"${readonly_dir}/${binary_name}" --help >/dev/null
grep -q "skipping manpage installation" "${log_dir}/install-readonly.err"
test ! -e "${readonly_root}/share/man/man1/hpc-compose.1"

printf '0000000000000000000000000000000000000000000000000000000000000000  %s\n' "${asset}" > "${dist_dir}/${asset}.sha256"
if HPC_COMPOSE_BASE_URL="${base_url}" \
  HPC_COMPOSE_VERSION="${version}" \
  HPC_COMPOSE_INSTALL_DIR="${bad_install_dir}" \
  sh install.sh >"${log_dir}/install-bad.out" 2>"${log_dir}/install-bad.err"; then
  echo "expected checksum verification failure" >&2
  exit 1
fi
grep -q "checksum verification failed" "${log_dir}/install-bad.err"
