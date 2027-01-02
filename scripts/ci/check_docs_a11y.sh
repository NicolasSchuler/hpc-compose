#!/usr/bin/env bash
# Serve target/mdbook on an ephemeral loopback port and run agent-asset + pa11y-ci checks.
set -euo pipefail

site_dir="${1:-target/mdbook}"
pa11y_config="${2:-target/pa11y-ci.json}"

tmp_dir="$(mktemp -d)"
port_file="${tmp_dir}/port.txt"
server_log="${tmp_dir}/http.log"
server_pid=""

cleanup() {
  if [ -n "${server_pid}" ]; then
    kill "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  rm -rf "${tmp_dir}"
}
trap cleanup EXIT

python3 scripts/serve_docs.py \
  --directory "${site_dir}" \
  --host 127.0.0.1 \
  --port 0 \
  --port-file "${port_file}" \
  >"${server_log}" 2>&1 &
server_pid=$!

for _ in $(seq 1 50); do
  if [ -s "${port_file}" ]; then
    break
  fi
  if ! kill -0 "${server_pid}" 2>/dev/null; then
    cat "${server_log}" >&2 || true
    echo "docs HTTP server exited before reporting its listening port" >&2
    exit 1
  fi
  sleep 0.1
done

if [ ! -s "${port_file}" ]; then
  cat "${server_log}" >&2 || true
  echo "timed out waiting for docs HTTP server port file" >&2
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
  echo "docs HTTP server did not respond at ${base_url}/" >&2
  exit 1
fi

python3 scripts/gen_pa11y_urls.py \
  --build-dir "${site_dir}" \
  --output "${pa11y_config}" \
  --base-url "${base_url}"
python3 scripts/generate_agent_assets.py \
  --check \
  --site-dir "${site_dir}" \
  --base-url "${base_url}"
pa11y-ci --config "${pa11y_config}"
