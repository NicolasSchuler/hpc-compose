#!/usr/bin/env bash
# Run the Rust test suite on Linux from any host, inside the toolchain image the
# dev-cluster build uses. A macOS test run cannot see Linux-specific behaviour:
# the `--local` launch path is compiled out there, and filesystem facts such as
# directory sizes differ.
#
#   scripts/test_linux.sh                                    whole suite
#   scripts/test_linux.sh --test cli_runtime submit_local    cargo test arguments
#
# Needs docker or podman (DEVCLUSTER_ENGINE=docker|podman picks one). Build
# output goes to target/linux-container, apart from the host's artifacts.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

engine="${DEVCLUSTER_ENGINE:-}"
if [[ -z "$engine" ]]; then
  if command -v docker >/dev/null 2>&1; then
    engine=docker
  elif command -v podman >/dev/null 2>&1; then
    engine=podman
  else
    echo "test_linux: need docker or podman on PATH" >&2
    exit 1
  fi
fi

# One pin to refresh: the toolchain image is read from the dev-cluster build.
image="$(awk '$1 == "FROM" && $2 ~ /^rust:/ { print $2; exit }' "$repo_root/dev-cluster/Dockerfile")"
[[ -n "$image" ]] || { echo "test_linux: no rust image found in dev-cluster/Dockerfile" >&2; exit 1; }

# The tests run as an unprivileged user with the caller's uid, as in CI: root
# would bypass the permission checks several tests rely on, and would leave
# root-owned build output in the checkout on a Linux host.
# shellcheck disable=SC2016 # expanded by the container's shell, not here
inner='
set -euo pipefail
apt-get update -qq
apt-get install -y -qq --no-install-recommends git procps python3 curl rsync openssh-client tmux >/dev/null
# CI runs on Ubuntu, whose /etc/profile leaves PATH alone. Debian resets it
# there, which hides the fake tools the tests put on PATH from every service
# started through a login shell (`sh -lc`).
sed -i "s/^\( *\)PATH=.*/\1:/" /etc/profile
getent group "$HOST_GID" >/dev/null || groupadd -g "$HOST_GID" tester
getent passwd "$HOST_UID" >/dev/null || useradd -m -u "$HOST_UID" -g "$HOST_GID" tester
user="$(getent passwd "$HOST_UID" | cut -d: -f1)"
home="$(getent passwd "$HOST_UID" | cut -d: -f6)"
mkdir -p "$home" "$CARGO_TARGET_DIR" && chown "$HOST_UID:$HOST_GID" "$home" "$CARGO_TARGET_DIR"
# The toolchain image has no Node.js, which the browser-parity tests of the
# HTML report run the page script in. They are skipped here instead of
# failing the suite; CI runs them.
skip_node_env=()
if ! command -v node >/dev/null 2>&1; then
  echo "test_linux: no Node.js in this image, so the browser-parity tests of the HTML report are skipped (HPC_COMPOSE_SKIP_NODE_TESTS=1)" >&2
  skip_node_env=(HPC_COMPOSE_SKIP_NODE_TESTS=1)
fi
exec runuser -u "$user" -- env HOME="$home" PATH="$PATH" \
  CARGO_HOME="$CARGO_TARGET_DIR/cargo-home" \
  ${skip_node_env[@]+"${skip_node_env[@]}"} \
  sh -c "git config --global --add safe.directory /src && exec cargo test --locked \"\$@\"" _ "$@"
'

# Created here, by the caller: the container's root would otherwise create a
# missing target/ on the way and leave it root-owned on a Linux host.
mkdir -p "$repo_root/target/linux-container"

# --init: detached `--local` supervisors outlive the command that started
# them; without an init process they would stay behind as zombies that still
# look alive to the tests.
exec "$engine" run --rm --init \
  -v "$repo_root":/src -w /src \
  -e CARGO_TARGET_DIR=/src/target/linux-container \
  -e HOST_UID="$(id -u)" -e HOST_GID="$(id -g)" \
  "$image" bash -c "$inner" _ "$@"
