#!/usr/bin/env bash
# Thin lifecycle wrapper for the local Slurm dev cluster (a login node and two
# compute nodes). Drives `docker compose`, a standalone `docker-compose`, or
# `podman compose` and the in-container hpc-compose so you don't have to
# memorize the build + exec dance.
#
#   scripts/devcluster.sh up [--project DIR]   build + start, wait until ready
#   scripts/devcluster.sh run SPEC [ARGS...]   hpc-compose up -f SPEC on the login node
#   scripts/devcluster.sh exec [--node NODE] [--root] CMD [ARGS...]
#                                              run a command on login (default), node1 or node2
#   scripts/devcluster.sh sinfo                show node/partition state
#   scripts/devcluster.sh simgpu {all|default} toggle 2-node simulated GPUs
#   scripts/devcluster.sh logs                 follow the daemon logs of all nodes
#   scripts/devcluster.sh down                 stop + remove the cluster and its volumes
#
# Commands run as the cluster user `researcher`, an ordinary account as on a
# real cluster; `exec --root` is for administering a node.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
compose_file="$repo_root/dev-cluster/compose.yaml"
# The login node's container. The compute nodes append their node name.
container="hpc-compose-devcluster"

die() { printf 'devcluster: %s\n' "$*" >&2; exit 1; }

usage() {
  sed -n '2,17p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

cmd="${1:-}"
if [[ $# -gt 0 ]]; then
  shift
fi

case "$cmd" in
  ""|-h|--help|help)
    usage
    exit 0
    ;;
esac

# Pick a compose provider and matching engine CLI. Sourced only after the help
# case above, so `--help` never probes an engine.
# shellcheck source=scripts/devcluster_engine.sh
source "$repo_root/scripts/devcluster_engine.sh"
devcluster_detect_engine || exit 1
compose=("${DEVCLUSTER_COMPOSE[@]}")
engine="$DEVCLUSTER_ENGINE"

# engine_exec USER NODE CMD [ARGS...]: run a command on login, node1 or node2,
# as the cluster user or as root.
engine_exec() {
  local user="$1" node="$2" target="$container"
  shift 2
  [[ "$node" == "login" ]] || target="$container-$node"
  local -a exec_flags=(--user root)
  if [[ "$user" == "$DEVCLUSTER_USER" ]]; then
    exec_flags=("${DEVCLUSTER_USER_EXEC[@]}")
  fi
  if [[ -t 0 && -t 1 ]]; then
    exec_flags+=(-it)
  fi
  "$engine" exec "${exec_flags[@]}" "$target" "$@"
}

# Blocks until the scheduler answers and every compute node has registered and
# accepts work. The Slurm daemons start after the containers do, so without
# this a caller that submits right after `up` can race the boot.
wait_until_ready() {
  local timeout="${DEVCLUSTER_READY_TIMEOUT:-120}"
  local deadline=$(( $(date +%s) + timeout ))
  local states=""
  while (( $(date +%s) < deadline )); do
    states="$("$engine" exec "$container" sinfo -h -N -o '%T' 2>/dev/null || true)"
    if [[ -n "$states" ]] && ! grep -Evq '^(idle|mixed|allocated|completing)$' <<<"$states"; then
      return 0
    fi
    sleep 1
  done
  printf 'devcluster: node states after %ss: %s\n' "$timeout" \
    "$(tr '\n' ' ' <<<"${states:-scheduler not answering}")" >&2
  return 1
}

# hpc-compose keeps job state under <project>/.hpc-compose and jobs start in
# the project directory, so the cluster user has to be able to write it. Tried
# for real: a bind mount's ownership bits do not tell on every engine.
cluster_user_can_write_workspace() {
  # $probe belongs to the shell on the node.
  # shellcheck disable=SC2016
  "$engine" exec "${DEVCLUSTER_USER_EXEC[@]}" "$container" \
    sh -c 'probe="$(mktemp /workspace/.devcluster-write-probe.XXXXXX)" && rm -f "$probe"' \
    >/dev/null 2>&1
}

case "$cmd" in
  up)
    project="$repo_root"
    if [[ "${1:-}" == "--project" ]]; then
      [[ -n "${2:-}" ]] || die "--project needs a directory"
      project="$(cd "$2" && pwd)"
      shift 2
    fi
    # DEVCLUSTER_SKIP_BUILD=1 reuses an existing hpc-compose-devcluster image
    # instead of rebuilding it — used by CI, which prebuilds the image with a
    # cached cargo layer before booting (see scripts/devcluster_e2e.sh).
    # Verify or build the replacement image BEFORE removing any legacy
    # single-node container so a failed build never destroys an existing cluster.
    if [[ "${DEVCLUSTER_SKIP_BUILD:-0}" == "1" ]]; then
      # Fail fast: without --build, compose would silently fall back to a slow,
      # uncached build if the prebuilt image never loaded — defeating the point.
      if ! "$engine" image inspect hpc-compose-devcluster:latest >/dev/null 2>&1; then
        die "DEVCLUSTER_SKIP_BUILD=1 but image hpc-compose-devcluster:latest is absent; build it first"
      fi
    else
      HPC_COMPOSE_PROJECT_DIR="$project" "${compose[@]}" -f "$compose_file" build
    fi
    # The former one-node layout ran its only service under the login node's
    # container name. Remove such a leftover only once the new image is ready,
    # or creating the login node fails with a name conflict.
    legacy_service="$("$engine" inspect -f '{{ index .Config.Labels "com.docker.compose.service" }}' "$container" 2>/dev/null || true)"
    if [[ "$legacy_service" == "devcluster" ]]; then
      "$engine" rm -f "$container" >/dev/null
    fi
    HPC_COMPOSE_PROJECT_DIR="$project" "${compose[@]}" -f "$compose_file" up -d --no-build "$@"
    wait_until_ready || die "cluster did not become ready (check: scripts/devcluster.sh logs)"
    user_uid="$("$engine" exec "$container" id -u "$DEVCLUSTER_USER" 2>/dev/null || true)"
    if ! cluster_user_can_write_workspace; then
      die "cluster user $DEVCLUSTER_USER (uid ${user_uid:-unknown}) cannot write $project, mounted at /workspace. Run 'scripts/devcluster.sh down', then 'up' again with DEVCLUSTER_USER_UID set to the uid that owns the directory inside the containers. A rootless engine shows that owner as root, which the cluster user cannot be: use a rootful engine"
    fi
    printf 'devcluster: ready; mounted %s at /workspace, writable by %s (uid %s)\n' \
      "$project" "$DEVCLUSTER_USER" "$user_uid"
    ;;
  down)
    # The cluster is disposable: its volumes (shared cache and home
    # directories) go with it, so the next `up` starts from a clean state.
    "${compose[@]}" -f "$compose_file" down --volumes --remove-orphans "$@"
    ;;
  run)
    spec="${1:-}"
    [[ -n "$spec" ]] || die "usage: devcluster.sh run SPEC [ARGS...]"
    shift
    engine_exec "$DEVCLUSTER_USER" login hpc-compose up -f "$spec" "$@"
    ;;
  exec)
    node="login"
    user="$DEVCLUSTER_USER"
    while [[ "${1:-}" == --* ]]; do
      case "$1" in
        --node)
          [[ -n "${2:-}" ]] || die "--node needs login, node1 or node2"
          node="$2"
          shift 2
          ;;
        --root)
          user="root"
          shift
          ;;
        --)
          shift
          break
          ;;
        *) die "unknown exec option '$1' (use --node NODE or --root)" ;;
      esac
    done
    case "$node" in
      login|node1|node2) ;;
      *) die "unknown node '$node' (use login, node1 or node2)" ;;
    esac
    [[ $# -gt 0 ]] || die "usage: devcluster.sh exec [--node NODE] [--root] CMD [ARGS...]"
    engine_exec "$user" "$node" "$@"
    ;;
  sinfo)
    engine_exec "$DEVCLUSTER_USER" login sinfo "$@"
    ;;
  simgpu)
    mode="${1:-}"
    case "$mode" in
      all|default) ;;
      *) die "usage: devcluster.sh simgpu {all|default}" ;;
    esac
    for node in login node1 node2; do
      if [[ "$mode" == "all" ]]; then
        engine_exec root "$node" bash -euo pipefail -c '
          sed -i \
            -e "s|^NodeName=node1 .*|NodeName=node1 CPUs=4 RealMemory=2048 Feature=cpu,simgpu Gres=gpu:simgpu:2 State=UNKNOWN|" \
            -e "s|^PartitionName=gpu Nodes=node2 |PartitionName=gpu Nodes=node[1-2] |" \
            /etc/slurm/slurm.conf
          if ! grep -q "^NodeName=node1 " /etc/slurm/gres.conf; then
            printf "NodeName=node1 Name=gpu Type=simgpu File=/var/lib/simgpu/dev/simgpu[0-1]\n" >> /etc/slurm/gres.conf
          fi
        '
      else
        engine_exec root "$node" bash -euo pipefail -c '
          sed -i \
            -e "s|^NodeName=node1 .*|NodeName=node1 CPUs=4 RealMemory=2048 Feature=cpu State=UNKNOWN|" \
            -e "s|^PartitionName=gpu Nodes=node\[1-2\] |PartitionName=gpu Nodes=node2 |" \
            /etc/slurm/slurm.conf
          sed -i "/^NodeName=node1 /d" /etc/slurm/gres.conf
        '
      fi
    done
    if [[ "$mode" == "all" ]]; then
      engine_exec root node1 bash -euo pipefail -c '
        install -d -m 0755 /var/lib/simgpu/dev
        ln -sfn /dev/null /var/lib/simgpu/dev/simgpu0
        ln -sfn /dev/null /var/lib/simgpu/dev/simgpu1
        install -d -m 1777 /run/simgpu/claims
        ln -sf /usr/local/libexec/simgpu/nvidia-smi /usr/local/bin/nvidia-smi
      '
    else
      engine_exec root node1 bash -euo pipefail -c '
        rm -f /usr/local/bin/nvidia-smi
        rm -rf /var/lib/simgpu/dev /run/simgpu
      '
    fi
    # $(seq 1 40) belongs to the shell inside the container.
    # shellcheck disable=SC2016
    engine_exec root login bash -euo pipefail -c '
      pkill -TERM -x slurmctld 2>/dev/null || true
      for _ in $(seq 1 40); do pgrep -x slurmctld >/dev/null 2>&1 || break; sleep 0.25; done
      slurmctld
    '
    for node in node1 node2; do
      # shellcheck disable=SC2016
      engine_exec root "$node" bash -euo pipefail -c '
        pkill -TERM -x slurmd 2>/dev/null || true
        for _ in $(seq 1 40); do pgrep -x slurmd >/dev/null 2>&1 || break; sleep 0.25; done
        slurmd
      '
    done
    # Wait for slurmctld to answer and both compute nodes to register before
    # resuming them; running `scontrol update` once right after daemon restart
    # can race controller startup or slurmd registration.
    # shellcheck disable=SC2016
    engine_exec root login bash -euo pipefail -c '
      for _ in $(seq 1 40); do
        states="$(sinfo -h -N -o "%T" 2>/dev/null || true)"
        if scontrol ping >/dev/null 2>&1 \
          && [[ "$(printf "%s\n" "$states" | grep -c . || true)" -ge 2 ]] \
          && ! grep -qF "*" <<<"$states"; then
          break
        fi
        sleep 0.25
      done
      for _ in $(seq 1 20); do
        if scontrol update NodeName="node[1-2]" State=RESUME >/dev/null 2>&1; then
          break
        fi
        sleep 0.25
      done
    ' || true
    wait_until_ready || die "cluster did not become ready after simgpu $mode"
    printf 'devcluster: simgpu topology set to %s\n' "$mode"
    ;;
  logs)
    "${compose[@]}" -f "$compose_file" logs -f
    ;;
  *)
    die "unknown command '$cmd' (try: up, run, exec, sinfo, simgpu, logs, down)"
    ;;
esac
