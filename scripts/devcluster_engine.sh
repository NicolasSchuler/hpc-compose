#!/usr/bin/env bash
# Container-engine detection and the cluster user, shared by the dev-cluster
# scripts. Source it: it probes nothing until devcluster_detect_engine is
# called, so `--help` paths stay engine-free.
#
#   devcluster_detect_engine   sets DEVCLUSTER_ENGINE (docker|podman) and the
#                              DEVCLUSTER_COMPOSE array (the compose command)
#   DEVCLUSTER_USER            the account jobs are submitted and run as
#   DEVCLUSTER_USER_EXEC       `exec` flags that run a command as that account
#
# Accepted setups, tried in this order:
#   1. the `docker compose` plugin
#   2. a standalone `docker-compose` (v2) next to the docker CLI
#   3. `podman compose`
# Set DEVCLUSTER_ENGINE=docker or DEVCLUSTER_ENGINE=podman beforehand to
# consider only that engine.

# The entrypoint creates this account on every node. `exec --user` sets HOME
# but not USER and LOGNAME, which a login session has and which job scripts
# commonly build paths from, so the flags add them.
# Read by the scripts that source this file.
# shellcheck disable=SC2034
DEVCLUSTER_USER=researcher
# shellcheck disable=SC2034
DEVCLUSTER_USER_EXEC=(--user "$DEVCLUSTER_USER" --env "USER=$DEVCLUSTER_USER" --env "LOGNAME=$DEVCLUSTER_USER")

devcluster_detect_engine() {
  local want="${DEVCLUSTER_ENGINE:-}"
  case "$want" in
    ""|docker|podman) ;;
    *)
      printf "devcluster: DEVCLUSTER_ENGINE must be 'docker' or 'podman', got '%s'\n" "$want" >&2
      return 1
      ;;
  esac

  if [[ "$want" != podman ]] && command -v docker >/dev/null 2>&1; then
    if docker compose version >/dev/null 2>&1; then
      DEVCLUSTER_ENGINE=docker
      DEVCLUSTER_COMPOSE=(docker compose)
      return 0
    fi
    if docker-compose version >/dev/null 2>&1; then
      DEVCLUSTER_ENGINE=docker
      DEVCLUSTER_COMPOSE=(docker-compose)
      return 0
    fi
  fi
  if [[ "$want" != docker ]] && podman compose version >/dev/null 2>&1; then
    DEVCLUSTER_ENGINE=podman
    # Read by the scripts that source this file.
    # shellcheck disable=SC2034
    DEVCLUSTER_COMPOSE=(podman compose)
    return 0
  fi

  printf "devcluster: need 'docker compose', 'docker-compose' or 'podman compose' on PATH (is the engine running?)\n" >&2
  return 1
}
