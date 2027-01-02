#!/usr/bin/env bash
# Shared logging, container execution, binary resolution, Slurm polling, and
# SSH helpers for the dev-cluster and remote-GPU shell harnesses.
#
# Source this file; it probes no container engine until devcluster_init_engine
# is called, so help paths and non-container harnesses (e.g. remote_gpu_e2e.sh)
# stay engine-free. Compatible with macOS /bin/bash (Bash 3.2) under
# `set -euo pipefail`.

_devcluster_lib_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/devcluster_engine.sh
source "$_devcluster_lib_dir/../devcluster_engine.sh"

_devcluster_red='\033[31m'
_devcluster_green='\033[32m'
_devcluster_bold='\033[1m'
_devcluster_reset='\033[0m'

DEVCLUSTER_CONTAINER="${DEVCLUSTER_CONTAINER:-hpc-compose-devcluster}"
DEVCLUSTER_WORKDIR="${DEVCLUSTER_WORKDIR:-}"

note() { printf '%b==>%b %s\n' "$_devcluster_bold" "$_devcluster_reset" "$*"; }
pass() { printf '  %bok%b   %s\n' "$_devcluster_green" "$_devcluster_reset" "$*"; }
err_msg() { printf '  %bFAIL%b %s\n' "$_devcluster_red" "$_devcluster_reset" "$*" >&2; }
fail() { err_msg "$*"; exit 1; }

# Detect docker/podman via devcluster_engine.sh or fail loudly.
devcluster_init_engine() {
  devcluster_detect_engine || fail "no container engine with compose support"
}

# Run a command on the login node as the cluster user in its default workdir.
inctr_root() {
  "$DEVCLUSTER_ENGINE" exec "${DEVCLUSTER_USER_EXEC[@]}" "$DEVCLUSTER_CONTAINER" "$@"
}

# Run a command on the login node as the cluster user inside a specific workdir.
inctr_at() {
  local workdir="$1"
  shift
  "$DEVCLUSTER_ENGINE" exec "${DEVCLUSTER_USER_EXEC[@]}" --workdir "$workdir" "$DEVCLUSTER_CONTAINER" "$@"
}

# Run a command on the login node as the cluster user, honoring DEVCLUSTER_WORKDIR when set.
inctr() {
  if [[ -n "${DEVCLUSTER_WORKDIR:-}" ]]; then
    inctr_at "$DEVCLUSTER_WORKDIR" "$@"
  else
    inctr_root "$@"
  fi
}

# Write stdin to DEST inside the login-node container as the cluster user.
inctr_write_file() {
  local dest="$1"
  # shellcheck disable=SC2016 # $1 is expanded inside the container shell.
  "$DEVCLUSTER_ENGINE" exec -i "${DEVCLUSTER_USER_EXEC[@]}" "$DEVCLUSTER_CONTAINER" \
    sh -c 'cat > "$1"' _ "$dest"
}

# Administer the login node as root.
asroot() {
  "$DEVCLUSTER_ENGINE" exec --user root "$DEVCLUSTER_CONTAINER" "$@"
}

# Administer compute node NODE (e.g. node1, node2) as root.
onnode() {
  local node="$1"
  shift
  "$DEVCLUSTER_ENGINE" exec --user root "$DEVCLUSTER_CONTAINER-$node" "$@"
}

# Resolve a runnable host hpc-compose binary:
#   1. $HPC_COMPOSE_BIN if set
#   2. Newer executable of ${CARGO_TARGET_DIR:-$repo_root/target}/{release,debug}/hpc-compose
#   3. Optional fallback: copy /usr/local/bin/hpc-compose out of the dev-cluster
#      container into $copy_dir when a second argument is provided.
devcluster_resolve_binary() {
  local repo_root="$1"
  local copy_dir="${2:-}"
  if [[ -n "${HPC_COMPOSE_BIN:-}" ]]; then
    [[ -x "$HPC_COMPOSE_BIN" ]] || fail "HPC_COMPOSE_BIN=$HPC_COMPOSE_BIN is not executable"
    printf '%s' "$HPC_COMPOSE_BIN"
    return 0
  fi

  local target_dir="${CARGO_TARGET_DIR:-$repo_root/target}"
  local rel="$target_dir/release/hpc-compose"
  local dbg="$target_dir/debug/hpc-compose"
  local -a cands=("$rel" "$dbg")
  if [[ -x "$dbg" && ( ! -x "$rel" || "$dbg" -nt "$rel" ) ]]; then
    cands=("$dbg" "$rel")
  fi
  local cand
  for cand in "${cands[@]}"; do
    if [[ -x "$cand" ]] && "$cand" --version >/dev/null 2>&1; then
      printf '%s' "$cand"
      return 0
    fi
  done

  if [[ -n "$copy_dir" && -n "${DEVCLUSTER_ENGINE:-}" ]]; then
    mkdir -p "$copy_dir"
    if "$DEVCLUSTER_ENGINE" cp "$DEVCLUSTER_CONTAINER:/usr/local/bin/hpc-compose" "$copy_dir/hpc-compose" 2>/dev/null \
      && [[ -x "$copy_dir/hpc-compose" ]] \
      && "$copy_dir/hpc-compose" --version >/dev/null 2>&1; then
      printf '%s' "$copy_dir/hpc-compose"
      return 0
    fi
  fi

  fail "no runnable host hpc-compose binary; set HPC_COMPOSE_BIN or run 'cargo build'"
}

# Extract the first numeric job ID from `Submitted batch job <id>` output in
# the given file(s). Uses grep -h so multi-file calls ignore path digits.
parse_submitted_job_id() {
  grep -ohE 'Submitted batch job [0-9]+' "$@" | head -n1 | grep -oE '[0-9]+' || true
}

# Extract the first numeric job ID from a `Submitted batch job <id>` text string.
parse_submitted_job_id_from_text() {
  local text="$1"
  printf '%s\n' "$text" | grep -oE 'Submitted batch job [0-9]+' | head -n1 | grep -oE '[0-9]+' || true
}

# Poll sacct until job $1's allocation State equals $2, up to $3 attempts (1s each, default 30).
wait_for_sacct_state() {
  local job_id="$1" want="$2" attempts="${3:-30}" state
  for _ in $(seq 1 "$attempts"); do
    state="$(inctr sacct -j "$job_id" -n -P -X --format=State 2>/dev/null | head -n1 | awk '{print $1}')"
    [[ "$state" == "$want" ]] && return 0
    sleep 1
  done
  return 1
}

# Poll squeue until job $1 reports state $2 (e.g. RUNNING), up to $3 attempts (1s each, default 30).
wait_for_squeue_state() {
  local job_id="$1" want="$2" attempts="${3:-30}" state
  for _ in $(seq 1 "$attempts"); do
    state="$(inctr squeue -j "$job_id" -h -o '%T' 2>/dev/null | head -n1)"
    [[ "$state" == "$want" ]] && return 0
    sleep 1
  done
  return 1
}

# Poll sinfo until at least one compute node reports `idle`.
wait_for_any_node_idle() {
  local attempts="${1:-90}"
  for _ in $(seq 1 "$attempts"); do
    if grep -q '^idle' < <(inctr sinfo -h -o '%T' 2>/dev/null); then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Read Slurm's NEXT_JOB_ID counter from scontrol show config.
slurm_next_job_id() {
  inctr scontrol show config 2>/dev/null \
    | awk '$1 == "NEXT_JOB_ID" { value=$3 } END { print value }'
}

# Capture scheduler state and login-container logs into OUT_DIR for failure triage.
devcluster_snapshot_scheduler_diagnostics() {
  local out_dir="$1"
  mkdir -p "$out_dir"
  inctr sinfo -a >"$out_dir/sinfo.txt" 2>&1 || true
  inctr squeue -a -o '%.18i %.12j %.10T %.20R' >"$out_dir/squeue.txt" 2>&1 || true
  inctr sacct -S now-1hour -X -P --format=JobIDRaw,JobName,State,ExitCode,Start,End \
    >"$out_dir/sacct.txt" 2>&1 || true
  "$DEVCLUSTER_ENGINE" logs "$DEVCLUSTER_CONTAINER" >"$out_dir/container.log" 2>&1 || true
}

# Cancel any jobs currently in squeue that were not listed in BASELINE_JOBS_FILE.
devcluster_cancel_new_jobs() {
  local baseline_file="$1"
  [[ -f "$baseline_file" ]] || return 0
  local current_jobs job_id
  current_jobs="$(inctr squeue -h -o '%A' 2>/dev/null | sort -u || true)"
  while IFS= read -r job_id; do
    [[ -n "$job_id" ]] || continue
    if ! grep -qxF "$job_id" "$baseline_file" 2>/dev/null; then
      inctr scancel "$job_id" >/dev/null 2>&1 || true
    fi
  done <<< "$current_jobs"
}

# Generate a throwaway ed25519 keypair at KEY_PATH and authorize it for DEVCLUSTER_USER.
devcluster_install_ephemeral_ssh_key() {
  local key_path="$1"
  rm -f "$key_path" "$key_path.pub"
  ssh-keygen -t ed25519 -N '' -f "$key_path" -q
  "$DEVCLUSTER_ENGINE" exec -i "${DEVCLUSTER_USER_EXEC[@]}" "$DEVCLUSTER_CONTAINER" \
    sh -c 'mkdir -p ~/.ssh && chmod 700 ~/.ssh && cat > ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys' \
    < "$key_path.pub" \
    || fail "could not install the test public key in the container"
}

# Join an SSH option array into a whitespace-delimited string for HPC_COMPOSE_REMOTE_SSH_OPTS.
devcluster_build_ssh_opts_env() {
  local out="" opt
  for opt in "$@"; do
    if [[ -z "$out" ]]; then
      out="$opt"
    else
      out="$out $opt"
    fi
  done
  printf '%s' "$out"
}

# Format a shell-quoted `ssh ...` transport command suitable for `rsync -e`.
devcluster_format_rsync_ssh_command() {
  local cmd="ssh" opt quoted
  for opt in "$@"; do
    printf -v quoted '%q' "$opt"
    cmd="$cmd $quoted"
  done
  printf '%s' "$cmd"
}
