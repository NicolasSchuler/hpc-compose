#!/usr/bin/env bash
set -euo pipefail
submit_dir='.'
scontrol_bin='scontrol'
compose_file='compose.yaml'
cache_dir='.cache'
project_dir='.'
runtime_backend='pyxis'
metadata_dir_name='.hpc-compose'
allocation_dir_name='allocation'
nodelist_file_name='nodelist'
# --- bootstrap body ---
cd -- "$submit_dir"
job_id="${SLURM_JOB_ID:?SLURM_JOB_ID is required inside salloc}"
allocation_dir="$submit_dir/$metadata_dir_name/$job_id/$allocation_dir_name"
mkdir -p -- "$allocation_dir"
nodelist_file="$allocation_dir/$nodelist_file_name"
raw_nodelist="${SLURM_JOB_NODELIST:-${SLURM_NODELIST:-}}"
if [ -n "$raw_nodelist" ] && "$scontrol_bin" show hostnames "$raw_nodelist" > "$nodelist_file" 2>/dev/null; then
  :
elif [ -n "$raw_nodelist" ]; then
  printf '%s\n' "$raw_nodelist" > "$nodelist_file"
else
  : > "$nodelist_file"
fi
primary_node="$(head -n 1 "$nodelist_file" 2>/dev/null || true)"
node_count="$(wc -l < "$nodelist_file" 2>/dev/null | tr -d '[:space:]' || true)"
if [ -z "$node_count" ] || [ "$node_count" = "0" ]; then
  node_count="${SLURM_JOB_NUM_NODES:-${SLURM_NNODES:-1}}"
fi
if [ -z "$primary_node" ]; then
  primary_node="${HOSTNAME:-}"
fi
export HPC_COMPOSE_ALLOCATION=1
export HPC_COMPOSE_COMPOSE_FILE="$compose_file"
export HPC_COMPOSE_CACHE_DIR="$cache_dir"
export HPC_COMPOSE_PROJECT_DIR="$project_dir"
export HPC_COMPOSE_RUNTIME_BACKEND="$runtime_backend"
export HPC_COMPOSE_PRIMARY_NODE="$primary_node"
export HPC_COMPOSE_NODE_COUNT="$node_count"
export HPC_COMPOSE_NODELIST="$raw_nodelist"
export HPC_COMPOSE_NODELIST_FILE="$nodelist_file"
printf 'hpc-compose allocation %s ready on %s node(s)\n' "$job_id" "$node_count"
if [ "$#" -gt 0 ]; then
  exec "$@"
fi
exec "${SHELL:-/bin/bash}" -l
