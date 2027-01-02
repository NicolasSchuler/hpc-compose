write_mpi_hostfile() {
  local hostfile=$1
  local nodelist=$2
  local slots=${3:-}
  local -a nodes=()
  local node
  mkdir -p "$(dirname "$hostfile")" || return $?
  : > "$hostfile" || return $?
  read -r -a nodes <<< "$nodelist"
  for node in "${nodes[@]+"${nodes[@]}"}"; do
    [[ -z "$node" ]] && continue
    if [[ -n "$slots" ]]; then
      printf '%s slots=%s\n' "$node" "$slots" >> "$hostfile" || return $?
    else
      printf '%s\n' "$node" >> "$hostfile" || return $?
    fi
  done
}
