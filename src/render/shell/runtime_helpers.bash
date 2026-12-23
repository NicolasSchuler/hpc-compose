# Static runtime helper functions: wait helpers, atomic symlink swap,
# and allocation nodelist formatting.

reset_wait_helper_exit_state() {
  WAIT_HELPER_EXITED=0
  WAIT_HELPER_EXIT_STATUS=""
  WAIT_HELPER_RESTARTED=0
}

record_wait_helper_exit() {
  local pid=$1
  local status=0
  wait "$pid" || status=$?
  WAIT_HELPER_EXITED=1
  WAIT_HELPER_EXIT_STATUS="$status"
}

replace_with_symlink() {
  local link_path=$1
  local target=$2
  if [[ -d "$link_path" && ! -L "$link_path" ]]; then
    rm -rf "$link_path"
  fi
  local tmp_link="${link_path}.tmp.${BASHPID:-$$}"
  rm -f "$tmp_link"
  ln -s "$target" "$tmp_link"
  if mv -Tf "$tmp_link" "$link_path" 2>/dev/null || mv -fh "$tmp_link" "$link_path" 2>/dev/null; then
    return 0
  fi
  rm -f "$tmp_link"
  ln -sfn "$target" "$link_path"
}

nodes_for_indices() {
  local -a nodes=()
  local index
  for index in "$@"; do
    if [[ -z "$index" ]]; then
      continue
    fi
    if (( index < 0 || index >= ${#ALLOCATION_NODES[@]} )); then
      echo "service placement references allocation node index $index, but ${#ALLOCATION_NODES[@]} node(s) are available" >&2
      exit 1
    fi
    nodes+=("${ALLOCATION_NODES[index]}")
  done
  printf '%s' "${nodes[*]}"
}

comma_join_words() {
  local raw=${1:-}
  local -a words=()
  local joined=""
  local word
  read -r -a words <<< "$raw"
  for word in "${words[@]+"${words[@]}"}"; do
    [[ -z "$word" ]] && continue
    if [[ -n "$joined" ]]; then
      joined+=","
    fi
    joined+="$word"
  done
  printf '%s' "$joined"
}

word_count() {
  local raw=${1:-}
  local -a words=()
  if [[ -z "$raw" ]]; then
    printf '0'
    return 0
  fi
  read -r -a words <<< "$raw"
  printf '%s' "${#words[@]}"
}

first_word() {
  local raw=${1:-}
  local -a words=()
  read -r -a words <<< "$raw"
  printf '%s' "${words[0]:-}"
}

write_nodelist_file() {
  local path=$1
  local nodelist=$2
  local -a nodes=()
  local node
  mkdir -p "$(dirname "$path")" || return $?
  : > "$path" || return $?
  read -r -a nodes <<< "$nodelist"
  for node in "${nodes[@]+"${nodes[@]}"}"; do
    [[ -z "$node" ]] && continue
    printf '%s\n' "$node" >> "$path" || return $?
  done
}
