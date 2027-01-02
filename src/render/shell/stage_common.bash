scratch_host_path_for() {
  local path=$1
  if [[ -n "${SCRATCH_CONTAINER_PATH:-}" && -n "${SCRATCH_HOST_PATH:-}" ]]; then
    if [[ "$path" == "$SCRATCH_CONTAINER_PATH" ]]; then
      path=$SCRATCH_HOST_PATH
    elif [[ "$path" == "${SCRATCH_CONTAINER_PATH%/}"/* ]]; then
      path="$SCRATCH_HOST_PATH/${path#"${SCRATCH_CONTAINER_PATH%/}"/}"
    fi
  fi
  printf -v "$2" '%s' "$path"
}

stage_copy_path() {
  local from=$1 to=$2 mode=$3
  local parent=${to%/*}
  if [[ "$parent" != "$to" ]]; then
    mkdir -p -- "${parent:-/}" || return $?
  fi
  if [[ "$mode" == "rsync" ]] && command -v rsync >/dev/null 2>&1; then
    rsync -a -- "$from" "$to"
  else
    cp -R -- "$from" "$to"
  fi
}
