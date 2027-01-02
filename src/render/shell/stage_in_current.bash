stage_in_paths_on_current_node() {
  local i
  for i in "${!STAGE_IN_FROM[@]}"; do
    local from=${STAGE_IN_FROM[i]}
    local to=""
    scratch_host_path_for "${STAGE_IN_TO[i]}" to
    echo "Staging in $from -> $to"
    stage_copy_path "$from" "$to" "${STAGE_IN_MODES[i]}"
  done
}
