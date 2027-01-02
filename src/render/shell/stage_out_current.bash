stage_out_paths_on_current_node() {
  local exit_code=${1:-0}
  local first_failure=0 status i when from="" to=""
  for i in "${!STAGE_OUT_FROM[@]}"; do
    when=${STAGE_OUT_WHEN[i]}
    if [[ "$when" == on_success ]] && (( exit_code != 0 )); then continue; fi
    if [[ "$when" == on_failure ]] && (( exit_code == 0 )); then continue; fi
    scratch_host_path_for "${STAGE_OUT_FROM[i]}" from
    to=${STAGE_OUT_TO[i]}
    echo "Staging out $from -> $to"
    stage_copy_path "$from" "$to" "${STAGE_OUT_MODES[i]}" || {
      status=$?
      if (( first_failure == 0 )); then first_failure=$status; fi
    }
  done
  return "$first_failure"
}
