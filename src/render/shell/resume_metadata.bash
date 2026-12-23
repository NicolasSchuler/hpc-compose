# Resume metadata writer invoked when a resumable job starts or retries.

write_resume_metadata() {
  [[ "$RESUME_ENABLED" == "1" ]] || return 0
  local prev_job_id=""
  if [[ -f "$RESUME_META_FILE" ]]; then
    local existing_job_id=""
    local existing_prev_id=""
    local meta_line
    while IFS= read -r meta_line; do
      if [[ "$meta_line" =~ \"job_id\"[[:space:]]*:[[:space:]]*\"([^\"]+)\" ]]; then
        existing_job_id="${BASH_REMATCH[1]}"
      elif [[ "$meta_line" =~ \"previous_job_id\"[[:space:]]*:[[:space:]]*\"([^\"]+)\" ]]; then
        existing_prev_id="${BASH_REMATCH[1]}"
      fi
    done < "$RESUME_META_FILE"
    if [[ -n "$existing_job_id" && "$existing_job_id" != "$SLURM_JOB_ID" ]]; then
      prev_job_id="$existing_job_id"
    elif [[ -n "$existing_prev_id" ]]; then
      prev_job_id="$existing_prev_id"
    fi
  fi
  local tmp_resume="$RESUME_META_FILE.tmp.${BASHPID:-$$}"
  local j_name="" j_job="" j_prev=""
  json_escape_into j_name "$RESUME_COMPOSE_NAME"
  json_escape_into j_job "$SLURM_JOB_ID"
  {
    printf '{\n'
    printf '  "schema_version": 1,\n'
    printf '  "compose_name": "%s",\n' "$j_name"
    printf '  "job_id": "%s",\n' "$j_job"
    if [[ -n "$prev_job_id" ]]; then
      json_escape_into j_prev "$prev_job_id"
      printf '  "previous_job_id": "%s",\n' "$j_prev"
    fi
    printf '  "attempt": %s,\n' "$ATTEMPT"
    printf '  "updated_at": "%s"\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf '}\n'
  } > "$tmp_resume"
  mv "$tmp_resume" "$RESUME_META_FILE"
}
