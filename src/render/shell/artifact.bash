# Artifact collection, compute-node SHA-256 digesting, and manifest emission.

artifact_timestamp() {
  date -u +%Y-%m-%dT%H:%M:%SZ
}

write_json_string_array() {
  local label=$1
  shift
  printf '  "%s": [' "$label"
  local first=1
  local item esc=""
  for item in "$@"; do
    if (( first == 0 )); then
      printf ','
    fi
    json_escape_into esc "$item"
    printf '\n    "%s"' "$esc"
    first=0
  done
  if (( first == 0 )); then
    printf '\n'
  fi
  printf '  ]'
}

write_bundle_pattern_array() {
  local bundle=$1
  local label=$2
  printf '      "%s": [' "$label"
  local first=1
  local i esc=""
  for i in "${!ARTIFACT_SOURCE_PATTERNS[@]}"; do
    [[ "${ARTIFACT_PATTERN_BUNDLES[i]}" == "$bundle" ]] || continue
    if (( first == 0 )); then
      printf ','
    fi
    json_escape_into esc "${ARTIFACT_SOURCE_PATTERNS[i]}"
    printf '\n        "%s"' "$esc"
    first=0
  done
  if (( first == 0 )); then
    printf '\n'
  fi
  printf '      ]'
}

write_bundle_record_array() {
  local bundle=$1
  local label=$2
  shift 2
  printf '      "%s": [' "$label"
  local first=1
  local record record_bundle record_value esc=""
  for record in "$@"; do
    record_bundle=${record%%$'\t'*}
    record_value=${record#*$'\t'}
    [[ "$record_bundle" == "$bundle" ]] || continue
    if (( first == 0 )); then
      printf ','
    fi
    json_escape_into esc "$record_value"
    printf '\n        "%s"' "$esc"
    first=0
  done
  if (( first == 0 )); then
    printf '\n'
  fi
  printf '      ]'
}

write_artifact_bundles_json() {
  local first=1
  local bundle esc=""
  printf '  "bundles": {'
  for bundle in "${ARTIFACT_BUNDLE_NAMES[@]+"${ARTIFACT_BUNDLE_NAMES[@]}"}"; do
    if (( first == 0 )); then
      printf ','
    fi
    json_escape_into esc "$bundle"
    printf '\n    "%s": {\n' "$esc"
    write_bundle_pattern_array "$bundle" "declared_source_patterns"
    printf ',\n'
    write_bundle_record_array "$bundle" "matched_source_paths" "${ARTIFACT_BUNDLE_MATCH_RECORDS[@]+"${ARTIFACT_BUNDLE_MATCH_RECORDS[@]}"}"
    printf ',\n'
    write_bundle_record_array "$bundle" "copied_relative_paths" "${ARTIFACT_BUNDLE_COPIED_RECORDS[@]+"${ARTIFACT_BUNDLE_COPIED_RECORDS[@]}"}"
    printf ',\n'
    write_bundle_record_array "$bundle" "warnings" "${ARTIFACT_BUNDLE_WARNING_RECORDS[@]+"${ARTIFACT_BUNDLE_WARNING_RECORDS[@]}"}"
    printf '\n    }'
    first=0
  done
  if (( first == 0 )); then
    printf '\n'
  fi
  printf '  }'
}

write_artifact_file_digests_json() {
  local first=1
  local i esc_path="" esc_val=""
  printf '  "file_digests": {'
  if declare -p ARTIFACT_FILE_DIGEST_PATHS >/dev/null 2>&1; then
    for i in "${!ARTIFACT_FILE_DIGEST_PATHS[@]}"; do
      if (( first == 0 )); then
        printf ','
      fi
      json_escape_into esc_path "${ARTIFACT_FILE_DIGEST_PATHS[i]}"
      if [[ -n "${ARTIFACT_FILE_DIGEST_VALUES[i]:-}" ]]; then
        json_escape_into esc_val "${ARTIFACT_FILE_DIGEST_VALUES[i]}"
        printf '\n    "%s": "%s"' "$esc_path" "$esc_val"
      else
        printf '\n    "%s": null' "$esc_path"
      fi
      first=0
    done
  fi
  if (( first == 0 )); then
    printf '\n'
  fi
  printf '  }'
}

compute_artifact_digests() {
  ARTIFACT_FILE_DIGEST_PATHS=()
  ARTIFACT_FILE_DIGEST_VALUES=()
  [[ "${ARTIFACTS_DIGESTS_ENABLED:-0}" == "1" ]] || return 0
  local hasher=""
  if command -v sha256sum >/dev/null 2>&1; then
    hasher="sha256sum"
  elif command -v shasum >/dev/null 2>&1; then
    hasher="shasum"
  else
    ARTIFACT_WARNINGS+=("compute-node artifact hashing requested, but neither sha256sum nor shasum is available")
  fi
  local budget=${ARTIFACTS_DIGEST_TIMEOUT_SECONDS:-60}
  local start_ts
  start_ts=$(date +%s)
  local budget_exceeded=0
  local has_timeout=0
  if command -v timeout >/dev/null 2>&1; then
    has_timeout=1
  fi
  local file rel now remaining digest_line digest_hex rc
  while IFS= read -r -d '' file; do
    [[ -n "$file" ]] || continue
    rel=${file#"$ARTIFACTS_PAYLOAD_DIR"/}
    [[ "$rel" != "$file" && -n "$rel" ]] || continue
    if [[ -z "$hasher" ]]; then
      ARTIFACT_FILE_DIGEST_PATHS+=("$rel")
      ARTIFACT_FILE_DIGEST_VALUES+=("")
      continue
    fi
    now=$(date +%s)
    remaining=$(( budget - (now - start_ts) ))
    if (( budget_exceeded == 1 || remaining <= 0 )); then
      if (( budget_exceeded == 0 )); then
        budget_exceeded=1
        ARTIFACT_WARNINGS+=("compute-node artifact digest budget (${budget}s) exceeded; remaining files recorded with null digests")
      fi
      ARTIFACT_FILE_DIGEST_PATHS+=("$rel")
      ARTIFACT_FILE_DIGEST_VALUES+=("")
      continue
    fi
    digest_line=""
    rc=0
    if (( has_timeout == 1 )); then
      if [[ "$hasher" == "sha256sum" ]]; then
        digest_line=$(timeout "$remaining" sha256sum < "$file" 2>/dev/null) || rc=$?
      else
        digest_line=$(timeout "$remaining" shasum -a 256 < "$file" 2>/dev/null) || rc=$?
      fi
    else
      if [[ "$hasher" == "sha256sum" ]]; then
        digest_line=$(sha256sum < "$file" 2>/dev/null) || rc=$?
      else
        digest_line=$(shasum -a 256 < "$file" 2>/dev/null) || rc=$?
      fi
    fi
    if (( rc == 124 || rc == 137 )); then
      if (( budget_exceeded == 0 )); then
        budget_exceeded=1
        ARTIFACT_WARNINGS+=("compute-node artifact digest budget (${budget}s) exceeded; remaining files recorded with null digests")
      fi
      ARTIFACT_FILE_DIGEST_PATHS+=("$rel")
      ARTIFACT_FILE_DIGEST_VALUES+=("")
    elif (( rc != 0 )); then
      ARTIFACT_WARNINGS+=("failed to compute sha256 digest for '$rel'")
      ARTIFACT_FILE_DIGEST_PATHS+=("$rel")
      ARTIFACT_FILE_DIGEST_VALUES+=("")
    else
      digest_hex=${digest_line%%[[:space:]]*}
      ARTIFACT_FILE_DIGEST_PATHS+=("$rel")
      ARTIFACT_FILE_DIGEST_VALUES+=("$digest_hex")
    fi
  done < <(find "$ARTIFACTS_PAYLOAD_DIR" -type f -print0 | LC_ALL=C sort -z)
}

write_artifact_manifest() {
  local job_outcome=$1
  shift
  local -a matched_source_paths=("$@")
  local -a copied_relative_paths=("${ARTIFACT_COPIED_RELATIVE_PATHS[@]+"${ARTIFACT_COPIED_RELATIVE_PATHS[@]}"}")
  local -a warnings=("${ARTIFACT_WARNINGS[@]+"${ARTIFACT_WARNINGS[@]}"}")
  local tmp_manifest="$ARTIFACTS_MANIFEST_FILE.tmp.${BASHPID:-$$}"
  local j_job="" j_pol="" j_ts="" j_out="" j_res="" j_is_res=""
  json_escape_into j_job "$SLURM_JOB_ID"
  json_escape_into j_pol "$ARTIFACTS_COLLECT_POLICY"
  json_escape_into j_ts "$(artifact_timestamp)"
  json_escape_into j_out "$job_outcome"
  {
    printf '{\n'
    printf '  "schema_version": 4,\n'
    printf '  "job_id": "%s",\n' "$j_job"
    printf '  "collect_policy": "%s",\n' "$j_pol"
    printf '  "collected_at": "%s",\n' "$j_ts"
    printf '  "job_outcome": "%s",\n' "$j_out"
    if [[ "$RESUME_ENABLED" == "1" ]]; then
      json_bool_from_flag_into j_is_res "$IS_RESUME"
      json_escape_into j_res "$RESUME_HOST_PATH"
      printf '  "attempt": %s,\n' "$ATTEMPT"
      printf '  "is_resume": %s,\n' "$j_is_res"
      printf '  "resume_dir": "%s",\n' "$j_res"
    else
      printf '  "attempt": null,\n'
      printf '  "is_resume": null,\n'
      printf '  "resume_dir": null,\n'
    fi
    write_json_string_array "declared_source_patterns" "${ARTIFACT_SOURCE_PATTERNS[@]+"${ARTIFACT_SOURCE_PATTERNS[@]}"}"
    printf ',\n'
    write_json_string_array "matched_source_paths" "${matched_source_paths[@]+"${matched_source_paths[@]}"}"
    printf ',\n'
    write_json_string_array "copied_relative_paths" "${copied_relative_paths[@]+"${copied_relative_paths[@]}"}"
    printf ',\n'
    write_json_string_array "warnings" "${warnings[@]+"${warnings[@]}"}"
    printf ',\n'
    write_artifact_bundles_json
    printf ',\n'
    write_artifact_file_digests_json
    printf '\n}\n'
  } > "$tmp_manifest"
  mv "$tmp_manifest" "$ARTIFACTS_MANIFEST_FILE"
}

collect_artifacts() {
  local exit_code=${1:-0}
  local job_outcome=success
  local should_collect=0
  local declared_pattern
  local host_pattern
  local matched
  local container_match
  local relative_path
  local destination
  local copy_output
  local shopt_state
  local pattern_matched
  local bundle_name
  local bundle_match_key
  local bundle_copy_key
  local bundle_warning_key
  local -a matched_source_paths=()
  ARTIFACT_COPIED_RELATIVE_PATHS=()
  ARTIFACT_BUNDLE_MATCH_RECORDS=()
  ARTIFACT_BUNDLE_COPIED_RECORDS=()
  ARTIFACT_BUNDLE_WARNING_RECORDS=()
  ARTIFACT_WARNINGS=()
  ARTIFACT_FILE_DIGEST_PATHS=()
  ARTIFACT_FILE_DIGEST_VALUES=()
  local -A seen_matches=()
  local -A seen_copied=()
  local -A seen_bundle_matches=()
  local -A seen_bundle_copied=()
  local -A seen_bundle_warnings=()
  if (( exit_code != 0 )); then
    job_outcome=failure
  fi
  case "$ARTIFACTS_COLLECT_POLICY" in
    always)
      should_collect=1
      ;;
    on_success)
      [[ "$job_outcome" == "success" ]] && should_collect=1
      ;;
    on_failure)
      [[ "$job_outcome" == "failure" ]] && should_collect=1
      ;;
  esac
  mkdir -p "$ARTIFACTS_DIR"
  rm -rf "$ARTIFACTS_PAYLOAD_DIR"
  mkdir -p "$ARTIFACTS_PAYLOAD_DIR"
  if (( should_collect == 0 )); then
    ARTIFACT_WARNINGS+=("collection skipped because job outcome '$job_outcome' does not match policy '$ARTIFACTS_COLLECT_POLICY'")
    write_artifact_manifest "$job_outcome"
    return 0
  fi
  local physical_job_tmp
  physical_job_tmp=$(cd -P -- "$JOB_TMP" 2>/dev/null && pwd -P || printf '%s' "$JOB_TMP")
  shopt_state=$(shopt -p nullglob globstar dotglob || true)
  shopt -s nullglob globstar dotglob
  local i
  for i in "${!ARTIFACT_SOURCE_PATTERNS[@]}"; do
    declared_pattern="${ARTIFACT_SOURCE_PATTERNS[i]}"
    bundle_name="${ARTIFACT_PATTERN_BUNDLES[i]}"
    pattern_matched=0
    host_pattern="$JOB_TMP${declared_pattern#@JOB_CONTAINER_DIR@}"
    while IFS= read -r matched; do
      [[ -n "$matched" ]] || continue
      pattern_matched=1
      container_match="@JOB_CONTAINER_DIR@${matched#"$JOB_TMP"}"
      if [[ -z "${seen_matches["$matched"]+x}" ]]; then
        seen_matches["$matched"]=1
        matched_source_paths+=("$container_match")
      fi
      bundle_match_key="$bundle_name"$'\t'"$container_match"
      if [[ -z "${seen_bundle_matches["$bundle_match_key"]+x}" ]]; then
        seen_bundle_matches["$bundle_match_key"]=1
        ARTIFACT_BUNDLE_MATCH_RECORDS+=("$bundle_match_key")
      fi
      if [[ "$matched" == "$JOB_TMP" ]]; then
        ARTIFACT_WARNINGS+=("skipped reserved root path '@JOB_CONTAINER_DIR@'; collect a child path instead")
        bundle_warning_key="$bundle_name"$'\t'"skipped reserved root path '@JOB_CONTAINER_DIR@'; collect a child path instead"
        if [[ -z "${seen_bundle_warnings["$bundle_warning_key"]+x}" ]]; then
          seen_bundle_warnings["$bundle_warning_key"]=1
          ARTIFACT_BUNDLE_WARNING_RECORDS+=("$bundle_warning_key")
        fi
        continue
      fi
      relative_path=${matched#"$JOB_TMP"/}
      if [[ "$relative_path" == "$matched" || -z "$relative_path" ]]; then
        ARTIFACT_WARNINGS+=("skipped unsupported artifact path '$container_match'")
        bundle_warning_key="$bundle_name"$'\t'"skipped unsupported artifact path '$container_match'"
        if [[ -z "${seen_bundle_warnings["$bundle_warning_key"]+x}" ]]; then
          seen_bundle_warnings["$bundle_warning_key"]=1
          ARTIFACT_BUNDLE_WARNING_RECORDS+=("$bundle_warning_key")
        fi
        continue
      fi
      local matched_parent_phys
      matched_parent_phys=$(cd -P -- "$(dirname "$matched")" 2>/dev/null && pwd -P || true)
      if [[ -z "$matched_parent_phys" || ( "$matched_parent_phys" != "$physical_job_tmp" && "$matched_parent_phys" != "$physical_job_tmp"/* ) ]]; then
        ARTIFACT_WARNINGS+=("skipped artifact path '$container_match' outside job directory")
        bundle_warning_key="$bundle_name"$'\t'"skipped artifact path '$container_match' outside job directory"
        if [[ -z "${seen_bundle_warnings["$bundle_warning_key"]+x}" ]]; then
          seen_bundle_warnings["$bundle_warning_key"]=1
          ARTIFACT_BUNDLE_WARNING_RECORDS+=("$bundle_warning_key")
        fi
        continue
      fi
      bundle_copy_key="$bundle_name"$'\t'"$relative_path"
      if [[ -n "${seen_copied["$relative_path"]+x}" ]]; then
        if [[ -z "${seen_bundle_copied["$bundle_copy_key"]+x}" ]]; then
          seen_bundle_copied["$bundle_copy_key"]=1
          ARTIFACT_BUNDLE_COPIED_RECORDS+=("$bundle_copy_key")
        fi
        continue
      fi
      destination="$ARTIFACTS_PAYLOAD_DIR/$relative_path"
      if [[ -L "$matched" ]]; then
        mkdir -p "$(dirname "$destination")"
        if copy_output=$(cp -P "$matched" "$destination" 2>&1); then
          seen_copied["$relative_path"]=1
          ARTIFACT_COPIED_RELATIVE_PATHS+=("$relative_path")
          if [[ -z "${seen_bundle_copied["$bundle_copy_key"]+x}" ]]; then
            seen_bundle_copied["$bundle_copy_key"]=1
            ARTIFACT_BUNDLE_COPIED_RECORDS+=("$bundle_copy_key")
          fi
        else
          local copy_err=""
          trim_whitespace_into copy_err "${copy_output//$'\n'/; }"
          ARTIFACT_WARNINGS+=("failed to copy '$container_match': $copy_err")
          bundle_warning_key="$bundle_name"$'\t'"failed to copy '$container_match': $copy_err"
          if [[ -z "${seen_bundle_warnings["$bundle_warning_key"]+x}" ]]; then
            seen_bundle_warnings["$bundle_warning_key"]=1
            ARTIFACT_BUNDLE_WARNING_RECORDS+=("$bundle_warning_key")
          fi
        fi
        continue
      fi
      if [[ -d "$matched" ]]; then
        mkdir -p "$destination"
        if copy_output=$(cp -RP "$matched"/. "$destination" 2>&1); then
          seen_copied["$relative_path"]=1
          ARTIFACT_COPIED_RELATIVE_PATHS+=("$relative_path")
          if [[ -z "${seen_bundle_copied["$bundle_copy_key"]+x}" ]]; then
            seen_bundle_copied["$bundle_copy_key"]=1
            ARTIFACT_BUNDLE_COPIED_RECORDS+=("$bundle_copy_key")
          fi
        else
          local copy_err=""
          trim_whitespace_into copy_err "${copy_output//$'\n'/; }"
          ARTIFACT_WARNINGS+=("failed to copy '$container_match': $copy_err")
          bundle_warning_key="$bundle_name"$'\t'"failed to copy '$container_match': $copy_err"
          if [[ -z "${seen_bundle_warnings["$bundle_warning_key"]+x}" ]]; then
            seen_bundle_warnings["$bundle_warning_key"]=1
            ARTIFACT_BUNDLE_WARNING_RECORDS+=("$bundle_warning_key")
          fi
        fi
        continue
      fi
      mkdir -p "$(dirname "$destination")"
      if copy_output=$(cp -R "$matched" "$destination" 2>&1); then
        seen_copied["$relative_path"]=1
        ARTIFACT_COPIED_RELATIVE_PATHS+=("$relative_path")
        if [[ -z "${seen_bundle_copied["$bundle_copy_key"]+x}" ]]; then
          seen_bundle_copied["$bundle_copy_key"]=1
          ARTIFACT_BUNDLE_COPIED_RECORDS+=("$bundle_copy_key")
        fi
      else
        local copy_err=""
        trim_whitespace_into copy_err "${copy_output//$'\n'/; }"
        ARTIFACT_WARNINGS+=("failed to copy '$container_match': $copy_err")
        bundle_warning_key="$bundle_name"$'\t'"failed to copy '$container_match': $copy_err"
        if [[ -z "${seen_bundle_warnings["$bundle_warning_key"]+x}" ]]; then
          seen_bundle_warnings["$bundle_warning_key"]=1
          ARTIFACT_BUNDLE_WARNING_RECORDS+=("$bundle_warning_key")
        fi
      fi
    done < <(compgen -G "$host_pattern" || true)
    if (( pattern_matched == 0 )); then
      ARTIFACT_WARNINGS+=("pattern '$declared_pattern' did not match any paths")
      bundle_warning_key="$bundle_name"$'\t'"pattern '$declared_pattern' did not match any paths"
      if [[ -z "${seen_bundle_warnings["$bundle_warning_key"]+x}" ]]; then
        seen_bundle_warnings["$bundle_warning_key"]=1
        ARTIFACT_BUNDLE_WARNING_RECORDS+=("$bundle_warning_key")
      fi
    fi
  done
  eval "$shopt_state"
  compute_artifact_digests
  write_artifact_manifest "$job_outcome" "${matched_source_paths[@]+"${matched_source_paths[@]}"}"
}
