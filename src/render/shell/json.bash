# Pure-Bash JSON escaping and whitespace helpers (shared by batch supervisor,
# event logger, and per-node telemetry fanout scripts).

trim_whitespace_into() {
  local __jc_out_var=$1
  local __jc_val=${2-}
  __jc_val=${__jc_val#"${__jc_val%%[![:space:]]*}"}
  __jc_val=${__jc_val%"${__jc_val##*[![:space:]]}"}
  printf -v "$__jc_out_var" '%s' "$__jc_val"
}

trim_whitespace() {
  local __jc_trimmed=""
  trim_whitespace_into __jc_trimmed "${1-}"
  printf '%s' "$__jc_trimmed"
}

json_escape_into() {
  local __jc_out_var=$1
  local __jc_val=${2-}
  __jc_val=${__jc_val//\\/\\\\}
  __jc_val=${__jc_val//\"/\\\"}
  __jc_val=${__jc_val//$'\n'/\\n}
  __jc_val=${__jc_val//$'\r'/\\r}
  __jc_val=${__jc_val//$'\t'/\\t}
  # Escape all remaining RFC 8259 control characters (\x01-\x1f; NUL cannot
  # exist in Bash variables) only on the rare slow path that contains one.
  if [[ "$__jc_val" == *[$'\x01'-$'\x1f']* ]]; then
    local __jc_acc=""
    local __jc_i __jc_len=${#__jc_val} __jc_ch __jc_ord __jc_hex
    for (( __jc_i = 0; __jc_i < __jc_len; __jc_i++ )); do
      __jc_ch=${__jc_val:__jc_i:1}
      if [[ "$__jc_ch" == [$'\x01'-$'\x1f'] ]]; then
        LC_CTYPE=C printf -v __jc_ord '%d' "'$__jc_ch"
        printf -v __jc_hex '\\u%04x' "$__jc_ord"
        __jc_acc+=$__jc_hex
      else
        __jc_acc+=$__jc_ch
      fi
    done
    __jc_val=$__jc_acc
  fi
  printf -v "$__jc_out_var" '%s' "$__jc_val"
}

json_escape() {
  local __jc_escaped=""
  json_escape_into __jc_escaped "${1-}"
  printf '%s' "$__jc_escaped"
}

json_string_or_null_into() {
  local __jc_out_var=$1
  local __jc_val=${2-}
  if [[ -z "$__jc_val" ]]; then
    printf -v "$__jc_out_var" 'null'
  else
    local __jc_escaped=""
    json_escape_into __jc_escaped "$__jc_val"
    printf -v "$__jc_out_var" '"%s"' "$__jc_escaped"
  fi
}

json_string_or_null() {
  local __jc_encoded=""
  json_string_or_null_into __jc_encoded "${1-}"
  printf '%s' "$__jc_encoded"
}

json_number_or_null_into() {
  local __jc_out_var=$1
  local __jc_val=${2-}
  local __jc_num_re='^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$'
  if [[ -n "$__jc_val" && "$__jc_val" =~ $__jc_num_re ]]; then
    printf -v "$__jc_out_var" '%s' "$__jc_val"
  else
    printf -v "$__jc_out_var" 'null'
  fi
}

json_number_or_null() {
  local __jc_encoded=""
  json_number_or_null_into __jc_encoded "${1-}"
  printf '%s' "$__jc_encoded"
}

json_bool_from_flag_into() {
  local __jc_out_var=$1
  if [[ "${2:-0}" == "1" ]]; then
    printf -v "$__jc_out_var" 'true'
  else
    printf -v "$__jc_out_var" 'false'
  fi
}

json_bool_from_flag() {
  local __jc_encoded=""
  json_bool_from_flag_into __jc_encoded "${1:-0}"
  printf '%s' "$__jc_encoded"
}

json_number_array() {
  local raw_values=${1-}
  local -a values=()
  local value
  printf '['
  if [[ -n "$raw_values" ]]; then
    read -r -a values <<< "$raw_values"
    local first=1
    for value in "${values[@]+"${values[@]}"}"; do
      [[ -z "$value" ]] && continue
      if (( first == 0 )); then
        printf ','
      fi
      printf '%s' "$value"
      first=0
    done
  fi
  printf ']'
}
