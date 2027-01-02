json_lines_array() {
  local raw=${1-}
  local first=1
  local line esc=""
  printf '['
  while IFS= read -r line; do
    [[ -z "$line" ]] && continue
    if (( first == 0 )); then
      printf ','
    fi
    json_escape_into esc "$line"
    printf '"%s"' "$esc"
    first=0
  done <<< "$raw"
  printf ']'
}
