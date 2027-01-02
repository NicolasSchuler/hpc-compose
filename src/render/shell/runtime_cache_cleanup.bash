cleanup_runtime_cache() {
  local exit_code=${1:-0}
  case "$RUNTIME_CACHE_CLEANUP_POLICY" in
    never) return 0 ;;
    on_success) (( exit_code == 0 )) || return 0 ;;
  esac
  # shellcheck disable=SC2154
  rm -rf -- "${owned_enroot_dirs[@]}"
}
