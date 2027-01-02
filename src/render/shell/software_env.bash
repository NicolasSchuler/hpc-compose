hpc_compose_module() {
  if command -v module >/dev/null 2>&1; then
    module "$@"
    return $?
  fi
  local init_script
  for init_script in \
    "${MODULESHOME:+${MODULESHOME}/init/bash}" \
    /etc/profile.d/modules.sh \
    /etc/profile.d/lmod.sh \
    /etc/profile.d/z00_lmod.sh \
    /usr/share/lmod/lmod/init/bash \
    /usr/share/modules/init/bash \
    /usr/share/Modules/init/bash; do
    if [[ -n "$init_script" && -f "$init_script" ]]; then
      # shellcheck disable=SC1090
      source "$init_script"
      if command -v module >/dev/null 2>&1; then
        module "$@"
        return $?
      fi
    fi
  done
  echo "environment modules are requested but the module command is unavailable" >&2
  return 127
}
