
__hpc_compose_flag_takes_value() {
    case "$1" in
        __HPC_COMPOSE_VALUE_FLAGS__) return 0 ;;
        *) return 1 ;;
    esac
}

__hpc_compose_dynamic_command() {
    local -a commands=()
    local word skip_next=""
    for word in "${COMP_WORDS[@]:1:COMP_CWORD-1}"; do
        if [[ -n "$skip_next" ]]; then
            skip_next=""
            continue
        fi
        if [[ "$word" == "--" ]]; then
            break
        fi
        if __hpc_compose_flag_takes_value "$word"; then
            skip_next=1
            continue
        fi
        [[ "$word" == -* ]] && continue
        commands+=("$word")
    done
    printf '%s\n' "${commands[*]}"
}

__hpc_compose_dynamic_kind() {
    local command_path="$1"
    local flag="$2"
    case "$flag" in
        __HPC_COMPOSE_DYNAMIC_KIND_PLACEHOLDER__)
            printf '%s\n' "$command_path" >/dev/null
            ;;
    esac
}

__hpc_compose_dynamic_arg() {
    local flag="$1"
    local i
    for ((i = 1; i < COMP_CWORD; i++)); do
        case "${COMP_WORDS[i]}" in
            "$flag")
                if ((i + 1 < COMP_CWORD)); then
                    printf '%s\n' "${COMP_WORDS[$((i + 1))]}"
                    return
                fi
                ;;
            "$flag"=*)
                printf '%s\n' "${COMP_WORDS[i]#*=}"
                return
                ;;
            -f*)
                if [[ "$flag" == "-f" && "${COMP_WORDS[i]}" != "-f" ]]; then
                    printf '%s\n' "${COMP_WORDS[i]#-f}"
                    return
                fi
                ;;
        esac
    done
}

__hpc_compose_dynamic_values() {
    local kind="$1"
    local cur="$2"
    local file profile settings job_id
    local -a globals=() args=()
    file="$(__hpc_compose_dynamic_arg --file)"
    if [[ -z "$file" ]]; then
        file="$(__hpc_compose_dynamic_arg -f)"
    fi
    profile="$(__hpc_compose_dynamic_arg --profile)"
    settings="$(__hpc_compose_dynamic_arg --settings-file)"
    job_id="$(__hpc_compose_dynamic_arg --job-id)"
    [[ -n "$profile" ]] && globals+=(--profile "$profile")
    [[ -n "$settings" ]] && globals+=(--settings-file "$settings")
    args=(__complete-values --kind "$kind" --prefix "$cur")
    [[ -n "$file" ]] && args+=(--file "$file")
    [[ -n "$job_id" ]] && args+=(--job-id "$job_id")
    command hpc-compose "${globals[@]}" "${args[@]}" 2>/dev/null
}

_hpc-compose() {
    local cur prev command_path kind value
    cur="${COMP_WORDS[COMP_CWORD]}"
    prev="${COMP_WORDS[$((COMP_CWORD - 1))]}"
    command_path="$(__hpc_compose_dynamic_command)"
    kind="$(__hpc_compose_dynamic_kind "$command_path" "$prev")"
    if [[ -n "$kind" ]]; then
        COMPREPLY=()
        while IFS= read -r value; do
            COMPREPLY+=("$value")
        done < <(__hpc_compose_dynamic_values "$kind" "$cur")
        if ((${#COMPREPLY[@]} > 0)); then
            return 0
        fi
    fi
    _hpc-compose_static "$@"
}
