
__hpc_compose_flag_takes_value() {
    case "$1" in
        __HPC_COMPOSE_VALUE_FLAGS__) return 0 ;;
        *) return 1 ;;
    esac
}

__hpc_compose_dynamic_command() {
    local -a commands
    local word skip_next
    for word in "${words[@]:1:$((CURRENT - 2))}"; do
        if [[ -n "$skip_next" ]]; then
            skip_next=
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
    print -r -- "${commands[*]}"
}

__hpc_compose_dynamic_kind() {
    local command_path="$1"
    local flag="$2"
    case "$flag" in
        __HPC_COMPOSE_DYNAMIC_KIND_PLACEHOLDER__)
            print -r -- "$command_path" >/dev/null
            ;;
    esac
}

__hpc_compose_zsh_arg() {
    local flag="$1"
    local i=1
    while ((i < CURRENT)); do
        case "${words[i]}" in
            "$flag")
                if ((i + 1 < CURRENT)); then
                    print -r -- "${words[$((i + 1))]}"
                    return
                fi
                ;;
            "$flag"=*)
                print -r -- "${words[i]#*=}"
                return
                ;;
            -f*)
                if [[ "$flag" == "-f" && "${words[i]}" != "-f" ]]; then
                    print -r -- "${words[i]#-f}"
                    return
                fi
                ;;
        esac
        ((i++))
    done
}

__hpc_compose_zsh_values() {
    local kind="$1"
    local file profile settings job_id
    local -a globals args
    file="$(__hpc_compose_zsh_arg --file)"
    if [[ -z "$file" ]]; then
        file="$(__hpc_compose_zsh_arg -f)"
    fi
    profile="$(__hpc_compose_zsh_arg --profile)"
    settings="$(__hpc_compose_zsh_arg --settings-file)"
    job_id="$(__hpc_compose_zsh_arg --job-id)"
    [[ -n "$profile" ]] && globals+=(--profile "$profile")
    [[ -n "$settings" ]] && globals+=(--settings-file "$settings")
    args=(__complete-values --kind "$kind" --prefix "$PREFIX")
    [[ -n "$file" ]] && args+=(--file "$file")
    [[ -n "$job_id" ]] && args+=(--job-id "$job_id")
    command hpc-compose "${globals[@]}" "${args[@]}" 2>/dev/null
}

_hpc-compose() {
    local prev command_path kind
    prev="${words[$((CURRENT - 1))]}"
    command_path="$(__hpc_compose_dynamic_command)"
    kind="$(__hpc_compose_dynamic_kind "$command_path" "$prev")"
    if [[ -n "$kind" ]]; then
        local -a values
        values=("${(@f)$(__hpc_compose_zsh_values "$kind")}")
        # Empty output splits into one empty word; drop it so no candidates
        # falls back to the static completions below.
        values=(${(@)values:#})
        if ((${#values} > 0)); then
            compadd -- "${values[@]}"
            return
        fi
    fi
    _hpc-compose_static "$@"
}
