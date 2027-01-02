
function __hpc_compose_dynamic_arg
    set -l flag $argv[1]
    set -l words (commandline -opc)
    set -l count_words (count $words)
    for i in (seq 1 $count_words)
        switch $words[$i]
            case $flag
                set -l next (math $i + 1)
                if test $next -le $count_words
                    printf '%s\n' $words[$next]
                    return
                end
            case "$flag=*"
                string replace -r "^$flag=" "" -- $words[$i]
                return
            case "-f*"
                if test "$flag" = "-f"; and test "$words[$i]" != "-f"
                    string replace -r "^-f" "" -- $words[$i]
                    return
                end
        end
    end
end

function __hpc_compose_dynamic_contains_command --argument-names wanted
    set -l words (commandline -opc)
    string match -q -- "* $wanted *" " $words "
end

function __hpc_compose_complete_values
    set -l kind $argv[1]
    set -l token (commandline -ct)
    set -l file (__hpc_compose_dynamic_arg --file)
    if test -z "$file"
        set file (__hpc_compose_dynamic_arg -f)
    end
    set -l profile (__hpc_compose_dynamic_arg --profile)
    set -l settings (__hpc_compose_dynamic_arg --settings-file)
    set -l job_id (__hpc_compose_dynamic_arg --job-id)
    set -l globals
    set -l args __complete-values --kind $kind --prefix "$token"
    if test -n "$profile"
        set globals $globals --profile "$profile"
    end
    if test -n "$settings"
        set globals $globals --settings-file "$settings"
    end
    if test -n "$file"
        set args $args --file "$file"
    end
    if test -n "$job_id"
        set args $args --job-id "$job_id"
    end
    command hpc-compose $globals $args 2>/dev/null
end
