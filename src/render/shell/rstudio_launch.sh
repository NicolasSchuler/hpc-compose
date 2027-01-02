#!/bin/sh
set -eu
port="$1"
shift
auth_dir="$(mktemp -d "${TMPDIR:-/tmp}/hpc-compose-rstudio.XXXXXX")"
chmod 700 "$auth_dir"
printf '%s\n' "${PASSWORD:-}" >"$auth_dir/password"
chmod 600 "$auth_dir/password"
printf '%s\n' "${RSTUDIO_USER:-${USER:-$(id -un)}}" >"$auth_dir/username"
chmod 600 "$auth_dir/username"
cat >"$auth_dir/pam-helper" <<'EOF'
#!/bin/sh
set -eu
if [ "$#" -ne 1 ]; then exit 1; fi
helper_dir="$(dirname "$0")"
IFS= read -r expected_user <"$helper_dir/username" || exit 1
IFS= read -r expected_password <"$helper_dir/password" || exit 1
if [ -z "$expected_user" ] || [ -z "$expected_password" ]; then exit 1; fi
if [ "$1" != "$expected_user" ]; then exit 1; fi
IFS= read -r submitted || true
[ "$submitted" = "$expected_password" ]
EOF
chmod 700 "$auth_dir/pam-helper"
exec rserver \
  --www-address=0.0.0.0 \
  --www-port "$port" \
  --auth-none=0 \
  --auth-pam-helper-path="$auth_dir/pam-helper" \
  --server-user="$(id -un)" \
  --server-daemonize=0 \
  "$@"
