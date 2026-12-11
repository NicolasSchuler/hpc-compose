#!/usr/bin/env bash
# End-to-end proof of the ONE-OTP-PER-SESSION property for the laptop thin client.
#
# Real cluster login nodes demand an OTP/2FA passcode per SSH session. hpc-compose
# copes by reusing a single authenticated connection via SSH ControlMaster
# multiplexing (CONTROL_MASTER_SSH_OPTS in src/commands/runtime/ssh_hint.rs), so a
# whole laptop session prompts only once. The remote-submit harness
# (devcluster_remote_e2e.sh) proves a real `up --remote` lands, but its login-node
# stand-in is key-only and never exercises the OTP/ControlMaster lifecycle.
#
# This harness closes that gap. It flips the stand-in into an OTP-requiring mode
# (publickey + an interactive second factor, counted by a pam_exec hook; see
# dev-cluster/otp-sim.sh), then drives a full multi-command laptop workflow:
#   up --remote (x2) -> status --remote -> artifacts --remote --tarball ->
#   diff --remote (pairwise + laptop-side --against-spec) ->
#   reach --remote --format json -> pull --remote --exported --format json ->
#   execute emitted rsync -> verify sha256sum -c
# and asserts EXACTLY ONE authentication occurs across all of it -- corroborated
# by the live ControlMaster socket and `ssh -O check`.
#
#   scripts/devcluster_otp_e2e.sh        boot (build if needed), run, assert
#   DEVCLUSTER_SKIP_BUILD=1 ...           reuse an existing image (CI prebuilds it)
#   DEVCLUSTER_E2E_DOWN=1 ...             tear the cluster down when finished
#   HPC_COMPOSE_BIN=/path/to/hpc-compose use a specific host binary
#
# Same host-backend scope and requirements as the other two dev-cluster
# harnesses.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
container="hpc-compose-devcluster"
work_dir="$repo_root/.tmp/devcluster-otp-e2e"
ssh_port="${DEVCLUSTER_SSH_PORT:-2222}"
# Per-run dir for the SSH ControlMaster socket, so the whole session multiplexes
# through our temp dir instead of the developer's real ~/.ssh (removed in the
# EXIT trap). Based under /tmp (not $TMPDIR): macOS $TMPDIR lives under a long
# /var/folders/... path that, plus the `cm-researcher@localhost:PORT` socket name and
# the random suffix ssh appends while opening the master, overruns the ~104-char
# sun_path limit. Below we inject `ControlPath=$ssh_ctl_dir/cm-%r@%h:%p` into
# HPC_COMPOSE_REMOTE_SSH_OPTS so the binary AND the manual corroboration probes
# share this exact one socket — the one-OTP-per-session assertion depends on
# every ssh invocation using an identical ControlPath.
ssh_ctl_dir="$(mktemp -d /tmp/hcdc-ssh.XXXXXX)"

red='\033[31m'; green='\033[32m'; bold='\033[1m'; reset='\033[0m'
note() { printf '%b==>%b %s\n' "$bold" "$reset" "$*"; }
pass() { printf '  %bok%b   %s\n' "$green" "$reset" "$*"; }
fail() { printf '  %bFAIL%b %s\n' "$red" "$reset" "$*" >&2; exit 1; }

# Pick the same engine the lifecycle wrapper would.
# shellcheck source=scripts/devcluster_engine.sh
source "$repo_root/scripts/devcluster_engine.sh"
devcluster_detect_engine || fail "no container engine with compose support"
engine="$DEVCLUSTER_ENGINE"
# inctr CMD...: run a command on the login node as the cluster user, the
# account the suite logs in with. asroot CMD...: administer the login node.
inctr() { "$engine" exec "${DEVCLUSTER_USER_EXEC[@]}" "$container" "$@"; }
asroot() { "$engine" exec --user root "$container" "$@"; }
login="$DEVCLUSTER_USER@localhost"
# The control socket the binary opens: the injected ControlPath expands
# %r@%h:%p to $login:$ssh_port under our per-run dir.
control_socket="$ssh_ctl_dir/cm-$login:$ssh_port"

# Resolve a host hpc-compose binary (same strategy as devcluster_remote_e2e.sh).
resolve_binary() {
  if [[ -n "${HPC_COMPOSE_BIN:-}" ]]; then
    [[ -x "$HPC_COMPOSE_BIN" ]] || fail "HPC_COMPOSE_BIN=$HPC_COMPOSE_BIN is not executable"
    printf '%s' "$HPC_COMPOSE_BIN"
    return 0
  fi
  local rel="$repo_root/target/release/hpc-compose"
  local dbg="$repo_root/target/debug/hpc-compose"
  local -a cands=("$rel" "$dbg")
  if [[ -x "$dbg" && ( ! -x "$rel" || "$dbg" -nt "$rel" ) ]]; then
    cands=("$dbg" "$rel")
  fi
  local cand
  for cand in "${cands[@]}"; do
    if [[ -x "$cand" ]] && "$cand" --version >/dev/null 2>&1; then printf '%s' "$cand"; return 0; fi
  done
  mkdir -p "$work_dir"
  if "$engine" cp "$container:/usr/local/bin/hpc-compose" "$work_dir/hpc-compose" 2>/dev/null \
    && [[ -x "$work_dir/hpc-compose" ]] \
    && "$work_dir/hpc-compose" --version >/dev/null 2>&1; then
    printf '%s' "$work_dir/hpc-compose"
    return 0
  fi
  fail "no runnable host hpc-compose binary; set HPC_COMPOSE_BIN or run 'cargo build'"
}

otp_count() { asroot otp-sim count 2>/dev/null | tr -d '[:space:]'; }
sshd_log_lines() { asroot otp-sim sshd-log-lines 2>/dev/null | tr -d '[:space:]'; }

assert_single_otp() {
  local label="$1" count
  count="$(otp_count)"
  [[ "$count" == 1 ]] \
    || fail "$label re-authenticated (OTP count now $count); ControlMaster not reused"
  pass "$label reused the master — still exactly 1 OTP authentication"
}

finish() {
  # Close the laptop's ControlMaster, restore key-only sshd, and drop all state.
  if [[ -S "$control_socket" ]]; then
    ssh -o ControlPath="$control_socket" -O exit "$login" >/dev/null 2>&1 || true
  fi
  rm -rf "$ssh_ctl_dir" 2>/dev/null || true
  inctr scancel --user="$DEVCLUSTER_USER" >/dev/null 2>&1 || true
  asroot otp-sim disable >/dev/null 2>&1 || true
  inctr bash -lc 'rm -rf ~/.hpc-compose-remote ~/.hpc-compose-remote-* /var/cache/hpc-compose/otp-export' >/dev/null 2>&1 || true
  inctr sh -c 'rm -f ~/.ssh/authorized_keys' >/dev/null 2>&1 || true
  rm -rf "$work_dir" 2>/dev/null || true
  if [[ "${DEVCLUSTER_E2E_DOWN:-0}" == "1" ]]; then
    note "Tearing the cluster down"
    "$repo_root/scripts/devcluster.sh" down >/dev/null
  fi
}

# --- 1. boot ---------------------------------------------------------------
note "Booting the dev cluster"
"$repo_root/scripts/devcluster.sh" up >/dev/null
trap finish EXIT

note "Waiting for the node to register idle"
idle=0
for _ in $(seq 1 90); do
  if grep -q '^idle' < <(inctr sinfo -h -o '%T' 2>/dev/null); then idle=1; break; fi
  sleep 1
done
[[ "$idle" == 1 ]] || fail "node did not reach 'idle' (check: scripts/devcluster.sh logs)"
pass "node is idle"

# --- 2. set up the OTP-requiring login-node stand-in -----------------------
mkdir -p "$work_dir/project"
key="$work_dir/id_devcluster"
rm -f "$key" "$key.pub" "$control_socket"
ssh-keygen -t ed25519 -N '' -f "$key" -q
"$engine" exec -i "${DEVCLUSTER_USER_EXEC[@]}" "$container" sh -c 'mkdir -p ~/.ssh && chmod 700 ~/.ssh && cat > ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys' < "$key.pub" \
  || fail "could not install the test public key in the container"

note "Enabling OTP/2FA simulation on the login-node stand-in"
"$engine" cp "$repo_root/dev-cluster/otp-sim.sh" "$container:/usr/local/bin/otp-sim" >/dev/null \
  || fail "could not sync otp-sim.sh into container"
asroot chmod 755 /usr/local/bin/otp-sim >/dev/null || fail "could not chmod otp-sim"
asroot otp-sim enable >/dev/null || fail "otp-sim enable failed"
pass "sshd now requires publickey + an interactive (OTP) second factor"

# Connection opts the binary appends to every ssh/rsync (host not in ~/.ssh/config).
# The explicit ControlPath redirects the binary's ControlMaster socket into our
# per-run temp dir (keeping it out of ~/.ssh). It comes FIRST in the binary's arg
# vector, so it wins ssh's first-value-wins order over the built-in
# ~/.ssh/cm-%r@%h:%p default. Crucially it is the SAME socket the manual probes
# below reference, so all of them share ONE master — the one-OTP property still
# holds. ControlMaster/ControlPersist are left to the binary's built-in defaults.
export HPC_COMPOSE_REMOTE_SSH_OPTS="-p $ssh_port -i $key -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ControlPath=$ssh_ctl_dir/cm-%r@%h:%p"
# Same connection opts as a bash array, for manual corroboration probes.
conn_opts=(-p "$ssh_port" -i "$key" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR)

note "Waiting for the OTP sshd to accept the interactive flow"
reachable=0
for _ in $(seq 1 30); do
  # ControlMaster=no + ControlPath=none: a throwaway one-off auth that neither
  # creates nor reuses any master socket (ControlPath=none also ignores a
  # developer ~/.ssh/config that matches localhost), so it can't be mistaken for
  # the session's first connection below.
  if ssh "${conn_opts[@]}" -o ControlMaster=no -o ControlPath=none "$login" true >/dev/null 2>&1; then
    reachable=1; break
  fi
  sleep 1
done
[[ "$reachable" == 1 ]] || fail "OTP sshd did not accept the publickey+keyboard-interactive flow"
pass "OTP login flow succeeds (publickey + interactive factor)"

# Negative control: a key-only (BatchMode) login MUST be rejected, proving the
# second factor is genuinely required and not silently bypassed.
if ssh "${conn_opts[@]}" -o ControlMaster=no -o ControlPath=none -o BatchMode=yes "$login" true >/dev/null 2>&1; then
  fail "publickey-only login succeeded; the OTP second factor is not being enforced"
fi
pass "publickey-only (no OTP) login is rejected — second factor enforced"

# Stage a dedicated local project copy so we can mutate it for laptop-side
# `diff --remote --against-spec` without touching tracked repo specs.
spec="$work_dir/project/compose.yaml"
cat >"$spec" <<'YAML'
name: otp-e2e-artifacts
runtime:
  backend: host
x-slurm:
  job_name: otp-e2e-artifacts
  time: "00:05:00"
  nodes: 1
  cpus_per_task: 1
  mem: 512M
  cache_dir: ${CACHE_DIR:-/var/cache/hpc-compose}
  artifacts:
    collect: on_success
    digests: true
    export_dir: ${CACHE_DIR:-/var/cache/hpc-compose}/otp-export/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/reports/**
    bundles:
      logs:
        paths:
          - /hpc-compose/job/reports/run.log
services:
  app:
    command:
      - /bin/sh
      - -lc
      - |
        set -eu
        reports="$$HPC_COMPOSE_JOB_DIR/reports"
        mkdir -p "$$reports"
        printf 'otp artifact report body\n' >"$$reports/r.txt"
        printf 'otp collected log line\n' >"$$reports/run.log"
        echo "otp-e2e artifacts produced"
YAML

# --- 3. drive a full multi-command laptop session over one ControlMaster ---
# Zero the counter AFTER readiness probing; the measured session starts clean.
asroot otp-sim reset >/dev/null
[[ ! -S "$control_socket" ]] || fail "a ControlMaster socket already exists before the session began"
pass "no ControlMaster socket yet (counter reset to $(otp_count))"

bin="$(resolve_binary)"
pass "using host binary: $bin"

# Step 3a: Zero-packet fail-closed 2FA/OTP guard BEFORE opening any ControlMaster socket.
note "Command 0: zero-packet remote status & mux-only poll with no ControlMaster socket"
sshd_before="$(sshd_log_lines)"
remote_status_unauth="$work_dir/remote-status-unauth.json"
"$bin" remote status --remote="$login" --format json >"$remote_status_unauth" \
  || fail "remote status (unauthenticated) failed"
python3 - "$remote_status_unauth" "$login" <<'PY' || fail "remote status unauth JSON contract failed"
import json, sys
data = json.loads(open(sys.argv[1]).read())
assert data["schema_version"] == 1, data
assert len(data["sessions"]) == 1, data
s = data["sessions"][0]
assert s["login_host"] == sys.argv[2], s
assert s["authenticated"] is False, s
assert s["session_state"] == "auth_required", s
assert s["freshness"] == "auth_required", s
PY

mux_settings="$work_dir/settings.toml"
cat >"$mux_settings" <<TOML
[profiles.otp]
login_host = "localhost"
login_user = "$DEVCLUSTER_USER"
TOML
mux_poll_out="$work_dir/mux-poll.json"
"$bin" jobs list --settings-file "$mux_settings" --all-profiles --mux-only --format json >"$mux_poll_out" \
  || fail "jobs list --all-profiles --mux-only failed"
python3 - "$mux_poll_out" <<'PY' || fail "mux-only poll JSON contract failed"
import json, sys
data = json.loads(open(sys.argv[1]).read())
assert data["schema_version"] == 1, data
assert len(data["profile_results"]) == 1, data
p = data["profile_results"][0]
assert p["profile"] == "otp", p
assert p["status"] == "unreachable", p
assert p["reason_kind"] == "auth_required", p
assert p["freshness"] == "auth_required", p
PY

bar_bin="$repo_root/companions/hpc-compose-bar/target/debug/hpc-compose-bar"
if [[ -x "$bar_bin" ]]; then
  bar_cfg="$work_dir/bar-cfg"
  bar_state="$work_dir/bar-state"
  mkdir -p "$bar_cfg" "$bar_state"
  cat >"$bar_cfg/config.toml" <<TOML
hpc_compose_bin = "$bin"
TOML
  cat >"$bar_cfg/projects.toml" <<TOML
[[projects]]
alias = "otp-proj"
project_root = "$work_dir/project"
profile = "otp"
remote = "$login"
notify_email_configured = true
TOML
  bar_unauth_json="$work_dir/bar-unauth.json"
  "$bar_bin" --config-dir "$bar_cfg" --state-dir "$bar_state" poll --json >"$bar_unauth_json" \
    || fail "hpc-compose-bar poll (unauthenticated) failed"
  python3 - "$bar_unauth_json" <<'PY' || fail "hpc-compose-bar unauth snapshot contract failed"
import json, sys
data = json.loads(open(sys.argv[1]).read())
assert data["schema_version"] == 1, data
assert data["fleet_freshness"] == "auth_required", data
assert data["sessions"][0]["freshness"] == "auth_required", data
PY
fi

sshd_after="$(sshd_log_lines)"
[[ "$sshd_after" == "$sshd_before" ]] \
  || fail "zero-packet mux-only poll added lines to /var/log/sshd.log (before=$sshd_before after=$sshd_after)"
[[ "$(otp_count)" == "0" ]] \
  || fail "zero-packet mux-only poll triggered OTP auth (count=$(otp_count))"
pass "zero-packet 2FA guard PROVEN: 0 new sshd log lines and 0 OTP prompts without master socket"

# Command 1: real `up --remote` submit #1 (mkdir + rsync + delegate = 3 SSH calls, 1 auth).
note "Command 1: up --remote (first artifact-producing run)"
up1_output="$work_dir/up1.out"
status=0
"$bin" up --remote="$login" -f "$spec" --watch-mode line >"$up1_output" 2>&1 || status=$?
sed 's/^/    | /' "$up1_output"
[[ "$status" == 0 ]] || fail "up --remote (#1) exited $status"
grep -q 'Submitted batch job' "$up1_output" || fail "no remote sbatch submission found (#1)"
job1="$(grep -oE 'Submitted batch job [0-9]+' "$up1_output" | head -n1 | grep -oE '[0-9]+')"
[[ -n "$job1" ]] || fail "could not parse remote job id #1"
grep -Eq 'final state:[[:space:]]+COMPLETED' "$up1_output" || fail "remote job #1 did not reach COMPLETED"
grep -q 'only prompts on the first connection' "$up1_output" \
  || fail "up --remote did not print the OTP/ControlMaster multiplexing note"
assert_single_otp "command 1 (up --remote #1, job $job1)"
[[ -S "$control_socket" ]] || fail "ControlMaster socket was not created at $control_socket"
ssh "${conn_opts[@]}" -o ControlPath="$control_socket" -O check "$login" >/dev/null 2>&1 \
  || fail "ssh -O check did not find a live master after command 1"
pass "ControlMaster socket is live ($control_socket)"

# Command 2: second `up --remote` run so pairwise `diff --remote` compares two real runs.
note "Command 2: up --remote (second run for pairwise diff)"
up2_output="$work_dir/up2.out"
status=0
"$bin" up --remote="$login" -f "$spec" --watch-mode line >"$up2_output" 2>&1 || status=$?
[[ "$status" == 0 ]] || { sed 's/^/    | /' "$up2_output" >&2; fail "up --remote (#2) exited $status"; }
job2="$(grep -oE 'Submitted batch job [0-9]+' "$up2_output" | head -n1 | grep -oE '[0-9]+')"
[[ -n "$job2" ]] || fail "could not parse remote job id #2"
grep -Eq 'final state:[[:space:]]+COMPLETED' "$up2_output" || fail "remote job #2 did not reach COMPLETED"
assert_single_otp "command 2 (up --remote #2, job $job2)"

# Command 3: status --remote --format json.
note "Command 3: status --remote"
status_output="$work_dir/status.json"
status_err="$work_dir/status.err"
"$bin" status --remote="$login" --format json -f "$spec" --job-id "$job2" >"$status_output" 2>"$status_err" \
  || { sed 's/^/    | /' "$status_err" >&2; sed 's/^/    | /' "$status_output" >&2; fail "remote status failed"; }
grep -q "\"job_id\": \"$job2\"" "$status_output" || fail "remote status did not report job $job2"
assert_single_otp "command 3 (status --remote)"

# Command 4: artifacts --remote --tarball (emits bundles, tarballs, and .sha256 sidecars).
note "Command 4: artifacts --remote --tarball"
artifacts_output="$work_dir/artifacts.out"
"$bin" artifacts --remote="$login" -f "$spec" --job-id "$job2" --tarball >"$artifacts_output" 2>&1 \
  || { sed 's/^/    | /' "$artifacts_output" >&2; fail "artifacts --remote --tarball failed"; }
assert_single_otp "command 4 (artifacts --remote --tarball)"

# Command 5: pairwise diff --remote.
note "Command 5: diff --remote (pairwise)"
diff_pair_output="$work_dir/diff-pair.out"
"$bin" diff --remote="$login" "$job1" "$job2" -f "$spec" >"$diff_pair_output" 2>&1 \
  || { sed 's/^/    | /' "$diff_pair_output" >&2; fail "pairwise diff --remote failed"; }
grep -q "$job1 -> $job2" "$diff_pair_output" \
  || { sed 's/^/    | /' "$diff_pair_output" >&2; fail "pairwise diff --remote missing header"; }
assert_single_otp "command 5 (diff --remote pairwise)"

# Command 6: laptop-side diff --remote --against-spec (must fetch snapshot read-only
# and detect an un-uploaded local edit without re-authenticating or clobbering remote).
note "Command 6: diff --remote --against-spec (laptop-side local edit check)"
spec_edited="$work_dir/project/compose.edited.yaml"
sed 's/mem: 512M/mem: 1G/' "$spec" >"$spec_edited"
diff_spec_output="$work_dir/diff-spec.out"
"$bin" diff --remote="$login" --against-spec --job-id "$job2" -f "$spec_edited" >"$diff_spec_output" 2>&1 \
  || { sed 's/^/    | /' "$diff_spec_output" >&2; fail "diff --remote --against-spec failed"; }
if ! grep -q '512M' "$diff_spec_output" || ! grep -q '1G' "$diff_spec_output"; then
  sed 's/^/    | /' "$diff_spec_output" >&2
  fail "diff --remote --against-spec did not detect local 512M -> 1G change"
fi
assert_single_otp "command 6 (diff --remote --against-spec)"

# Command 7: reach --remote --format json (resolves compute node remotely, formats laptop SSH command).
note "Command 7: reach --remote --format json"
reach_output="$work_dir/reach.json"
reach_err="$work_dir/reach.err"
"$bin" reach --remote="$login" app --port 8080 --job-id "$job2" --format json -f "$spec" >"$reach_output" 2>"$reach_err" \
  || { sed 's/^/    | /' "$reach_err" >&2; sed 's/^/    | /' "$reach_output" >&2; fail "reach --remote failed"; }
python3 - "$reach_output" "$job2" "$ssh_ctl_dir" "$login" <<'PY' || fail "reach --remote JSON contract failed"
import json, sys

data = json.loads(open(sys.argv[1]).read())
assert data["job_id"] == sys.argv[2], data
assert data["login_host"] == sys.argv[4], data
assert data["remote_port"] == 8080, data
assert data.get("compute_node"), f"expected resolved compute_node: {data}"
assert sys.argv[3] in data["ssh_command"], f"expected ControlPath in ssh_command: {data}"
assert sys.argv[4] in data["ssh_command"], data
PY
assert_single_otp "command 7 (reach --remote --format json)"

# Command 8: pull --remote --exported --format json -> execute emitted rsync -> sha256sum -c!
note "Command 8: pull --remote --exported -> execute emitted rsync -> verify sha256sum -c"
pull_output="$work_dir/pull.json"
pull_err="$work_dir/pull.err"
pulled_dir="$work_dir/pulled"
mkdir -p "$pulled_dir"
"$bin" pull --remote="$login" --exported --into "$pulled_dir" --job-id "$job2" --format json -f "$spec" >"$pull_output" 2>"$pull_err" \
  || { sed 's/^/    | /' "$pull_err" >&2; sed 's/^/    | /' "$pull_output" >&2; fail "pull --remote --exported failed"; }
rsync_cmd="$(python3 - "$pull_output" "$job2" <<'PY'
import json, sys
data = json.loads(open(sys.argv[1]).read())
assert data["job_id"] == sys.argv[2], data
assert data.get("exported") is True, data
assert data["files"] >= 1, data
print(data["suggested_command"])
PY
)" || fail "pull --remote --exported JSON contract failed"
assert_single_otp "command 8a (pull --remote --exported --format json)"

# Execute the EXACT suggested rsync command verbatim over the shared ControlMaster!
bash -euo pipefail -c "$rsync_cmd" \
  || fail "executing emitted pull rsync command failed: $rsync_cmd"
assert_single_otp "command 8b (executed emitted rsync command)"

# Verify checksums of every pulled bundle + tarball using the .sha256 sidecars,
# and confirm the named `logs` bundle actually carried reports/run.log.
if command -v sha256sum >/dev/null 2>&1; then
  (cd "$pulled_dir" && sha256sum -c _hpc-compose/bundles/default.sha256 && sha256sum -c _hpc-compose/bundles/logs.sha256) \
    || fail "sha256sum -c verification failed on pulled artifacts"
else
  (cd "$pulled_dir" && shasum -a 256 -c _hpc-compose/bundles/default.sha256 && shasum -a 256 -c _hpc-compose/bundles/logs.sha256) \
    || fail "shasum -a 256 -c verification failed on pulled artifacts"
fi
grep -qF 'otp collected log line' "$pulled_dir/bundles/logs/reports/run.log" \
  || fail "pulled named bundle 'logs' is missing expected reports/run.log payload"
pass "pulled artifacts + tarballs + named bundle passed SHA-256 sidecar verification"

# Command 9: remote status (authenticated) + events --remote + remote logout over the SAME 1-OTP session.
note "Command 9: remote status (authenticated), events --remote, and remote logout"
remote_status_auth="$work_dir/remote-status-auth.json"
"$bin" remote status --remote="$login" --format json >"$remote_status_auth" \
  || fail "remote status (authenticated) failed"
python3 - "$remote_status_auth" <<'PY' || fail "remote status auth JSON contract failed"
import json, sys
data = json.loads(open(sys.argv[1]).read())
assert data["sessions"][0]["authenticated"] is True, data
assert data["sessions"][0]["session_state"] == "authenticated", data
PY
assert_single_otp "command 9a (remote status authenticated)"

events_output="$work_dir/events.json"
"$bin" events --remote="$login" -f "$spec" --job-id "$job2" --format json >"$events_output" \
  || fail "events --remote failed"
python3 - "$events_output" "$job2" <<'PY' || fail "events --remote JSON contract failed"
import json, sys
data = json.loads(open(sys.argv[1]).read())
assert data["schema_version"] == 1, data
assert data["job_id"] == sys.argv[2], data
assert data["present"] is True, data
kinds = [e["kind"] for e in data["events"]]
assert "job.started" in kinds and "job.finished" in kinds, kinds
PY
assert_single_otp "command 9b (events --remote)"

logout_output="$work_dir/logout.json"
"$bin" remote logout --remote="$login" --format json >"$logout_output" \
  || fail "remote logout failed"
python3 - "$logout_output" <<'PY' || fail "remote logout JSON contract failed"
import json, sys
data = json.loads(open(sys.argv[1]).read())
assert data["schema_version"] == 1, data
assert data["sessions"][0]["closed"] is True, data
PY
[[ ! -S "$control_socket" ]] || fail "ControlMaster socket still exists after remote logout"
assert_single_otp "command 9c (remote logout)"

# --- 4. final assertion ----------------------------------------------------
final="$(otp_count)"
[[ "$final" == 1 ]] \
  || fail "expected EXACTLY ONE OTP authentication across the whole session, got $final"
note "One-OTP-per-session PROVEN: full laptop workflow (up x2, status, artifacts --tarball, diff pairwise & --against-spec, reach, pull --exported + rsync + sha256), $final authentication"
pass "the entire laptop session authenticated exactly once"

# Socket teardown, sshd restore, and any requested down run in the EXIT trap.
