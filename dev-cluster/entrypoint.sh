#!/usr/bin/env bash
# Boot one node of the hpc-compose local dev cluster, then stay alive so callers
# can `exec` into it. All nodes start from the same image; DEVCLUSTER_ROLE
# selects what runs in this container:
#
#   login    the Slurm controller (slurmctld), accounting (slurmdbd + MariaDB)
#            and sshd. Jobs are submitted here and never run here.
#   compute  slurmd only. Jobs run here.
#
# The boot path is covered by scripts/devcluster_e2e.sh and the CI dev-cluster
# workflow; see dev-cluster/README.md for scope and caveats.
set -euo pipefail

role="${DEVCLUSTER_ROLE:-}"
log() { printf '[devcluster:%s] %s\n' "$(hostname)" "$*"; }

case "$role" in
  login|compute) ;;
  *)
    log "DEVCLUSTER_ROLE must be 'login' or 'compute' (got '${role}')"
    exit 2
    ;;
esac

# --- cluster user -------------------------------------------------------------
# Jobs are submitted and run as an ordinary user, as on a real cluster. Slurm
# passes the uid between nodes, not the name, so the account needs the same uid
# everywhere, and that uid has to be able to write the project directory
# mounted at /workspace. Both hold when the uid is taken from the owner of
# /workspace, the same bind mount on every node. Where the engine presents the
# mount as owned by root (Colima does), the uid is 1000. DEVCLUSTER_USER_UID
# overrides both. A rootless engine also shows root as the owner, but there
# uid 1000 cannot write the mount; `scripts/devcluster.sh up` reports that.
cluster_user=researcher
create_cluster_user() {
  # A restarted container still has the account.
  if getent passwd "$cluster_user" >/dev/null; then
    return 0
  fi
  local uid="${DEVCLUSTER_USER_UID:-}" gid="" taken home="/home/$cluster_user"
  if [[ -z "$uid" ]]; then
    uid="$(stat -c '%u' /workspace)"
    gid="$(stat -c '%g' /workspace)"
    if [[ "$uid" == 0 ]]; then
      uid=1000
    fi
  fi
  if ! [[ "$uid" =~ ^[1-9][0-9]*$ ]]; then
    log "DEVCLUSTER_USER_UID must be a uid above 0 (got '$uid')"
    exit 2
  fi
  if [[ -z "$gid" || "$gid" == 0 ]]; then
    gid="$uid"
  fi
  if taken="$(getent passwd "$uid")"; then
    log "uid $uid belongs to the image's '${taken%%:*}' account; set DEVCLUSTER_USER_UID to a free uid that can write the project directory"
    exit 2
  fi
  if taken_group="$(getent group "$gid")" && [[ "${taken_group%%:*}" != "$cluster_user" ]]; then
    # Avoid silently adding the cluster user to an unrelated system group
    # (for example `staff` or `dialout` when host gid collides in the image).
    gid="$uid"
    if taken_group="$(getent group "$gid")" && [[ "${taken_group%%:*}" != "$cluster_user" ]]; then
      log "gid $gid belongs to the image's '${taken_group%%:*}' group; set DEVCLUSTER_USER_UID to a free uid/gid"
      exit 2
    fi
  fi
  getent group "$gid" >/dev/null || groupadd --gid "$gid" "$cluster_user"
  # --password '*': no password, but not a locked account, which sshd would
  # refuse even for key logins.
  useradd --uid "$uid" --gid "$gid" --home-dir "$home" --no-create-home \
    --shell /bin/bash --password '*' "$cluster_user"
  # /home is a volume all nodes share. The node that gets here first fills the
  # home directory; a volume left by a cluster with another uid is handed over.
  if mkdir "$home" 2>/dev/null; then
    cp -a /etc/skel/. "$home/"
    chown -R "$uid:$gid" "$home"
  elif [[ "$(stat -c '%u' "$home")" != "$uid" ]]; then
    chown -R "$uid:$gid" "$home"
  fi
  log "cluster user $cluster_user has uid $uid, gid $gid"
}
create_cluster_user

# --- munge authentication ---------------------------------------------------
# The key is part of the image (see Dockerfile), so every node holds the same
# one. munged only needs its runtime directories.
install -d -o munge -g munge -m 0755 /run/munge /var/lib/munge /var/log/munge
log "starting munged"
runuser -u munge -- /usr/sbin/munged

# --- spool, log and cache directories ---------------------------------------
install -d -m 0755 /var/spool/slurmctld /var/spool/slurmd /var/log/slurm
# The cache directory is a volume shared by all nodes; jobs need to write it.
# Sticky like /tmp, so the cluster user cannot remove what root keeps there.
cache_dir="${CACHE_DIR:-/var/cache/hpc-compose}"
install -d -m 1777 "$cache_dir"

# --- optional 2-node simulated GPU topology ----------------------------------
# By default only node2 carries simulated GPUs so `short` (node1) exercises
# CPU-only partition policy. Setting DEVCLUSTER_SIMGPU_NODES=all configures
# both node1 and node2 with two simgpu devices for 2-node GPU drills.
apply_simgpu_topology() {
  local mode="${DEVCLUSTER_SIMGPU_NODES:-node2}"
  case "$mode" in
    node2|"") return 0 ;;
    all)
      sed -i \
        -e 's|^NodeName=node1 .*|NodeName=node1 CPUs=4 RealMemory=2048 Feature=cpu,simgpu Gres=gpu:simgpu:2 State=UNKNOWN|' \
        -e 's|^PartitionName=gpu Nodes=node2 |PartitionName=gpu Nodes=node[1-2] |' \
        /etc/slurm/slurm.conf
      if ! grep -q '^NodeName=node1 ' /etc/slurm/gres.conf; then
        printf 'NodeName=node1 Name=gpu Type=simgpu File=/var/lib/simgpu/dev/simgpu[0-1]\n' \
          >>/etc/slurm/gres.conf
      fi
      ;;
    *)
      log "DEVCLUSTER_SIMGPU_NODES must be 'node2' or 'all' (got '${mode}')"
      exit 2
      ;;
  esac
}
apply_simgpu_topology

# --- job ids that do not restart at 1 ----------------------------------------
# A real cluster never hands out the same job id twice, and hpc-compose keeps
# per-job state under <project>/.hpc-compose/<job id>. A new cluster that
# started counting at 1 again would reuse the directories an earlier cluster
# left in the same project. The login node therefore picks a first job id from
# the clock when it boots a new cluster and publishes it on shared storage, so
# all nodes append the same line and their slurm.conf files stay identical.
first_job_id_file="$cache_dir/.devcluster-first-job-id"
if [[ "$role" == "login" ]] && ! grep -q '^FirstJobId=' /etc/slurm/slurm.conf; then
  rm -f "$first_job_id_file"
fi
set_first_job_id() {
  grep -q '^FirstJobId=' /etc/slurm/slurm.conf && return 0
  if [[ "$role" == "login" ]]; then
    printf '%s\n' "$(( $(date +%s) % 9000000 + 1000000 ))" >"$first_job_id_file"
  fi
  if [[ -s "$first_job_id_file" ]]; then
    printf 'FirstJobId=%s\n' "$(cat "$first_job_id_file")" >>/etc/slurm/slurm.conf
  fi
}

if [[ "$role" == "compute" ]]; then
  # Only the login node keeps the hpc-compose CLI. The batch script it renders
  # has to run on nodes that offer bash and the Slurm commands and nothing
  # else, and the end-to-end suite would fail if that ever stopped being true.
  rm -f /usr/local/bin/hpc-compose
  # slurmd keeps retrying on its own, but a node that starts after the
  # controller registers at once instead of after the next retry interval.
  log "waiting for the controller on the login node"
  for _ in $(seq 1 240); do
    grep -q 'is UP' < <(scontrol ping 2>/dev/null) && break
    sleep 0.5
  done
  set_first_job_id
  # --- compute node: simulated GPUs ------------------------------------------
  # gres.conf names the nodes with simulated GPUs and their device files, e.g.
  # File=/var/lib/simgpu/dev/simgpu[0-1]. slurmd wants each to be a device, so
  # they are links to /dev/null: that needs no privilege, unlike mknod. The
  # simulated nvidia-smi goes on PATH on such a node only, and jobs mark a GPU
  # as busy in the claims directory (see dev-cluster/simgpu/nvidia-smi).
  gpu_device_files="$(awk -v node="NodeName=$(hostname)" '
    $1 == node && /Name=gpu/ { for (i = 2; i <= NF; i++) if ($i ~ /^File=/) print substr($i, 6) }
  ' /etc/slurm/gres.conf)"
  if [[ -n "$gpu_device_files" ]]; then
    gpu_devices=0
    while IFS= read -r device; do
      install -d -m 0755 "$(dirname "$device")"
      ln -sfn /dev/null "$device"
      gpu_devices=$((gpu_devices + 1))
    done < <(scontrol show hostnames "$gpu_device_files")
    install -d -m 1777 /run/simgpu/claims
    ln -sf /usr/local/libexec/simgpu/nvidia-smi /usr/local/bin/nvidia-smi
    log "offering $gpu_devices simulated GPU(s)"
  fi
  log "starting slurmd"
  if ! slurmd; then
    log "slurmd failed to start; recent log:"
    tail -n 30 /var/log/slurm/slurmd.log 2>/dev/null || true
    exit 1
  fi
  log "compute node ready"
  exec tail -F /var/log/slurm/slurmd.log
fi

# --- login node: accounting (MariaDB + slurmdbd) ----------------------------
# Gives `sacct` real data so `up`/`status`/`stats` track jobs to a terminal
# state instead of degrading to "unknown".
install -d -o mysql -g mysql -m 0755 /var/lib/mysql /run/mysqld
if [[ ! -d /var/lib/mysql/mysql ]]; then
  log "initializing mariadb data dir"
  # --skip-test-db: no anonymous accounts. They would match local connections
  # before the slurm account does and lock slurmdbd out.
  if ! mariadb-install-db --user=mysql --datadir=/var/lib/mysql \
    --auth-root-authentication-method=normal --skip-test-db \
    >/var/log/slurm/mariadb-install.log 2>&1; then
    log "mariadb-install-db failed:"
    tail -n 30 /var/log/slurm/mariadb-install.log || true
    exit 1
  fi
fi
log "starting mariadb"
mariadbd --user=mysql --datadir=/var/lib/mysql \
  --socket=/run/mysqld/mysqld.sock >/var/log/slurm/mariadb.log 2>&1 &
for _ in $(seq 1 60); do
  mariadb-admin --socket=/run/mysqld/mysqld.sock ping >/dev/null 2>&1 && break
  sleep 0.5
done
log "provisioning slurm accounting database"
if ! mariadb --socket=/run/mysqld/mysqld.sock <<'SQL'
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS 'slurm'@'localhost' IDENTIFIED BY 'slurm';
GRANT ALL ON slurm_acct_db.* TO 'slurm'@'localhost';
FLUSH PRIVILEGES;
SQL
then
  log "could not provision the accounting database; recent mariadb log:"
  tail -n 30 /var/log/slurm/mariadb.log 2>/dev/null || true
  exit 1
fi
install -m 0600 -o root -g root /etc/slurm/slurmdbd.conf.in /etc/slurm/slurmdbd.conf
log "starting slurmdbd"
if ! slurmdbd; then
  log "slurmdbd failed to start; recent log:"
  tail -n 30 /var/log/slurm/slurmdbd.log 2>/dev/null || true
  exit 1
fi
# A new accounting database takes slurmdbd a while to set up on a slow host.
# Nothing below works before it answers, so give up loudly rather than fail
# later with a less obvious message.
dbd_ready=0
for _ in $(seq 1 120); do
  if sacctmgr -i show cluster >/dev/null 2>&1; then
    dbd_ready=1
    break
  fi
  sleep 0.5
done
if [[ "$dbd_ready" != 1 ]]; then
  log "slurmdbd did not answer within 60 s; recent log:"
  tail -n 30 /var/log/slurm/slurmdbd.log 2>/dev/null || true
  exit 1
fi
# Register the cluster with the dbd so accounting rows are attributed.
sacctmgr -i add cluster hpc-compose-dev >/dev/null 2>&1 || true

# --- login node: account and QOS ---------------------------------------------
# What a site keeps in its accounting database: the account the cluster user
# charges jobs to, and a `debug` QOS that runs one job per user at a time.
# slurmctld enforces both (AccountingStorageEnforce in slurm.conf). Each record
# is added only if missing, so a restarted container does not fail here.
accounting_has() {
  local entity="$1" field="$2" name="$3"
  grep -qx "$name" <<<"$(sacctmgr -nP show "$entity" "$name" format="$field" 2>/dev/null)"
}
log "provisioning account 'research' and QOS 'debug' for $cluster_user"
if ! {
  { accounting_has qos name debug \
    || sacctmgr -i add qos debug MaxJobsPerUser=1 MaxWall=00:10:00 >/dev/null; } \
  && { accounting_has account account research \
    || sacctmgr -i add account research Description="dev-cluster research account" \
         Organization=hpc-compose >/dev/null; } \
  && { accounting_has user user "$cluster_user" \
    || sacctmgr -i add user "$cluster_user" Account=research QOS=normal,debug \
         DefaultQOS=normal >/dev/null; }
}; then
  log "could not provision the account and QOS; recent slurmdbd log:"
  tail -n 30 /var/log/slurm/slurmdbd.log 2>/dev/null || true
  exit 1
fi

# --- login node: controller -------------------------------------------------
# slurmctld daemonizes and returns; surface its log on a startup failure so the
# container log shows the cause instead of the container silently exiting.
set_first_job_id
log "starting slurmctld (first job id: $(awk -F= '$1 == "FirstJobId" { print $2 }' /etc/slurm/slurm.conf))"
if ! slurmctld; then
  log "slurmctld failed to start; recent log:"
  tail -n 30 /var/log/slurm/slurmctld.log 2>/dev/null || true
  exit 1
fi

# --- login node: sshd for the remote-submit suites ---------------------------
# Key-only login for the cluster user; root cannot log in. No credentials are
# baked into the image: the remote-submit suites add their ephemeral public key
# to the user's ~/.ssh/authorized_keys after boot. Harmless when unused (the
# default exec-based suite never connects). `otp-sim enable` (see otp-sim.sh)
# can later switch this into a mode that also requires a one-time passcode,
# for the one-OTP ControlMaster suite; it stays key-only until then.
install -d -m 0755 /run/sshd
mkdir -p /etc/ssh/sshd_config.d
cat >/etc/ssh/sshd_config.d/devcluster.conf <<'SSHD'
PermitRootLogin no
PubkeyAuthentication yes
PasswordAuthentication no
SSHD
log "starting sshd"
/usr/sbin/sshd || log "sshd failed to start (remote-submit e2e unavailable)"

log "login node ready; the compute nodes register on their own"
exec tail -F /var/log/slurm/slurmctld.log
