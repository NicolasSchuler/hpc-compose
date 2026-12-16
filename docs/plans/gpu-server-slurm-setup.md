# Dedicated GPU Server Slurm + Enroot/Pyxis + Apptainer Setup Plan (`<gpu-host>` / `ssh gpu`)

> **Target Host:** `<gpu-host>` (SSH alias `gpu`, user `<user>` — shared lab GPU server where the operator has root access and reboot control; existing accounts on port 22 must remain untouched).
> **Verified Hardware & OS (Dec 15, 2026):** Arch Linux (`6.18.67-1-lts` x86_64), Intel Core i9-14900KF (hybrid: 8 P-cores × 2 + 16 E-cores × 1 = **32 logical CPUs** across 24 physical cores), **64,123 MiB RAM**, **432 GiB free NVMe** on `/`, **NVIDIA GeForce RTX 4090** (`24,564 MiB` VRAM, 450 W limit, PCI `00000000:01:00.0`, driver `620.85.02`).
> **Verified Capabilities:** `cgroup2fs` active, `kernel.unprivileged_userns_clone=1`, `subuid`/`subgid` configured for `<user>`, `perf_event_paranoid=2`, `libnvidia-container 1.20.2-1` + `/usr/bin/nvidia-container-cli` + `/usr/bin/setcap` installed, unprivileged `nvmlDeviceGetTotalEnergyConsumption` (`ret=0`) and `nvmlDeviceGetPowerUsage` (`ret=0`) confirmed working.
> **Goal:** Stand up a clean, reversible, bare-metal single-node Slurm `26.05` cluster bound strictly to loopback (`127.0.0.1`), supporting **Enroot + Pyxis** (primary) and **Apptainer** (cross-backend check), real cgroup v2 GPU isolation and `job_<id>` cgroup paths for `hpc-compose` GPU attribution, real `sacct`/`sstat` accounting, and an **isolated optional 2FA/OTP SSH test endpoint** (`gpu-otp`, port `2222`) that never interferes with port 22 or other accounts.

---

## 0. Pre-Setup: System Update & Reboot (User-Executed First)

Before installing and configuring Slurm, bring Arch Linux and the NVIDIA kernel module/driver cleanly into sync and reboot:

```bash
# In root tmux session on <gpu-host>:
pacman -Syu
reboot
```

After reboot, reopen the root `tmux` session and verify:

```bash
uname -r
nvidia-smi -L
python3 -c 'import ctypes; l=ctypes.CDLL("libnvidia-ml.so.1"); assert l.nvmlInit_v2()==0; h=ctypes.c_void_p(); l.nvmlDeviceGetHandleByIndex_v2(0, ctypes.byref(h)); e=ctypes.c_ulonglong(); print("ret=", l.nvmlDeviceGetTotalEnergyConsumption(h, ctypes.byref(e)), "mj=", e.value); l.nvmlShutdown()'
```

Expected: `nvidia-smi -L` lists the RTX 4090 cleanly and `nvmlDeviceGetTotalEnergyConsumption` returns `ret= 0`.

---

## 1. Install Official Arch Packages

All core packages exist in Arch `extra`:

```bash
pacman -S --needed \
  slurm-llnl munge mariadb \
  apptainer \
  base-devel git curl jq parallel pigz rsync zstd libcap \
  squashfs-tools squashfuse fuse-overlayfs libmd libbsd \
  libpam-google-authenticator qrencode
```

**Verify Arch `slurm-llnl` paths and unit files immediately after install** (Arch packages Slurm with `--sysconfdir=/etc/slurm-llnl`):

```bash
pacman -Ql slurm-llnl | grep -E '(etc|systemd|tmpfiles|sysusers|include/slurm|lib/slurm|bin/slurmd)' | head -n 50
cat /usr/lib/systemd/system/slurmctld.service
cat /usr/lib/systemd/system/slurmd.service
cat /usr/lib/systemd/system/slurmdbd.service
```

> [!IMPORTANT]
> Confirm the exact `sysconfdir` (`/etc/slurm-llnl`), `SlurmUser` (`slurm`), `PIDFile` / `RuntimeDirectory` paths, and `Delegate=yes` on `slurmd.service` before writing config files in Phase 2. If `slurmd.service` lacks `Delegate=yes`, add a drop-in `/etc/systemd/system/slurmd.service.d/cgroup.conf` with `[Service]\nDelegate=yes`.

---

## 2. Configure Munge, MariaDB, `slurmdbd`, and Native Slurm 26.05

### 2.1 Munge Authentication Daemon

```bash
if [ ! -f /etc/munge/munge.key ]; then
  dd if=/dev/urandom bs=1 count=1024 of=/etc/munge/munge.key
  chown munge:munge /etc/munge/munge.key
  chmod 0400 /etc/munge/munge.key
fi
systemctl enable --now munge.service
munge -n | unmunge | head -n 5
```

### 2.2 Local-Only MariaDB for `slurmdbd`

Keep MariaDB bound strictly to `127.0.0.1` / local Unix socket (never exposed on the campus LAN), and size InnoDB logs `>= 128M` (MariaDB 13.1 defaults to `96M`; SchedMD recommends `>= 64M`):

```bash
mariadb-install-db --user=mysql --basedir=/usr --datadir=/var/lib/mysql

cat > /etc/my.cnf.d/90-slurm.cnf <<'EOF'
[mysqld]
bind-address = 127.0.0.1
innodb_buffer_pool_size = 512M
innodb_log_file_size = 128M
innodb_lock_wait_timeout = 900
EOF

systemctl enable --now mariadb.service
```

### 2.3 Provision Directories, `slurm_acct_db`, and `/etc/slurm-llnl/slurmdbd.conf`

Create Slurm spool/log directories **before** starting any Slurm daemon (note: `SlurmdUser=root` owns `/var/spool/slurm-llnl/d`, while `SlurmUser=slurm` owns `ctld` and logs), and write `slurmdbd.conf` (`0600 slurm:slurm`) directly from the same shell block that generates `SLURM_DB_PASS`:

```bash
mkdir -p /etc/slurm-llnl /var/spool/slurmctld /var/spool/slurmd /var/log/slurm-llnl
chown slurm:slurm /var/spool/slurmctld /var/log/slurm-llnl
chown root:root /var/spool/slurmd
chmod 0755 /var/spool/slurmctld /var/spool/slurmd /var/log/slurm-llnl

SLURM_DB_PASS="$(openssl rand -hex 24)"
mariadb <<SQL
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS 'slurm'@'localhost' IDENTIFIED BY '${SLURM_DB_PASS}';
CREATE USER IF NOT EXISTS 'slurm'@'127.0.0.1' IDENTIFIED BY '${SLURM_DB_PASS}';
GRANT ALL ON slurm_acct_db.* TO 'slurm'@'localhost';
GRANT ALL ON slurm_acct_db.* TO 'slurm'@'127.0.0.1';
FLUSH PRIVILEGES;
SQL

(
  umask 077
  cat > /etc/slurm-llnl/slurmdbd.conf <<EOF
AuthType=auth/munge
DbdHost=<gpu-host>
DbdAddr=127.0.0.1
DbdPort=6819
SlurmUser=slurm
DebugLevel=info
LogFile=/var/log/slurm-llnl/slurmdbd.log
PidFile=/run/slurmdbd/slurmdbd.pid
StorageType=accounting_storage/mysql
StorageHost=127.0.0.1
StoragePort=3306
StorageUser=slurm
StoragePass=${SLURM_DB_PASS}
StorageLoc=slurm_acct_db
EOF
)
chown slurm:slurm /etc/slurm-llnl/slurmdbd.conf
chmod 0600 /etc/slurm-llnl/slurmdbd.conf
unset SLURM_DB_PASS
```

*(Ensure `/run/slurm-llnl` matches Arch's `slurm-llnl` tmpfiles/unit `PIDFile=` paths verified in Section 1.)*

### 2.4 Hybrid CPU Topology Check (`slurmd -C`)

Because `<gpu-host>` has an **Intel Core i9-14900KF** (8 P-cores × 2 + 16 E-cores × 1 = 32 logical CPUs across 24 physical cores), naive `Sockets=1 CoresPerSocket=24 ThreadsPerCore=2` computes `48 != 32` and drains the node.

Run `slurmd -C` to inspect Slurm 26.05's detected hardware line. On `<gpu-host>` we configure the **16 P-core threads** (`CPUs=16 Boards=1 SocketsPerBoard=1 CoresPerSocket=8 ThreadsPerCore=2`) in `slurm.conf` below so Slurm allocations avoid hybrid P/E-core scheduling jitter (with `SelectTypeParameters=CR_CPU_Memory`). Before running measured GPU campaigns, also enable GPU persistence mode (`nvidia-smi -pm 1`) so per-tick `nvidia-smi` forks do not re-initialize NVML, and check `pacman -Ql slurm-llnl | grep acct_gather_energy` if evaluating Slurm's optional `acct_gather_energy/gpu` plugin:

```bash
slurmd -C
```

### 2.5 Write `/etc/slurm-llnl/slurm.conf`, `cgroup.conf`, and `gres.conf`

Write all three Slurm config files **before** starting `slurmdbd` and running `sacctmgr` (because `sacctmgr` reads `slurm.conf` to locate `slurmdbd`).

> [!IMPORTANT]
> Two host-specific details are critical here:
>
> 1. **`SlurmctldHost=<gpu-host>(127.0.0.1)`:** On `<gpu-host>`, `getent hosts <gpu-host>` returns the host LAN IP plus local container bridge IPs. Pinning `(127.0.0.1)` keeps Slurm RPCs strictly on loopback and matches `NodeAddr=127.0.0.1`.
> 2. **`CgroupJobIdPaths=yes` in `cgroup.conf`:** Slurm `26.05` changed default cgroup v2 job directories from `job_<JOBID>` to SLUID strings, which breaks `hpc-compose`'s `parse_cgroup_step()` (`src/job/stats.rs`) and causes per-service GPU attribution to fall back to `null`. Setting `CgroupJobIdPaths=yes` restores standard `job_<JOBID>` paths.

`/etc/slurm-llnl/slurm.conf`:

```ini
ClusterName=gpu
SlurmctldHost=<gpu-host>(127.0.0.1)
SlurmctldPort=6817
SlurmdPort=6818
SlurmUser=slurm
SlurmdUser=root
StateSaveLocation=/var/spool/slurmctld
SlurmdSpoolDir=/var/spool/slurmd
SlurmctldPidFile=/run/slurmctld/slurmctld.pid
SlurmdPidFile=/run/slurm/slurmd.pid
SlurmctldLogFile=/var/log/slurm-llnl/slurmctld.log
SlurmdLogFile=/var/log/slurm-llnl/slurmd.log

AuthType=auth/munge
ReturnToService=2

# Cgroup v2 process tracking, device/memory confinement, and step accounting
ProctrackType=proctrack/cgroup
TaskPlugin=task/cgroup,task/affinity
SelectType=select/cons_tres
SelectTypeParameters=CR_Core_Memory

# Real accounting via slurmdbd (required for sacct / status --verify / stats)
AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageHost=127.0.0.1
AccountingStoragePort=6819
AccountingStorageTRES=gres/gpu,gres/gpu:rtx4090
JobAcctGatherType=jobacct_gather/cgroup
JobAcctGatherFrequency=30

# GPU GRES
GresTypes=gpu

# Exact geometry from `slurmd -C` on i9-14900KF (8 P-cores x 2 = 16 threads, zero E-core jitter) + RTX 4090
NodeName=<gpu-host> NodeAddr=127.0.0.1 CPUs=16 Boards=1 SocketsPerBoard=1 CoresPerSocket=8 ThreadsPerCore=2 RealMemory=62000 Gres=gpu:rtx4090:1 State=UNKNOWN

# Default partition (no pam_slurm_adopt: non-Slurm SSH/Docker sessions stay untouched)
PartitionName=gpu Nodes=<gpu-host> Default=YES MaxTime=INFINITE State=UP
```

*(If `slurmd` reports a hardware-config mismatch on startup, adjust `RealMemory` or add `SlurmdParameters=config_overrides` based on `slurmd -C`.)*

`/etc/slurm-llnl/cgroup.conf`:

```ini
CgroupPlugin=cgroup/v2
CgroupJobIdPaths=yes
ConstrainCores=yes
ConstrainRAMSpace=yes
ConstrainDevices=yes
```

`/etc/slurm-llnl/gres.conf`:

```ini
AutoDetect=off
NodeName=<gpu-host> Name=gpu Type=rtx4090 File=/dev/nvidia0
```

### 2.6 Start `slurmdbd`, Register Cluster/User, and Start `slurmctld` + `slurmd`

```bash
# 1. Start slurmdbd first and wait for it to accept connections
systemctl enable --now slurmdbd.service
until sacctmgr -n show cluster >/dev/null 2>&1; do sleep 1; done

# 2. Register cluster, account, and user <user>
sacctmgr -i add cluster gpu
sacctmgr -i add account research Description="HPC Compose Evaluation" Organization="Lab"
sacctmgr -i add user <user> DefaultAccount=research AdminLevel=None

# 3. Start slurmctld and slurmd
systemctl enable --now slurmctld.service slurmd.service
```

### 2.7 Verify Bare-Metal Slurm, Cgroup Isolation, `sacct`, and `sstat`

Always use `sudo -iu <user>` (never bare `sudo -u <user>`, which preserves `HOME=/root` on Arch):

```bash
sinfo -N -l
scontrol show node <gpu-host>

# GPU granted when requested; denied by ConstrainDevices=yes when not requested
sudo -iu <user> srun --gres=gpu:1 nvidia-smi -L
sudo -iu <user> srun nvidia-smi -L || echo "Expected: denied without --gres=gpu:1"

# Verify cgroup path uses job_<id> (not SLUID) and sstat works on a live step
sudo -iu <user> srun --gres=gpu:1 bash -c 'cat /proc/self/cgroup; sleep 3'

# Verify sacct records generic + typed GPU TRES
sudo -iu <user> sacct -X --format=JobID,JobName,State,AllocTRES -S today
```

---

## 3. Install Enroot + Pyxis (Primary Container Backend) and Verify Apptainer

### 3.1 Build and Install NVIDIA Enroot (Latest Release Tag)

> [!IMPORTANT]
> `NVIDIA/enroot/Makefile` substitutes `@sysconfdir@` into the `enroot` script **during `make`**, not during `make install`. Pass `prefix=/usr/local sysconfdir=/etc` to **all three** targets (`make`, `make install`, `make setcap`). `make setcap` sets `cap_sys_admin` on `enroot-mksquashovlfs` and `enroot-aufs2ovlfs` so multi-layer OCI imports/whiteouts work cleanly under unprivileged userns.

```bash
mkdir -p /usr/local/src
git clone --recurse-submodules https://github.com/NVIDIA/enroot.git /usr/local/src/enroot
cd /usr/local/src/enroot
LATEST_ENROOT="$(git describe --tags --abbrev=0)"
git checkout "$LATEST_ENROOT"
git submodule update --init --recursive

make prefix=/usr/local sysconfdir=/etc
make install prefix=/usr/local sysconfdir=/etc
make setcap prefix=/usr/local sysconfdir=/etc
```

Create persistent NVMe cache/data directories and `tmpfiles.d` rules so `/run/enroot` survives reboots:

```bash
mkdir -p /var/cache/enroot/cache /var/cache/enroot/data /run/enroot
chmod 0755 /var/cache/enroot
chmod 1777 /var/cache/enroot/cache /var/cache/enroot/data /run/enroot

printf 'd /run/enroot 1777 root root -\n' > /etc/tmpfiles.d/enroot.conf
systemd-tmpfiles --create /etc/tmpfiles.d/enroot.conf
```

Configure `/etc/enroot/enroot.conf` (keep `ENROOT_MOUNT_HOME n` so host `~/.local/lib/python*` and `~/.ssh` never shadow container packages during benchmarks):

```ini
ENROOT_RUNTIME_PATH        /run/enroot/user-$(id -u)
ENROOT_CACHE_PATH          /var/cache/enroot/cache/user-$(id -u)
ENROOT_DATA_PATH           /var/cache/enroot/data/user-$(id -u)
ENROOT_TEMP_PATH           /tmp
ENROOT_SQUASH_OPTIONS      -comp zstd -exit-on-error
ENROOT_MOUNT_HOME          n
ENROOT_RESTRICT_DEV        y
ENROOT_ROOTFS_WRITABLE     y
```

Verify unprivileged Enroot + NVIDIA GPU hook (`98-nvidia.sh` + `nvidia-container-cli`) as `<user>`:

```bash
sudo -iu <user> enroot version
sudo -iu <user> bash -c '
  enroot import -o /var/cache/enroot/cache/test-cuda.sqsh docker://nvidia/cuda:12.4.1-base-ubuntu22.04
  enroot create --name test-cuda /var/cache/enroot/cache/test-cuda.sqsh
  enroot start --rw test-cuda nvidia-smi -L
  enroot remove -f test-cuda
  rm -f /var/cache/enroot/cache/test-cuda.sqsh
'
```

### 3.2 Build and Install NVIDIA Pyxis Against Slurm 26.05

> [!IMPORTANT]
> Pyxis must be compiled against the exact installed Slurm headers (`pacman -Ql slurm-llnl | grep spank.h`). Prefer the latest Pyxis release tag; if Slurm 26.05 changed any SPANK signatures, fall back to `main`.

```bash
git clone https://github.com/NVIDIA/pyxis.git /usr/local/src/pyxis
cd /usr/local/src/pyxis
LATEST_PYXIS="$(git describe --tags --abbrev=0)"
git checkout "$LATEST_PYXIS"

# Do NOT override CPPFLAGS on the command line (Pyxis's Makefile sets -D_GNU_SOURCE and -DPYXIS_VERSION there)
make
make install prefix=/usr/local
```

Wire Pyxis into Arch's `/etc/slurm-llnl/plugstack.conf` + drop-in directory (use `*.conf` glob, `container_scope=job` to avoid leaking named containers across jobs, and `0755 root:root` on `/run/pyxis` since `slurmstepd` initializes it as root):

```bash
mkdir -p /etc/slurm-llnl/plugstack.conf.d /run/pyxis
chmod 0755 /run/pyxis
printf 'd /run/pyxis 0755 root root -\n' > /etc/tmpfiles.d/pyxis.conf
systemd-tmpfiles --create /etc/tmpfiles.d/pyxis.conf

cat > /etc/slurm-llnl/plugstack.conf <<'EOF'
include /etc/slurm-llnl/plugstack.conf.d/*.conf
EOF

cat > /etc/slurm-llnl/plugstack.conf.d/pyxis.conf <<'EOF'
required /usr/local/lib/slurm/spank_pyxis.so runtime_path=/run/pyxis execute_entrypoint=0 container_scope=job sbatch_support=1
EOF

systemctl restart slurmctld.service slurmd.service
```

Verify Pyxis detection, GPU passthrough, and an actual CUDA context under `ConstrainDevices=yes`:

```bash
sudo -iu <user> srun --help | grep -F -- '--container-image'
sudo -iu <user> srun --gres=gpu:1 --container-image=nvidia/cuda:12.4.1-base-ubuntu22.04 nvidia-smi -L
# Also test a minimal CUDA context allocation (verifies /dev/nvidiactl, /dev/nvidia-uvm, and /dev/nvidia-caps/* under eBPF device filtering)
sudo -iu <user> srun --gres=gpu:1 --container-image=nvidia/cuda:12.4.1-runtime-ubuntu22.04 \
  python3 -c 'import ctypes; cu=ctypes.CDLL("libcuda.so.1"); assert cu.cuInit(0)==0; n=ctypes.c_int(); assert cu.cuDeviceGetCount(ctypes.byref(n))==0; print("cuda_devices=", n.value)'
```

### 3.3 Verify Apptainer (Secondary / Cross-Backend Verification)

```bash
sudo -iu <user> apptainer --version
sudo -iu <user> srun --gres=gpu:1 apptainer exec --nv docker://alpine:3.21 /bin/sh -c 'ls -l /dev/nvidia0'
```

---

## 4. Shared Cache Directory & `hpc-compose` Binary Setup

1. Create non-`/tmp` cache directory on NVMe (avoids `/tmp` and `$HOME` preflight warnings):

   ```bash
   mkdir -p /var/cache/hpc-compose
   chown <user>:<user> /var/cache/hpc-compose
   chmod 0750 /var/cache/hpc-compose
   ```

2. Install the Linux `x86_64` `hpc-compose` `v0.4.0` binary into `/usr/local/bin/hpc-compose` (so non-interactive SSH `--remote` sessions always find it on default `PATH`).
3. Verify cluster discovery, environment checks, and preflight:

   ```bash
   sudo -iu <user> hpc-compose doctor cluster-report --format json
   sudo -iu <user> hpc-compose doctor
   sudo -iu <user> hpc-compose preflight -f <your-spec.yaml>
   ```

   *(Note: `doctor cluster-report` probes Slurm version, partitions/GRES, MPI types, and `pyxis`/`enroot`/`apptainer` availability; `doctor` and `preflight` additionally verify `sstat`, `nvidia-smi`, and `/var/cache/hpc-compose` writability.)*

---

## 5. Optional Isolated 2FA / OTP Test Endpoint (`gpu-otp`, Port `2222`)

### Safety Constraints (Shared Lab Server)

- Preserve existing port-22 SSH authentication settings for other accounts on the shared server.
- `/etc/ssh/sshd_config` includes `/etc/ssh/sshd_config.d/*.conf` at the top, followed by `99-archlinux.conf` (`UsePAM yes`) and `Subsystem sftp` at the bottom. **NEVER put a `Match` block inside `/etc/ssh/sshd_config.d/*.conf`**, because `Match` does not terminate at EOF of an included file and breaks `UsePAM`/`Subsystem` for port 22.
- Because both `sshd.service` (port 22) and `sshd-otp.service` (port 2222) share `/etc/pam.d/sshd`, we must also append `Match User <user>` / `PasswordAuthentication no` at the **very end of `/etc/ssh/sshd_config`** so `<user>` cannot log in on port 22 via a TOTP-only password prompt.

### 5.1 Dedicated `sshd-otp.service` on Port `2222`

Create `/etc/ssh/sshd_otp_config` (no `Include /etc/ssh/sshd_config.d/*.conf`, listening ONLY on port `2222`, restricted strictly to `<user>`, requiring SSH key + TOTP):

```text
Port 2222
PidFile /run/sshd-otp.pid
HostKey /etc/ssh/ssh_host_ed25519_key
HostKey /etc/ssh/ssh_host_rsa_key

AllowUsers <user>
PermitRootLogin no
PubkeyAuthentication yes
AuthorizedKeysFile .ssh/authorized_keys
PasswordAuthentication no
KbdInteractiveAuthentication yes
AuthenticationMethods publickey,keyboard-interactive
UsePAM yes
LogLevel VERBOSE
MaxAuthTries 4
LoginGraceTime 30
PrintMotd no
Subsystem sftp /usr/lib/ssh/sftp-server
```

Validate syntax:

```bash
sshd -t -f /etc/ssh/sshd_otp_config
```

Create `/etc/systemd/system/sshd-otp.service` (matching Arch OpenSSH 10.6p2's `Type=notify-reload` unit):

```ini
[Unit]
Description=Isolated OpenSSH OTP Test Daemon (port 2222)
After=network.target sshdgenkeys.service sshd.service

[Service]
Type=notify-reload
ExecStart=/usr/bin/sshd -D -f /etc/ssh/sshd_otp_config
KillMode=process
Restart=on-failure
RestartSec=42s

[Install]
WantedBy=multi-user.target
```

### 5.2 User-Scoped PAM Guard + Port-22 Key-Only Lock for `<user>`

1. Back up `/etc/pam.d/sshd` and `/etc/ssh/sshd_config` before editing:

   ```bash
   cp -a /etc/pam.d/sshd /etc/pam.d/sshd.pre-hpc-otp.bak
   cp -a /etc/ssh/sshd_config /etc/ssh/sshd_config.pre-hpc-otp.bak
   ```

2. Initialize TOTP as `<user>` with `sudo -iu <user>` (writes `~<user>/.google_authenticator`, NOT `/root`):

   ```bash
   sudo -iu <user> google-authenticator -t -d -f -C -q -r 3 -R 30 -w 3 -Q NONE
   ```

   *(Save the QR code / secret key into your authenticator app.)*

3. Append `Match User <user>` strictly at the **very end of `/etc/ssh/sshd_config`** (after `Subsystem sftp`) so `<user>` is key-only on port 22 while other lab users remain untouched:

   ```text
   # Appended at the very end of /etc/ssh/sshd_config (after Subsystem sftp):
   Match User <user>
       PasswordAuthentication no
   ```

   Validate **both** `<user>` and another lab user before reloading port-22 `sshd`:

   ```bash
   sshd -t
   sshd -T -C user=<user> | grep -iE 'passwordauthentication|kbdinteractiveauthentication'
   # Replace <other-user> with an existing lab user from /home:
   sshd -T -C user=<other-user> | grep -iE 'passwordauthentication|kbdinteractiveauthentication'
   systemctl reload sshd.service
   ```

   Expected: `<user>` shows `passwordauthentication no` and `kbdinteractiveauthentication no`; `<other-user>` retains its existing port-22 authentication settings with `kbdinteractiveauthentication no`.

4. Update `/etc/pam.d/sshd`:

   ```pam
   #%PAM-1.0
   auth      required                                           pam_shells.so
   auth      requisite                                          pam_nologin.so
   # Leave all other lab users completely untouched (skip OTP rule -> normal system-remote-login):
   auth      [success=1 default=ignore]                         pam_succeed_if.so quiet user != <user>
   # For <user> (only reachable via keyboard-interactive on port 2222): OTP only, never fall through to Unix password:
   auth      [success=done new_authtok_reqd=done default=die]   pam_google_authenticator.so

   auth      include   system-remote-login
   account   include   system-remote-login
   password  include   system-remote-login
   session   include   system-remote-login
   ```

   **Trace of every auth path:**
   - *Other accounts (port 22):* `user != <user>` succeeds → `[success=1]` skips OTP → runs unchanged `system-remote-login`.
   - *`<user>` on port 22 (`ssh gpu`):* `PasswordAuthentication no` + `KbdInteractiveAuthentication no` → authenticates via `publickey` only → PAM `auth` is never invoked → instant key-only login, zero OTP prompt, zero TOTP-only downgrade.
   - *`<user>` on port 2222 (`ssh gpu-otp`):* `publickey` succeeds → `keyboard-interactive` invokes PAM `auth` → `user != <user>` fails (`default=ignore`) → `pam_google_authenticator.so` prompts `Verification code:` → valid TOTP returns `done` (no Unix password!), invalid TOTP returns `die`.

5. Enable `sshd-otp.service` (keep root tmux open while testing!):

   ```bash
   systemctl daemon-reload
   systemctl enable --now sshd-otp.service
   ```

6. Add laptop `~/.ssh/config` test alias (`cm-%C` stays safely under macOS's 86-byte Unix socket path limit):

   ```sshconfig
   Host gpu-otp
       HostName <same-host-as-gpu>
       User <user>
       Port 2222
       ControlMaster auto
       ControlPath ~/.ssh/cm-%C
       ControlPersist 10m
   ```

7. Verify 1-OTP session + 0-packet closed-socket guard (note `=` is required by `hpc-compose` CLI parsing for `--remote=<host>`):

   ```bash
   hpc-compose remote login --remote=gpu-otp
   hpc-compose remote status --remote=gpu-otp
   hpc-compose jobs list --remote=gpu-otp
   hpc-compose remote logout --remote=gpu-otp
   # Record `journalctl -u sshd-otp -n 20` on gpu, then run:
   hpc-compose jobs list --remote=gpu-otp --mux-only --format json
   # Confirm `reason_kind: "auth_required"` and 0 new lines in `journalctl -u sshd-otp`.
   ```

---

## 6. End-to-End Verification Checklist Before `v0.4.0` Tag & Campaigns

- [x] `sinfo -N -l` shows `<gpu-host>` `idle` with `gpu:rtx4090:1`, `16` P-core CPUs (`1:8:2`), `62000` MiB RAM.
- [x] `srun --gres=gpu:1 --container-image=nvidia/cuda:12.4.1-base-ubuntu22.04 nvidia-smi -L` and `libcuda.so.1` + `/dev/nvidia*` succeed via Pyxis/Enroot; `srun nvidia-smi -L` (no `--gres=gpu:1`) is denied (`No devices found.`) by cgroup `ConstrainDevices=yes`.
- [x] `/proc/self/cgroup` inside a Slurm step uses `job_<JOBID>/step_0` (confirming `CgroupJobIdPaths=yes` for `hpc-compose` GPU attribution), `sacct` records `AllocTRES=...,gres/gpu:rtx4090=1,gres/gpu=1`, and `sstat` returns live step metrics.
- [x] `hpc-compose doctor cluster-report`, `hpc-compose doctor` (11/11 passed), and `hpc-compose preflight -f <spec>` detect `pyxis` + `enroot` + `apptainer`, `sbatch`/`squeue`/`sacct`/`sstat`, `nvidia-smi`, and writable `/var/cache/hpc-compose`.
- [x] Short smoke run (Job `8`) with `x-slurm.metrics: [gpu, cpu, slurm]`, declarative `x-slurm.phases`, `status --verify` (`ok: true`, 0 errors/warnings), `stats --summary --by-phase` (`100%` phase telemetry uptime, `0.0150 Wh`, `conservation: ok`), and `jobs export --ro-crate --tarball --report` + `jobs export --verify` + `--offline --archive-root` replay all passed.
- [x] Optional `sshd-otp.service` (port `2222`) active and verified requiring `publickey` + `keyboard-interactive` (TOTP) for `<user>`, while port `22` stays key-only for `<user>` and leaves other accounts untouched.

---

## 7. Clean Teardown / Reversibility

Everything installed is cleanly reversible without affecting the host OS or other users:

```bash
# 1. Stop and disable all added services
systemctl disable --now sshd-otp.service slurmd.service slurmctld.service slurmdbd.service mariadb.service munge.service

# 2. Restore original PAM and sshd_config (if Section 5 was enabled)
cp -a /etc/pam.d/sshd.pre-hpc-otp.bak /etc/pam.d/sshd
cp -a /etc/ssh/sshd_config.pre-hpc-otp.bak /etc/ssh/sshd_config
sshd -t && systemctl reload sshd.service

# 3. Optionally remove drop-in tmpfiles/MariaDB/systemd files
rm -f /etc/systemd/system/sshd-otp.service /etc/ssh/sshd_otp_config \
      /etc/tmpfiles.d/enroot.conf /etc/tmpfiles.d/pyxis.conf \
      /etc/my.cnf.d/90-slurm.cnf
systemctl daemon-reload
```
