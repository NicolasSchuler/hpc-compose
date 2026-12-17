# Submit remotely

Start a job from your laptop and check it later from the same folder.
hpc-compose copies the project to a Linux [login node](glossary.md#login-node)
over SSH. The login node prepares the images and submits the job to Slurm.

> **Before you start** · You need the [CLI](installation.md) on your laptop,
> `ssh` and `rsync`, and an SSH login to the cluster. hpc-compose installs
> itself on the login node if it’s missing (see [step 2](#2-submit-one-job)).
> Step 1 stays on your laptop. Step 2 copies files to the login node and
> uses compute quota.

## 0. Set up SSH once

Give the cluster a short name in `~/.ssh/config` on your laptop. hpc-compose
reads the user, port, key and jump host from this file. Replace the values
with the ones from your site’s documentation.

```text
# ~/.ssh/config
Host login01
    HostName login.cluster.example.org
    User alice
    IdentityFile ~/.ssh/id_ed25519
    # Only if your site requires a jump host:
    # ProxyJump gateway.cluster.example.org
```

Check that it works. This should print the login node’s name.

```bash
ssh login01 hostname
```

If your login node asks for a one-time password at every connection, read
[that section](#one-time-password) before continuing.

To avoid typing the host each time, set it in `.hpc-compose/settings.toml` at
the project root (and optionally set `remote_dir` if your cluster `$HOME` quota
is small and you prefer staging on shared scratch). Then `--remote` with no
value uses it:

```toml
version = 1

[defaults]
login_host = "login01"
# Optional: stage remote copies on shared scratch instead of ~/.hpc-compose-remote
# remote_dir = "/cluster/shared/your-user/hpc-compose-remote"
```

Run `hpc-compose context` to confirm the selected `login_host`.

## 1. Preview the remote submission

Open the folder containing `compose.yaml`. Preview the job without connecting
to the cluster:

```bash
hpc-compose --offline plan -f compose.yaml --tree
```

Confirm the services, runtime backend, shared cache path, account,
[partition](glossary.md#partition), and time limit.

**Review what you’ll send.** The copy can include `.env` and files ignored
by Git. Add a `.hpcignore` file (using standard `rsync` patterns, one per line)
at the project root to keep private files or large local artifacts on your laptop:

```text
# .hpcignore
secrets/
.env
data/local-scratch/
*.sbatch
```

Arrange required [secrets](secrets.md), inputs, and variables on the login node.

<details>
<summary>Which files will be copied?</summary>

The copy starts at the folder containing `.hpc-compose/settings.toml`, or
the compose file’s folder if there are no project settings. Keep settings
at the project root if the job needs source files above the compose file.

Project settings and the cluster profile are copied. Tracked jobs, `.git`
and `target` stay behind. Add rsync exclusion patterns to `.hpcignore` at
the root of the copy for any private keys, local scripts containing
resolved secrets or other files you want to exclude.

</details>

## 2. Submit one job

Replace `login01` with your SSH alias or `user@host`. Pass `--detach` to submit
and return right away (omitting `--detach` keeps your terminal attached and
streams live line-mode output over SSH until the job ends or you press `Ctrl-C`):

```bash
hpc-compose up -f compose.yaml --remote=login01 --detach
```

*(Add `--format json` when scripting to inspect `job_id` and `tracking_persisted`.)*

What happens:

1. **hpc-compose checks the login node for the CLI.** By default
   (`--remote-install auto`), if it’s missing or older than your laptop’s
   version, hpc-compose downloads the matching release into
   `~/.local/bin` on the login node. This needs internet access from the
   login node.
2. **It copies the project** into `~/.hpc-compose-remote/` (or your configured `remote_dir`) on the login node with `rsync`.
3. **It runs `up` on the login node**, which prepares images and submits
   the job.

Save the printed job ID. With `--detach`, the command returns after submission
and you can close your terminal. If your connection drops mid-submit, check
`squeue --me` on the login node before submitting again — Slurm may have
already accepted the job.

**Files can be replaced or deleted in the remote copy.** Syncing makes the
remote copy match your laptop, so files that exist only in the remote copy
are deleted. hpc-compose lists those deletions and asks first. Decline if
you need them. In scripts or other non-interactive shells, add `-y` (`--yes`)
to confirm. Keep results and checkpoints outside `~/.hpc-compose-remote/`.

The remote folder name is the project folder name plus a short code made
from the local path, so two projects with the same folder name don’t share
a copy.

### Choose how the CLI gets onto the login node

| `--remote-install` | What happens on the login node |
| --- | --- |
| `auto` (default) | Installs the matching release into `~/.local/bin` if the CLI is missing or older |
| `never` | Never installs. Stops with an error if the CLI is missing or too old. |
| `force` | Always reinstalls the release |

Use `never` when the login node has no internet access or your site forbids
user-installed tools. Install a Linux build there yourself first (see
[Install the CLI](installation.md)), then submit with:

```bash
hpc-compose up -f compose.yaml --remote=login01 \
  --remote-install never --detach
```

The environment variable `HPC_COMPOSE_REMOTE_INSTALL` overrides the
command-line option, so check that it’s unset or set to the mode you want.

If your laptop build has uncommitted changes, `auto` installs the latest
release instead, which may not match. Copy a matching Linux build to
`~/.local/bin/hpc-compose` on the login node in that case.

## 3. Reconnect over SSH

Use the same local project path, settings and SSH destination. Replace
`12345` with your job ID. This queries the existing remote copy over SSH
without syncing files or submitting another job.

```bash
hpc-compose status -f compose.yaml \
  --remote=login01 --job-id 12345
```

`PENDING` means the job is waiting. Check the queue reason. Once services
start, read the last lines of their logs.

```bash
hpc-compose logs -f compose.yaml \
  --remote=login01 --job-id 12345 --lines 100
```

If the remote copy is missing, check the project path, CLI version and
profile you used to submit. A local dry run never creates a remote copy.
Avoid running `up` again to reconnect.

<a name="one-time-password"></a>

## If your login node asks for a one-time password

Some clusters ask for a one-time password (OTP) or second factor at every
SSH login. hpc-compose opens several SSH connections per command, so it
reuses one logged-in connection, called an SSH
[ControlMaster](glossary.md#controlmaster). You then type the code once per
session.

**1. Log in once.** This opens the shared connection and asks for your
password and code.

```bash
hpc-compose remote login --remote=login01
```

**2. Work as usual.** `up --remote`, `status --remote`, `logs --remote` and
the other remote commands reuse the open connection without asking again.

**3. Check the connection.** This looks only at the local connection file
and sends nothing over the network, so it never triggers a prompt.

```bash
hpc-compose remote status --remote=login01
```

**4. Close it when you’re done.**

```bash
hpc-compose remote logout --remote=login01
```

If `login_host` is set in your settings, you can leave out `--remote=login01`
in all three commands.

<details>
<summary>Use the same connection for plain <code>ssh</code>, <code>rsync</code> and tunnels</summary>

Add these lines to the host entry in `~/.ssh/config`. Every `ssh`, `scp`,
`rsync` and tunnel to that host then reuses one logged-in connection for
ten minutes after the last use.

```text
# ~/.ssh/config
Host login01
    ControlMaster auto
    ControlPath ~/.ssh/cm-%r@%h:%p
    ControlPersist 10m
```

The tunnel commands printed by `notebook`, `reach` and `pull` already
include these options.

If SSH reports that the ControlPath is too long, use the shorter form
`ControlPath ~/.ssh/cm-%C`.

To open the shared connection by hand, without hpc-compose, run:

```bash
ssh -fN login01
```

</details>

## Read Next

- [Troubleshoot SSH, staging and version errors](troubleshooting.md#remote-access)
- [Submit a job](runbook.md#submit-from-a-laptop)
- [Start a notebook or IDE](notebook.md)
- [Export results](export-results.md)
