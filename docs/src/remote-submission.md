# Submit remotely

Start a job from your laptop and check it later from the same folder.
hpc-compose copies the project to a Linux login node over SSH. The login
node prepares the images and submits the job to Slurm.

> **Before you start** · You need working SSH access, `rsync` and a matching
> [CLI installation](installation.md) on both machines. Step 1 stays on your
> laptop. Step 2 updates files on the login node and can use compute quota.

## 1. Preview the remote submission

Open the folder containing `compose.yaml`. Preview the job without connecting
to the cluster.

```bash
hpc-compose --offline plan -f compose.yaml --format json
```

In `runtime_plan`, check the services, runtime and cache path. Confirm the
account, partition and time limit. Use storage visible to both the login
and compute nodes.

**Review what you’ll send.** The copy can include `.env` and files ignored
by Git. Use `.hpcignore` to keep private files on your laptop. Arrange
required [secrets](secrets.md), inputs and variables on the login node.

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

Replace `login01` with your SSH alias or `user@host`. The command below
expects the CLI to be installed already. Check that
`HPC_COMPOSE_REMOTE_INSTALL` is unset or set to `never` because it overrides
the command-line option.

**Check the destination before submitting.** The remote copy is under
`~/.hpc-compose-remote/` by default. Syncing can replace changed files and
delete files present only in that copy. Keep results and checkpoints
outside it.

- **0.2.4** uses the project folder name for the remote copy. Two projects
  with the same folder name can share it. Deletions happen without a prompt.
- **Development build** adds a digest of the local path to the folder name.
  Review any proposed deletions and decline if you need those files.

When the transfer and resource request are approved, submit once.

```bash
hpc-compose up -f compose.yaml --remote=login01 \
  --remote-install never --detach --format json
```

Save the returned `job_id`. With `--detach`, the command returns after
submission. You can close the terminal. If the connection drops or
`tracking_persisted` is `false`, check the queue on the login node before
trying again. Slurm may have accepted the job.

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

## Read Next

- [Troubleshoot SSH, staging and version errors](troubleshooting.md#remote-access)
- [Review remote settings and installation options](runbook.md#remote-binary-and-connection)
- [Export results](export-results.md)
