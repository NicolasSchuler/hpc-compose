# Work interactively

Sometimes you want to try commands by hand instead of writing a full batch
job first. This page shows four commands for that.

| You want to… | Use |
| --- | --- |
| Reserve compute nodes and run several test commands in a row | [`alloc`](#reserve-nodes-with-alloc), then [`run`](#run-a-command-in-a-service) |
| Run one command in a service’s container | [`run`](#run-a-command-in-a-service) |
| Open a shell next to a service of a running job | [`shell`](#open-a-shell) |
| Restart one service of a running job without ending the job | [`restart`](#restart-a-service) |

All four use real compute time. Replace `app`, `api` and `12345` below with
your own service names and job ID. If you want a browser-based JupyterLab or VS Code session instead of a terminal shell, use [Start a notebook or IDE](notebook.md). When your commands work, put them in your `compose.yaml` and [submit a job](runbook.md).

## Reserve nodes with `alloc`

`alloc` asks Slurm for an [allocation](glossary.md#allocation): a set of
compute nodes reserved for you for a while. It uses the `slurm` section of
your spec (account, [partition](glossary.md#partition), time, GPUs) and
prepares the images first.

```bash
hpc-compose alloc -f compose.yaml
```

What you’ll see:

1. Image preparation, if an image isn’t cached yet.
2. `opening Slurm allocation with salloc`, then a wait while Slurm finds
   free nodes. On a busy cluster this can take a while.
3. A new shell prompt. You are now inside the allocation.

Inside the allocation, use `run` to start services on the reserved nodes
(next section). The nodes stay reserved until you leave the shell.

```bash
exit
```

Leaving the shell ends the allocation and frees the nodes (your allocation also ends if your SSH session disconnects, unless you run `alloc` inside `tmux` or `screen`). You can tell you are inside an active `alloc` shell because `echo $SLURM_JOB_ID` prints your allocation job ID. Exit when you are done, because the time counts against your quota even while idle.

To run a single command instead of a shell, put it after `--`. The
allocation ends when the command finishes.

```bash
hpc-compose alloc -f compose.yaml -- \
  bash -lc 'hpc-compose run app -- python -m pytest'
```

## Run a command in a service

`run` starts one service’s container with its image, environment, mounts
and working directory, and runs your command in place of the service’s
normal command. Put your command after `--`.

```bash
hpc-compose run -f compose.yaml app -- python -m pytest
```

- **Inside an `alloc` shell**, `run` starts the command on the reserved
  nodes as a Slurm [step](glossary.md#job-step). It prints
  `started in the active allocation`, and the output appears in your
  terminal. Run it as often as you like. No new job is queued.
- **Outside an allocation**, `run` submits a new one-off batch job, waits
  for it to start and shows its output. Each call waits in the queue again.

To get an interactive shell in the container, run `bash` as the command.

```bash
hpc-compose run -f compose.yaml app -- bash
```

## Open a shell

**Next to a running service.** This opens a shell on the same compute node,
with the same image, mounts and environment as the service. It runs beside
the service; it doesn’t attach to the service’s own process.

```bash
hpc-compose shell -f compose.yaml --service api --job-id 12345
```

Type `exit` to leave. The job and the service keep running. The job must be
`RUNNING`; if it’s still waiting in the queue, the command tells you to try
again later.

**In a fresh container.** This asks Slurm for a small new job and opens a
shell in any image (prefix registry images with `docker://` on the command line; `compose.yaml` adds that prefix for you automatically). Add resources such as `--gpus 1` or `--time 00:30:00` if needed.

```bash
hpc-compose shell --image docker://ubuntu:24.04
```

To run one command instead of a shell, put it after `--`, for example
`-- nvidia-smi`.

## Restart a service

`restart` asks the running job to stop and start one service again. The
job and the other services keep running. Use it after changing a file that
the service reads at startup.

```bash
hpc-compose restart -f compose.yaml worker --wait --job-id 12345
```

With `--wait`, the command waits until the job confirms, then prints a line
starting with `Restarted service(s) worker`. By default it waits up to 30
seconds; change this with `--timeout 60s`. Use `--all` to restart every
service.

The [watch view](watch.md) can also restart a service with a key press.

## From a laptop

If you [submitted remotely](remote-submission.md), add `--remote` to
`shell --service` and `restart` to run them on the login node over SSH.

```bash
hpc-compose restart --remote -f compose.yaml worker --wait
```

`alloc` and `run` don’t take `--remote`. Log in to the login node and run
them there.

## Related Docs

- [Submit a job](runbook.md)
- [Watch services and logs](watch.md)
- [Start a notebook or IDE](notebook.md)
- [CLI commands](cli-reference.md)
