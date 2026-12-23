# Watch services and logs

Slurm says your job is running. Is Redis ready yet? Has the worker
started? Watch shows the state of each service alongside its logs.

> **Before you start** · Run this from your project folder on the login node
> (or add `--remote` from a laptop if you [submitted remotely](remote-submission.md);
> `watch --remote` defaults to line mode, or pass `--watch-mode tui` for the
> interactive view). Watch never submits a new job.

## Choose your monitoring view

| Need | Best option |
| --- | --- |
| Live service states, readiness checks, and logs in one screen | `hpc-compose watch -f compose.yaml` (interactive [TUI](glossary.md#tui)) |
| Plain scrolling output for logs, SSH, or screen readers | `hpc-compose watch -f compose.yaml --watch-mode line` |
| Recent lines from one service (or side-by-side `tmux` panes) | `hpc-compose logs -f compose.yaml --service <name>` (or `logs --tmux`) |
| Always-visible desktop icon or shell prompt status | [Menu bar and status line](menu-bar-companion.md) (`hpc-compose-bar` / `hpc-compose prompt`) |

## 1. Open the latest job

```bash
hpc-compose watch -f compose.yaml
```

Check the job ID at the top. To follow an older job, use `hpc-compose jobs list`
to find its ID, then add `--job-id 12345` to the Watch command, replacing
`12345` with that ID.

**Press `q` to leave Watch.** The job keeps running.

Two keys change the job. Each asks you to confirm first.

- **`r`** restarts the selected service. The job and other services keep
  running. See [Restart a service](interactive.md#restart-a-service).
- **`c`** stops the whole job gently, like
  [`cancel --graceful`](runbook.md#cancel-or-down). Logs and records are
  kept. While the job is still queued, `c` withdraws it from the queue
  instead.

To turn these keys off, add `--readonly`.

<details>
<summary>Prefer plain text or a screen reader?</summary>

Use line mode to print updates without redrawing the screen. Press
`Ctrl-C` to stop watching.

```bash
hpc-compose watch -f compose.yaml --watch-mode line
```

</details>

## 2. Check which service is ready

If the job is `PENDING`, look for the queue reason. Once it’s `RUNNING`,
read the service rows. A worker can still be waiting for a dependency.

[![Watch shows Redis ready on port 6379, the worker running and the Redis log confirming it accepts connections.](images/watch.png)](images/watch.png)

*The Redis example, using synthetic data.
[Open the full-size view](images/watch.png).*

Here, the check mark beside `tcp:6379` means Redis accepted a connection.
The worker has no readiness check of its own, so its **Ready** column
shows a dash. Select the worker to see whether its first request succeeded.

## 3. Follow the logs

- Press **↑** or **↓** in the services list to select the worker. In the
  [Redis example](examples.md#app-redis-workeryaml), look for `PONG`
  followed by increasing numbers.
- Press **Space** to pause or resume scrolling. The application keeps
  running while you read.
- Press **?** to list all keys.

If Watch has already closed, read the last 50 lines from the same
project. Replace `worker` with your service name.

```bash
hpc-compose logs -f compose.yaml --service worker --lines 50
```

If the log is empty, check whether the service ever started. A missing
prerequisite can prevent the worker from producing any output.
Review logs for private data before sharing them. To watch several services side
by side in `tmux`, run `hpc-compose logs -f compose.yaml --tmux` (see
[Develop locally](development-workflow.md#inspect-logs-in-tmux)).

## Replay a recorded run

You can see how a job moves through Watch without a cluster. This recording
shows a real GPU job at ten times its original speed. It lasts about 15
seconds and has no service logs, because the exported run left them out.

Download the recording and play it in your terminal with
[asciinema](https://asciinema.org/):

```bash
curl -fsSLO https://nicolasschuler.github.io/hpc-compose/watch-demo.cast
asciinema play watch-demo.cast
```

Your terminal needs at least 120 columns and 40 rows. Follow the **STATE**
column:

| Job time | `vllm` (model server) | `client` (benchmark) |
| --- | --- | --- |
| 0s | `START`: loading the model | `WAIT`: needs `vllm` |
| 58s | `READY`: its HTTP check passed | `RUN`: started right away |
| 2m 03s | still running | `DONE`: finished successfully |
| 2m 07s | `STOP`: no longer needed | `DONE` |

The job ends as `COMPLETED`. `STOP` isn't an error: the job names `client` in
[`complete_on`](spec-reference.md#slurmcomplete_on), so the server is stopped
once the client is done.

From a source checkout, you can step through the same run yourself. Press
**Space** to pause and **←** or **→** to step.

```bash
hpc-compose --offline watch \
  --archive-root tests/fixtures/run-receipts \
  --job-id 205 --replay
```

<details>
<summary>Create the recording again</summary>

The output is the same every time for the same version and run.

```bash
hpc-compose --offline watch \
  --archive-root tests/fixtures/run-receipts --job-id 205 \
  --export-cast watch-demo.cast \
  --cast-cols 120 --cast-rows 40 --cast-speed 10
```

To record one of your own jobs, [export it](export-results.md) first and use
that folder as `--archive-root`.

</details>

## Read Next

- [Troubleshoot a run](troubleshooting.md)
- [Menu bar and status line](menu-bar-companion.md)
- [Work interactively](interactive.md)
- [Compare runs](compare-runs.md)
- [Watch controls, refresh intervals, and metrics](runtime-observability.md#watch-ui)
