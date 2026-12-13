# Watch services and logs

Slurm says your job is running. Is Redis ready yet? Has the worker
started? Watch shows the state of each service alongside its logs.

> **Before you start** · Open the project folder on the host where you
> submitted the job. Watch reads the tracked run and may query Slurm.
> Opening the view won’t submit another job.

## 1. Open the latest job

```bash
hpc-compose watch -f compose.yaml
```

Check the job ID at the top. To follow an older job, use `hpc-compose jobs list`
to find its ID, then add `--job-id 12345` to the Watch command, replacing
`12345` with that ID.

**Press `q` to leave Watch.** The job keeps running. The keys `r` and `c`
can change a running job on versions that support those actions. To disable
them, add `--readonly` if listed in `hpc-compose watch --help`.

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

*The Redis example in the development build, using synthetic data.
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
- Press **?** for the keys available in your version.

If Watch has already closed, read the last 50 lines from the same
project. Replace `worker` with your service name.

```bash
hpc-compose logs -f compose.yaml --service worker --lines 50
```

If the log is empty, check whether the service ever started. A missing
prerequisite can prevent the worker from producing any output.
Review logs for private data before sharing them.

## Read Next

- [Troubleshoot a run](troubleshooting.md)
- [Compare two runs](compare-runs.md)
- [Watch controls, refresh intervals and metrics](runtime-observability.md#watch-ui)
