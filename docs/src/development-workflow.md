# Develop locally

`test`, `dev`, and `logs --tmux` let you iterate quickly on a spec before (or alongside) real cluster runs. They reuse the same prepare, render, runtime-state, and tracking directories as `up`, so `status`, `ps`, `logs`, `stats`, `watch`, and `debug` work identically.

## Which option works on my machine?

| Machine | Recommended local loop | Notes |
| --- | --- | --- |
| **Linux workstation with Enroot or Apptainer** | `hpc-compose dev` and `hpc-compose test --local` | Runs single-node container specs locally without Slurm (`pyxis` or `apptainer` backend only). |
| **macOS laptop (or Linux with Docker, from a source checkout)** | `hpc-compose --offline plan`, or the [Local Slurm cluster](local-slurm-dev-cluster.md) | Real `dev` / `--local` container execution requires Linux; the Docker dev cluster exercises `sbatch` with `runtime.backend: host`. |
| **Cluster login node** | `hpc-compose test --submit` | Runs a short 1-minute smoke job on the real scheduler (uses compute quota). |

## Smoke-test specs

Use `test` for finite specs that start, satisfy readiness checks and exit.
Choose one mode. For a local Linux test, run the bundled example from the
repository root. This prepares images and runs code on your machine.

```bash
hpc-compose test --local -f examples/dev-python-smoke.yaml
```

**Submit a Slurm job.** On a login node, use your own finite
`compose.smoke.yaml` with shared storage. This uses compute quota.
Add `--format json` for machine-readable results.

```bash
hpc-compose test --submit --time 00:01:00 --timeout 180s -f compose.smoke.yaml
```

`test` requires exactly one execution mode:

- `--local` runs the rendered local supervisor on the current Linux host (no Slurm needed).
- `--submit` calls `sbatch`; it defaults to `--time 00:01:00` and `--timeout 180s` (consumes a short Slurm allocation).
- `--preemption` submits a resume-configured smoke spec, sends the configured early-warning signal, requeues the job via `scontrol requeue`, and verifies attempt-two completion.

A smoke test passes only when every service:

- appears in tracked runtime state,
- launched at least once,
- passed readiness when `readiness` is configured,
- completed successfully.

Services with `failure_policy.mode: ignore` still have to complete successfully for `test` to pass. That makes smoke tests stricter than production runs by design: ignored sidecars are useful operationally, but they should not silently hide a broken spec test.

## Making Long-Running Specs Finite

Production services often run forever. For smoke tests, create a finite variant of the spec or override the service command in a copied file:

```yaml
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - -c
      - "import main; print('smoke ok', flush=True)"
```

Keep the same image, mounts, environment, dependencies, and readiness where possible. Change only the command or entrypoint needed to prove startup and exit. If a dependent service uses `condition: service_healthy`, keep the upstream readiness probe real enough to catch wiring mistakes.

## Hot Reload

`dev` runs locally. To try the bundled app, start it from the repository root.

```bash
hpc-compose dev -f examples/dev-python-app.yaml
```

For your own project, use this variant to watch `./src` and group changes
within half a second.

```bash
hpc-compose dev -f compose.yaml --watch-paths ./src --debounce-ms 500
```

It infers watch roots from host directories mounted through service `volumes`. File mounts, container-only paths, cache paths, missing paths, and non-directory paths are ignored. `--watch-paths` adds an explicit directory and restarts every service when it changes.

Inside each watch root, `dev` skips hpc-compose's own `.hpc-compose` metadata and runtime tree, the configured cache directory and runtime root, the launched job's batch and service logs, and conventional noise directories (`.git`, `.hg`, `.svn`, `target`, `node_modules`, `__pycache__`, `.venv`, `venv`, `.tox`, `.mypy_cache`, `.pytest_cache`, `.ruff_cache`). Mounting the project root therefore never restarts services because of hpc-compose's own writes. Each reload names what changed and which services restart, for example `dev reload: changed src/app.py -> restarting api, worker` (at most three paths, then `and N more`).

Without `--tui`, `dev` streams every service log to the terminal with a `[service]` prefix; `--quiet` turns the stream and reload notices off.

File changes write restart requests into the tracked run's dev control directory. The local supervisor handles those requests as development restarts, so readiness and completion state reset for the affected service without consuming the restart counters used by `failure_policy.mode: restart_on_failure` (`max_restarts`/`max_restarts_in_window`).

By default, Ctrl-C stops the local supervisor. Add `--keep-running` when you want to leave the tracked local run alive after exiting the watch loop.

<a name="inspect-logs-in-tmux"></a>

## Inspect logs in tmux

`logs --tmux` works for both local runs and real Slurm cluster jobs. To follow a single service without tmux, use
`hpc-compose logs -f compose.yaml --service app --follow`.
Run the dashboard where tracked logs are accessible. Append
`--job-id <job-id>` with your job ID to select an earlier run.

```bash
hpc-compose logs --tmux -f compose.yaml
```

To create a named session for `app` without attaching, use the following
variant.

```bash
hpc-compose logs --tmux -f compose.yaml --service app --session demo --no-attach
```

It attaches panes to the latest tracked run (or `--job-id`), never launches a new job on its own, tails each selected service log with `tail -F`, and shows each service name on its pane border. When you are already inside tmux it switches your client to the dashboard instead of nesting an attach. Use `--no-attach` when running from a non-interactive terminal or CI smoke check; it prints the session name with copy-pasteable attach, detach, and kill commands:

```text
tmux session: hpc-compose-local-123
  attach: tmux attach -t '=hpc-compose-local-123'
  detach: Ctrl-b d (your tmux prefix, then d)
  stop:   tmux kill-session -t '=hpc-compose-local-123'
```

The `=` prefix makes tmux match the session name exactly, so `hpc-compose-12` never selects `hpc-compose-123`; it is quoted because shells such as zsh expand a leading `=`.

An existing session is reused only when hpc-compose opened it for the same job, services, and `--lines`; otherwise the command stops, leaves that session untouched, and suggests a free `--session` name. The kill command is printed only for dashboards hpc-compose opened.

## Shared Local Constraints

`up --local`, `test --local`, and `dev` share the same current constraints:

- Linux hosts only
- `runtime.backend: pyxis` or `runtime.backend: apptainer`
- Pyxis-compatible Enroot tooling on the host for Pyxis, or `apptainer` for Apptainer
- single-host specs only
- no distributed or partitioned placement
- no service-level `slurm.extra_srun_args`
- no service-level MPI
- no Slurm arrays or scheduler dependencies

Use these commands to author and debug single-host launch behavior on Linux. Use `test --submit` or `up` on a Slurm login node for real scheduler behavior, or use `test --submit --dev-cluster` / the [Local Slurm Dev Cluster](local-slurm-dev-cluster.md) from a source checkout when you want a throwaway real `sbatch` smoke test without a cluster login. On macOS, local mode is authoring plus dev-cluster smoke only; real runtime execution still belongs on Linux.

## Example Recipe

Start the source-mounted example on Linux. With `--keep-running`,
Ctrl-C exits the file watcher and leaves the workload running.

```bash
hpc-compose dev -f examples/dev-python-app.yaml --keep-running
```

After leaving the watcher, open the dashboard in the background. Stop
the workload separately when finished. Review [which records each stop
command keeps](cli-reference.md#stop-a-job-or-remove-tracked-state) first.

```bash
hpc-compose logs --tmux -f examples/dev-python-app.yaml --no-attach
```

For a finite local test, use [the companion smoke spec](#smoke-test-specs).
For a real cluster test, set up shared storage first, then submit that
spec on a login node. This uses quota.

```bash
hpc-compose test --submit --time 00:01:00 -f examples/dev-python-smoke.yaml
```

To use the [local Slurm dev cluster](local-slurm-dev-cluster.md)
instead, submit this separate host-runtime example from the checkout.
It starts local containers and uses their scheduler.

```bash
hpc-compose test --submit --dev-cluster -f dev-cluster/specs/_extra/test-pass.yaml
```

## Related Docs

- [Submit a job](runbook.md)
- [Local Slurm cluster](local-slurm-dev-cluster.md)
- [Watch services and logs](watch.md)
- [Monitoring and reports](runtime-observability.md)
- [Troubleshoot a run](troubleshooting.md)
- [Manage storage](cache-management.md)
- [CLI commands](cli-reference.md)
