# Develop and Smoke-Test Locally

`test` and `dev` are the local-development command layer. They reuse the same prepare, render, local supervisor, runtime state, and tracking paths as `up`, so a run started by one command remains visible to `status`, `ps`, `logs`, `stats`, `watch`, and `debug`.

## Smoke-Test Specs

Use `test` for finite specs that prove a workflow starts, satisfies readiness gates, and exits cleanly:

```bash
hpc-compose test --local -f examples/dev-python-smoke.yaml
hpc-compose test --submit --time 00:01:00 --timeout 180s -f compose.smoke.yaml
hpc-compose test --submit --format json -f compose.smoke.yaml
```

`test` requires exactly one execution mode:

- `--local` runs the rendered local supervisor on the current host.
- `--submit` calls `sbatch`; it defaults to `--time 00:01:00` and `--timeout 180s`. This is a real-scheduler operation that consumes an allocation, so it needs explicit user approval before running.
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

`dev` is local-only:

```bash
hpc-compose dev -f examples/dev-python-app.yaml
hpc-compose dev -f compose.yaml --watch-paths ./src --debounce-ms 500
```

It infers watch roots from host directories mounted through service `volumes`. File mounts, container-only paths, cache paths, missing paths, and non-directory paths are ignored. `--watch-paths` adds an explicit directory and restarts every service when it changes.

Inside each watch root, `dev` skips hpc-compose's own `.hpc-compose` metadata and runtime tree, the configured cache directory and runtime root, the launched job's batch and service logs, and conventional noise directories (`.git`, `.hg`, `.svn`, `target`, `node_modules`, `__pycache__`, `.venv`, `venv`, `.tox`, `.mypy_cache`, `.pytest_cache`, `.ruff_cache`). Mounting the project root therefore never restarts services because of hpc-compose's own writes. Each reload names what changed and which services restart, for example `dev reload: changed src/app.py -> restarting api, worker` (at most three paths, then `and N more`).

Without `--tui`, `dev` streams every service log to the terminal with a `[service]` prefix; `--quiet` turns the stream and reload notices off.

File changes write restart requests into the tracked run's dev control directory. The local supervisor handles those requests as development restarts, so readiness and completion state reset for the affected service without consuming the restart counters used by `failure_policy.mode: restart_on_failure` (`max_restarts`/`max_restarts_in_window`).

By default, Ctrl-C stops the local supervisor. Add `--keep-running` when you want to leave the tracked local run alive after exiting the watch loop.

## Tmux Dashboard

`logs --tmux` is a log dashboard for any tracked local or Slurm run whose service logs are locally accessible:

```bash
hpc-compose logs --tmux -f compose.yaml
hpc-compose logs --tmux -f compose.yaml --job-id local-123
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
- no service-level `x-slurm.extra_srun_args`
- no service-level MPI
- no Slurm arrays or scheduler dependencies

Use these commands to author and debug single-host launch behavior on Linux. Use `test --submit` or `up` on a Slurm login node for real scheduler behavior, or use `test --submit --dev-cluster` / the [Local Slurm Dev Cluster](local-slurm-dev-cluster.md) from a source checkout when you want a throwaway real `sbatch` smoke test without a cluster login. On macOS, local mode is authoring plus dev-cluster smoke only; real runtime execution still belongs on Linux.

## Example Recipe

The source-mounted app in `examples/dev-python-app.yaml` is intentionally long-running, so it is a good `dev` target:

```bash
hpc-compose dev -f examples/dev-python-app.yaml --keep-running
hpc-compose logs --tmux -f examples/dev-python-app.yaml --no-attach
```

The companion `examples/dev-python-smoke.yaml` keeps the same mounted source pattern but uses a finite command:

```bash
hpc-compose test --local -f examples/dev-python-smoke.yaml
hpc-compose test --submit --time 00:01:00 -f examples/dev-python-smoke.yaml
hpc-compose test --submit --dev-cluster -f dev-cluster/specs/_extra/test-pass.yaml
```

## Related Docs

- [Operate a Real Cluster Run](runbook.md)
- [Local Slurm Dev Cluster](local-slurm-dev-cluster.md)
- [Monitor a Run](runtime-observability.md)
- [Troubleshoot a Failed Run](troubleshooting.md)
- [Manage the Cache and Clean Up](cache-management.md)
- [CLI Reference](cli-reference.md)
