# How it works

This page explains the few runtime rules that matter most when a Compose mental model meets Slurm and HPC runtime backends.

## What runs where

<a class="diagram-link" href="images/where-things-run-light.svg">
<picture class="diagram">
  <source media="(prefers-color-scheme: dark)" srcset="images/where-things-run-dark.svg">
  <img src="images/where-things-run-light.svg" width="960" height="416" alt="You run hpc-compose on the login node, where it checks the plan, prepares images and submits one Slurm job. The services run later on compute nodes inside that job. Shared storage is visible to the login node and the compute nodes; a laptop is optional and reaches the login node over SSH.">
</picture>
<small>Open full-size diagram</small>
</a>

| Stage | Where it runs | What happens |
| --- | --- | --- |
| `plan`, `validate`, `inspect`, `preflight` | login node or local shell | Parse the spec, resolve paths, preview the runtime plan, and check prerequisites |
| `prepare` | login node or local shell with the selected runtime backend | Import base images and build prepared runtime artifacts |
| `up` | login node or local shell with Slurm access | Run preflight, prepare missing artifacts, render the batch script, call `sbatch`, and watch by default |
| Batch script and services | compute-node allocation | Launch the planned services through `srun` and the selected runtime backend |
| `status`, `ps`, `watch`, `stats`, `logs`, `artifacts` | login node or local shell | Read tracked metadata and job outputs after submission |

The main consequence is simple: image preparation and validation happen before the job starts, but the containers themselves run later inside the Slurm allocation.

## Services over time

<a class="diagram-link" href="images/service-lanes-light.svg">
<picture class="diagram">
  <source media="(prefers-color-scheme: dark)" srcset="images/service-lanes-dark.svg">
  <img src="images/service-lanes-light.svg" width="960" height="320" alt="Two services inside one Slurm job. The server starts first. The client waits until the server's readiness check passes, then runs. When the client exits, the server is stopped and the job ends.">
</picture>
<small>Open full-size diagram</small>
</a>

Two settings shape this timeline. A dependency with `condition: service_healthy` holds the client back until the server's [`readiness`](spec-reference.md#readiness) check passes. Naming the client in [`slurm.complete_on`](#service-teardown-and-complete_on) stops the server once the client exits, so the job ends without waiting for its time limit.

## Service failure policies inside one job

`hpc-compose` does not provide a separate long-running orchestrator. Service failure handling happens inside the rendered batch script for the current allocation.

- `mode: fail_job` keeps fail-fast behavior and stops the job on the first non-zero service exit.
- `mode: ignore` records the failure but allows the rest of the job to continue.
- `mode: restart_on_failure` only reacts to non-zero process exits. It does not restart on successful exits, and it does not use cross-attempt or cross-requeue history.

For `restart_on_failure`, the batch script enforces two limits during one live execution:

- a lifetime cap through `max_restarts`
- a rolling-window cap through `max_restarts_in_window` within `window`

If a service omits the rolling-window fields, `hpc-compose` still enables crash-loop protection with `window: 60` and `max_restarts_in_window: <resolved max_restarts>`.

Use `status` to inspect the tracked policy state after submission. The text view includes a `RESTARTS` column (`1/5`) and a per-service failure-policy detail line (for example `failure policy: restart_on_failure, 1/3 failures in 60s window`).

Use `logs` to inspect the corresponding restart messages from the batch script when you need to distinguish lifetime-cap exhaustion from rolling-window exhaustion.

Use per-service `slurm.hooks` when you want host-side notifications around those policy transitions. `on: restart` runs before a granted relaunch; `on: window_exhausted` runs when the rolling-window guard blocks another restart. These hooks are best-effort and do not change the service policy outcome.

The supervisor records each launch, exit and restart in `events.jsonl`. A retried service appends to the same log. A log readiness check looks for new output from the current launch. If a service exhausts its retries while another service waits for it, the job retains the failing service's exit code.

## Service teardown and `complete_on`

When a job finishes, fails, or receives `SIGTERM`/`SIGINT` (or a file-based `<job>/control/stop.request` from `cancel --graceful` / `down --graceful`), the in-allocation supervisor runs bounded teardown:

- **`slurm.complete_on`:** names one or more driver services. Once all driver services exit `0`, the supervisor stops remaining live companion services (for example an inference server) cleanly with `stop_reason: "completed_trigger"`, without marking them as failed.
- **`slurm.teardown_grace`** (default `15` seconds, range `1`–`600` seconds; accepts seconds or a string such as `30s` or `2m`): how long the supervisor waits after sending `SIGTERM` to each live service before escalating remaining processes to `SIGKILL`.
- **`stop_reason` values** recorded per service in `state.json`: `"completed_trigger"` (`complete_on` finished), `"graceful_stop"` (`control/stop.request`), or `"cleanup"` (supervisor shutdown/signal teardown). Services carrying a `stop_reason` are never reported as failed by `status`, `ps`, `watch`, `debug`, or `diff`.
- **Cleanup sequence.** The supervisor stops metrics sampling, drains the services, checks assertions, collects configured artifacts and runs `stage_out`. It writes the terminal state and `job.finished` event before applying scratch and runtime cache cleanup policies and writing `<job>/control/stopped`.

A failed stage-out changes a successful job to `FAILED` and preserves scratch for recovery. An earlier failure keeps its exit code. For a supervisor interrupted by `SIGINT` or `SIGTERM`, `state.json` records `CANCELLED` with exit code 130 or 143, respectively. A graceful stop through a control request can complete successfully.

## Which paths must be shared

- The resolved cache directory must be visible from both the login node and the compute nodes. It may come from `slurm.cache_dir`, project settings, or the builtin `$HOME/.cache/hpc-compose` fallback.
- Relative host paths in `volumes`, local image paths, and `prepare.mounts` resolve against the compose file directory.
- Each submitted job writes per-job runtime state under `<runtime-root>/<job-id>` on the host. `<runtime-root>` defaults to `<submit-dir>/.hpc-compose` and can be overridden with `slurm.runtime_root`.
- The active job workspace is mounted into containerized services at `/hpc-compose/job`. For ordinary runs that workspace is `<runtime-root>/<job-id>`; for resume-aware attempts it is `<runtime-root>/<job-id>/attempts/<attempt>`, with top-level paths kept as the latest view.
- Both single-node and multi-node jobs populate `/hpc-compose/job/allocation/{primary_node,nodes.txt}` and export allocation-wide `HPC_COMPOSE_NODE...` variables plus service-scoped `HPC_COMPOSE_SERVICE_NODE...` variables.
- The planner reserves the job workspace and any enabled resume and scratch destinations after normalizing paths. With `scratch.mount: /scratch`, the job's scratch binding takes priority over an optional site-wide `/scratch` mount. See [volume rules](spec-reference.md#volumes) for explicit bind mounts.

Use `/hpc-compose/job` for small shared state inside the allocation, such as ready files, request payloads, logs, metrics, or teardown signals.

### Enroot runtime paths

The generated batch script sets three Enroot runtime paths scoped per job under the resolved cache directory:

| Variable | Value | Purpose |
| --- | --- | --- |
| `ENROOT_CACHE_PATH` | `$CACHE_ROOT/runtime/$SLURM_JOB_ID/cache` | Enroot image cache for the current job |
| `ENROOT_DATA_PATH` | `$CACHE_ROOT/runtime/$SLURM_JOB_ID/data` | Enroot data directory for the current job |
| `ENROOT_TEMP_PATH` | `$CACHE_ROOT/runtime/$SLURM_JOB_ID/tmp` | Enroot temp directory for the current job |

These paths are created at batch startup and are available inside the batch script and to tooling that reads Enroot environment variables. They are not injected into service containers.

The cache must live on storage shared between login and compute nodes because `prepare` runs on the login node while services run on compute nodes; node-local `/tmp` fails because each node sees a different filesystem. For the operational list of invalid cache paths and cache configuration, see [Manage storage](cache-management.md).

## Networking inside the allocation

- Single-node services share the host network on one node.
- In a multi-node job, helper services stay on the allocation's primary node by default.
- A distributed service may span the full allocation, or services may use `services.<name>.slurm.placement` to select explicit allocation node subsets.
- Partitioned services should use service-scoped metadata such as `HPC_COMPOSE_SERVICE_PRIMARY_NODE`, `HPC_COMPOSE_SERVICE_NODE_COUNT`, `HPC_COMPOSE_SERVICE_NODELIST`, and `HPC_COMPOSE_SERVICE_NODELIST_FILE`.
- `ports`, custom Docker networks, and service-name DNS are not part of the model.
- Use `depends_on` plus `readiness` when a dependent service must wait for real availability rather than process start.
- Use `depends_on` with `condition: service_completed_successfully` when a dependent service should wait for a one-shot stage to exit successfully.

Use `127.0.0.1` only when both sides are intentionally on the same node. For multi-node distributed or partitioned runs, derive [rendezvous addresses](glossary.md#hostfile-rendezvous) (the coordinator host/port where distributed workers connect) from allocation or service metadata files and environment variables instead of relying on localhost.

If a service binds its TCP port before it is actually ready, prefer HTTP or log-based readiness over plain TCP readiness.

## `volumes` vs `prepare`

| Mechanism | Use it for | When it is applied | Reuse behavior |
| --- | --- | --- | --- |
| `volumes` | fast-changing source code, model directories, input data, checkpoint paths | at runtime inside the allocation | reads live host content every normal run |
| `prepare.commands` | slower-changing dependencies, tools, and image customization | before submission on the login node | cached until the prepared artifact changes |

Recommended default:

- keep active source trees in `volumes`
- keep slower-changing dependency installation in `prepare.commands`
- use `prepare.mounts` only when the prepare step truly needs host files

<div class="callout warning">
  <p><strong>Warning</strong></p>
  <p>If a mounted file is a symlink, the symlink target must also be visible from inside the mounted directory. Otherwise the path can exist on the host but fail inside the container.</p>
</div>

## Explain the generated script

The whole point of the model above is that everything lands in one inspectable
sbatch script. Two static-safe tools map that script back to the spec that
produced it:

- `render --annotate` (and `plan --show-script --annotate`) interleaves
  provenance comments into the preview: `# <- slurm.mem` markers above
  SBATCH directives, readiness gates, and dependency waits, and
  `# --- artifact helpers (slurm.artifacts) ---` banners above feature
  blocks. Annotations are preview-only; submitted scripts never contain them.
- `explain` queries the same mapping in both directions without needing the
  comments: `--field slurm.time` lists the script lines a spec field
  generated (prefix matching is allowed, e.g. `services.app.readiness`),
  `--line N` names the field behind one script line, and the bare command
  prints the full line-range map.

Start with the redacted field map. Use `--field slurm.time` to trace a
time limit or `--line 42` to look up a specific script line.

```bash
hpc-compose --offline explain -f compose.yaml
```

**Private output.** Render the annotated script only where you can safely
view resolved secrets.

```bash
hpc-compose --offline render --annotate -f compose.yaml
```

Two caveats. First, coverage is deliberately best-effort: SBATCH directives,
feature-block sections, service launch functions, readiness gates, and
dependency waits are mapped; glue lines between them are not. Second,
`explain` line numbers refer to the preview script exactly as `render` and
`plan --show-script` print it (`JOB_ROOT` keeps the portable
`${SLURM_SUBMIT_DIR:-$PWD}` form), not to a submitted `.sbatch`, which bakes
absolute runtime paths at submission time. Script fragments echoed by
`explain` are secret-redacted like other diagnostics; only `render` and
`plan --show-script` print the unredacted submission artifact.

## Command vocabulary

- The **normal run** is `hpc-compose up -f compose.yaml`. See [Your first cluster job](quickstart.md) for the full end-to-end walkthrough.
- The **tracked follow-up tools** are `status` for scheduler/log summaries, `ps` for a point-in-time per-service snapshot, and `watch` when you want to reconnect to the live TUI later.
- The **debugging flow** is `validate`, `inspect`, `preflight`, and `prepare` run separately when you need step-by-step visibility.

Read [Choose a runtime](runtime-backends.md) before changing `runtime.backend`, [Submit a job](runbook.md) for daily operations, [Choose an example](examples.md) for starting points, and [YAML fields](spec-reference.md) for exact field behavior.

## Related Docs

- [Why hpc-compose](why-hpc-compose.md)
- [Choose a runtime](runtime-backends.md)
- [Supported Slurm features](slurm-capability-scope.md)
- [YAML fields](spec-reference.md)
