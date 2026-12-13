# Migrate a docker-compose.yaml

Keep your original file. In a separate `compose.yaml`, describe the
services that will share one Slurm allocation. Start with the
[web app and Redis example](#side-by-side-web-app--redis) below, or use
the table to check a particular key.

The example assumes two services on one node and a container runtime.
For [host software](runtime-backends.md#host-runtime-notes), use a command
available on the compute node and omit image preparation and bind mounts.

## At a glance

| Docker Compose feature | hpc-compose equivalent |
| --- | --- |
| `image` | `image` (same syntax, auto-prefixed with `docker://`) |
| `command` | `command` (string or list, same syntax) |
| `entrypoint` | `entrypoint` (string or list, same syntax) |
| `environment` | `environment` (map of string values or list of `KEY=VALUE` strings; bare pass-through names and null values are not supported) |
| `env_file` | A path or list of paths read on the submit host. Later files win, then inline `environment`. Check [how values are read](#per-service-env_file). |
| `volumes` | `volumes` (host:container bind mounts, same syntax) |
| `depends_on` | `depends_on` (list or map with `condition: service_started` / `service_healthy` / `service_completed_successfully`) |
| `working_dir` | `working_dir` (requires explicit `command` or `entrypoint`) |
| `build` | **Not supported.** Use `image` + `x-runtime.prepare.commands` instead. |
| `ports` | **Not supported.** Use host networking semantics instead. `127.0.0.1` works only when both sides run on the same node. |
| `networks` / `network_mode` | **Not supported.** There is no Docker-style overlay network or service-name DNS layer. |
| `restart` | **Not supported as a Compose key.** Use `services.<name>.x-slurm.failure_policy`. |
| `deploy` | **Not supported.** Use `x-slurm` for resource allocation. |
| `healthcheck` | Supported for a constrained TCP/HTTP subset and normalized into `readiness`; use explicit `readiness` for anything more complex. |
| Resource limits (`cpus`, `mem_limit`) | Use `x-slurm.cpus_per_task`, `x-slurm.mem`, `x-slurm.gpus` |

## Side-by-side: web app + Redis

### Docker Compose

This is the original Docker Compose file. The web app uses a local build
and talks to Redis by service name.

```yaml
version: "3.9"
services:
  redis:
    image: redis:7
    ports:
      - "6379:6379"
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  app:
    build: .
    ports:
      - "8000:8000"
    depends_on:
      redis:
        condition: service_healthy
    environment:
      REDIS_HOST: redis
    volumes:
      - ./app:/workspace
    working_dir: /workspace
    command: python -m main
```

### hpc-compose

Copy this version into `compose.yaml`. It assumes `./app` contains your
Python application. Before submitting, replace the cache path with shared
storage and adjust the resources for your cluster.

```yaml
version: "1"
name: my-app

x-slurm:
  job_name: my-app
  time: "01:00:00"
  mem: 8G
  cpus_per_task: 4
  cache_dir: /cluster/shared/hpc-compose-cache

services:
  redis:
    image: redis:7
    command: redis-server --save "" --appendonly no
    readiness:
      type: tcp
      host: 127.0.0.1
      port: 6379
      timeout_seconds: 30

  app:
    image: python:3.11-slim
    depends_on:
      redis:
        condition: service_healthy
    environment:
      REDIS_HOST: 127.0.0.1
    volumes:
      - ./app:/workspace
    working_dir: /workspace
    command: python -m main
    x-runtime:
      prepare:
        commands:
          - pip install --no-cache-dir redis fastapi uvicorn
```

### Key changes

1. **`version: "3.9"`** → `version: "1"` or remove the field. hpc-compose uses this as its own spec schema version, not a Docker Compose compatibility version.
2. **`build: .`** → `image: python:3.11-slim` + `x-runtime.prepare.commands` for dependencies.
3. **`ports`** → Removed. Services communicate via `127.0.0.1` because they run on the same node.
4. **`REDIS_HOST: redis`** → `REDIS_HOST: 127.0.0.1`. No DNS service names; use localhost.
5. **`healthcheck`** → `readiness` with `type: tcp`. This tests that the
   port accepts connections. A successful Redis `PING` is a stronger check.
6. **Added `x-slurm`** block for Slurm resource allocation (time, memory, CPUs).
7. **Configured a shared cache** for image storage, either through `x-slurm.cache_dir` as shown or project settings.

Preview the conversion without contacting Slurm or downloading images.

```bash
hpc-compose --offline validate -f compose.yaml
hpc-compose --offline plan -f compose.yaml --tree --quiet
```

Look for `app` under `redis` with `service_healthy`. The plan checks the
dependency. It cannot confirm that your Python module exists, the shared
path is writable or the server will respond. Check those on the cluster
before [submitting your job](runbook.md).

## Key differences

### Networking

Docker Compose creates isolated networks where services find each other by name. In `hpc-compose`, helper services on the same node share the host network directly, and multi-node distributed steps must use explicit rendezvous addresses. Replace service hostnames with `127.0.0.1` only when both sides intentionally stay on one node. For multi-node runs, derive the rendezvous host from `/hpc-compose/job/allocation/primary_node` or `HPC_COMPOSE_PRIMARY_NODE`.

### Building images

Find the `build` entry inside your Docker Compose service. For example,
this fragment builds from a local Dockerfile.

```yaml
build:
  context: .
  dockerfile: Dockerfile
```

In the hpc-compose copy, replace that entry under `services.app` with a
base image and the commands needed to install dependencies. This fragment
expects `requirements.txt` next to the YAML file. During preparation it
mounts just that file.

```yaml
image: python:3.11-slim
x-runtime:
  prepare:
    commands:
      - pip install --no-cache-dir -r /tmp/requirements.txt
    mounts:
      - ./requirements.txt:/tmp/requirements.txt
```

Prefer `volumes` for fast-changing source code and `x-runtime.prepare.commands` for slower-changing dependencies. `x-enroot.prepare` remains accepted as a Pyxis/Enroot compatibility spelling, but new specs should use `x-runtime.prepare`.

### Health checks vs readiness

Choose **one** check for the service that must be ready. Replace its
`healthcheck` with one of the following fragments at the same indentation.
On the dependent service, use `condition: service_healthy`.

**TCP.** Wait for a port to accept connections on this node.

```yaml
readiness:
  type: tcp
  host: 127.0.0.1
  port: 6379
  timeout_seconds: 30
```

**HTTP.** Wait for a health endpoint to return the expected status.

```yaml
readiness:
  type: http
  url: http://127.0.0.1:8080/health
  status_code: 200
  timeout_seconds: 30
```

**Log.** Wait for a message in the service output.

```yaml
readiness:
  type: log
  pattern: "Server started"
  timeout_seconds: 60
```

**Fixed delay.** Wait a set number of seconds. The delay can expire
while the service is still starting.

```yaml
readiness:
  type: sleep
  seconds: 5
```

If you keep a supported `healthcheck` instead, hpc-compose translates it
into `readiness`. It recognizes the following forms.

- `["CMD", "nc", "-z", HOST, PORT]`
- `["CMD-SHELL", "nc -z HOST PORT"]`
- plain string form `"nc -z HOST PORT"` (treated like `CMD-SHELL`)
- recognized `curl` probes against `http://` or `https://` URLs
- recognized `wget --spider` probes against `http://` or `https://` URLs

> **Watch out for `healthcheck.timeout`:** Docker Compose treats `timeout` as a per-probe timeout across `retries`, whereas `hpc-compose` translates `healthcheck.timeout` into the **total** readiness wait budget (`timeout_seconds`). A Docker `timeout: 3s` becomes a 3-second total readiness timeout — raise it (for example `timeout: 60s`) or switch to an explicit `readiness:` block.

Still unsupported:

- arbitrary custom command probes
- `interval`
- `retries`
- `start_period`

### String-form vs. exec-form `command`

- **String-form `command:`** (for example `command: "echo $SLURM_PROCID"`) is **not** interpolated on the submit host and runs inside `/bin/sh -lc`, so `$VAR` expands at job runtime.
- **Exec-form `command:`** (`command: ["/bin/sh", "-lc", "..."]`) **is** interpolated on the submit host before submission; escape runtime shell variables with `$$VAR`.

### Multi-file overlays, `extends`, secrets, and `complete_on`

- **Multi-file `-f` overlays & `extends`:** Layer site overrides with `-f compose.yaml -f site.yaml` (or `extends:` for base templates). Both support `!reset` and `!override` YAML tags, merge `environment` and `depends_on` across list and map forms, and deduplicate `volumes` by target path.
- **Secrets:** Docker Compose mounts secrets under `/run/secrets/<name>`. `hpc-compose` resolves top-level `secrets:` (`file:` or `env:`) into the redacted interpolation map, and you inject them into services via `environment:` (`HF_TOKEN: ${hf_token}`). See [Use Secrets](secrets.md).
- **`--abort-on-container-exit` equivalent (`x-slurm.complete_on`):** To stop long-running companion servers once a driver/client service exits `0`, declare `x-slurm.complete_on: [client]` instead of hand-writing sentinel files.

### `volumes` and `env_file` forms

- Long-form object syntax for `volumes:` and `env_file:` is rejected; use short-form `host:container[:ro|rw]` bind-mount strings and string/list paths for `env_file:`.
- Top-level `volumes:` (named volumes) are not supported; map every mount to an explicit shared host path.

### Resource allocation

Move `deploy.resources` or top-level `cpus` and `mem_limit` into
`x-slurm`. The top-level block requests the allocation. The block
under `app` assigns four of those CPUs and the GPU to the service.
This example checks device visibility. Adjust the resources and time
limit before any submission.

```yaml
x-slurm:
  time: "02:00:00"
  mem: 32G
  cpus_per_task: 8
  gpus: 1

services:
  app:
    image: nvidia/cuda:12.4.1-base-ubuntu22.04
    command: nvidia-smi -L
    x-slurm:
      cpus_per_task: 4
      gpus: 1
```

### Restart policies

Docker Compose supports `restart: always`, `on-failure`, etc. `hpc-compose` does not accept the Compose `restart:` key, but it does support per-service restart behavior through `services.<name>.x-slurm.failure_policy`.

```yaml
services:
  app:
    image: python:3.11-slim
    x-slurm:
      failure_policy:
        mode: restart_on_failure
        max_restarts: 3
        backoff_seconds: 5
        window_seconds: 60
        max_restarts_in_window: 3
```

`restart_on_failure` retries only on non-zero exits. It enforces both a lifetime restart cap and a rolling-window crash-loop cap during one live batch-script execution. If you omit the rolling-window fields, `hpc-compose` defaults to `window_seconds: 60` and `max_restarts_in_window: <resolved max_restarts>`. Use `mode: fail_job` (default) for fail-fast behavior, or `mode: ignore` for non-critical sidecars.

Practical mapping:

- Compose `restart: "no"` -> omit `failure_policy` or use `mode: fail_job`
- Compose `restart: on-failure[:N]` -> use `mode: restart_on_failure` with `max_restarts: N` when you want a similar lifetime retry budget
- Compose `restart: always` / `unless-stopped` -> no direct equivalent; `hpc-compose` intentionally keeps restart handling bounded within one batch job

The rolling-window fields have no direct Docker Compose equivalent. They exist to stop fast crash loops inside one Slurm allocation without giving up a larger lifetime retry budget for transient failures.

### Per-service env_file

Provide a single path or list of paths relative to the compose file's
directory. The **submit host** reads the files and merges the entries
into the service environment. This example needs both files and a
`RUN_ID` in the submit environment.

```yaml
services:
  trainer:
    image: myrepo/trainer:1.2
    env_file:
      - config/base.env       # applied first
      - config/train.env      # later file wins
    environment:
      RUN_ID: ${RUN_ID}       # inline environment wins over env_file
```

Later files override earlier files. Inline `environment` values take
precedence over both. hpc-compose reads file **contents literally** and
interpolates the **paths**, so `config/${STAGE}.env` works. A missing
file or malformed line stops loading. See the [`env_file` reference](spec-reference.md#env_file).

Unlike the `.env` loader, `env_file:` values are per-service and do **not** feed the global interpolation map, so you cannot reference them as `${VAR}` elsewhere in the spec.

## What to do about unsupported features

| Feature | Alternative |
| --- | --- |
| `build` | Use `image` + `x-runtime.prepare.commands`. Mount build context files with `x-runtime.prepare.mounts` if needed. |
| `ports` / `expose` | Not needed. Services share `127.0.0.1` on one node; use `hpc-compose reach` for SSH port forwarding. |
| `networks` / `network_mode` / `links` / `hostname` / `container_name` / `extra_hosts` | Not needed. All same-node services share host networking; use `127.0.0.1` locally or `HPC_COMPOSE_PRIMARY_NODE` / `HPC_COMPOSE_SERVICE_PRIMARY_NODE` across nodes. |
| `restart` | Use `services.<name>.x-slurm.failure_policy` (`fail_job`, `ignore`, `restart_on_failure`). |
| `deploy` / `mem_limit` / `cpus` | Use `x-slurm` (`mem`, `cpus_per_task`, `gpus`, `nodes`, etc.) for allocation and step resources. |
| `shm_size` / `ulimits` / `devices` | Controlled by the cluster Slurm/Pyxis/Apptainer configuration and `x-slurm` GPU/GRES requests. |
| `user` / `privileged` / `cap_add` / `cap_drop` / `security_opt` | HPC containers run unprivileged as your Slurm user; remove privilege escalation keys. |
| `profiles` | Use multi-file `-f` overlays or `.hpc-compose/settings.toml` profiles (`--profile`). |
| `configs` | Bind-mount configuration files directly via `volumes:`. |
| `logging` / `labels` / `tty` / `stdin_open` | Service stdout/stderr are captured automatically under `<runtime-root>/<job-id>/logs/`; use `shell` or `alloc` for interactive TTYs. |
| `stop_signal` / `stop_grace_period` | Use `x-slurm.signal` (Slurm pre-walltime signal) and `x-slurm.teardown_grace_seconds` (supervisor `SIGTERM`→`SIGKILL` grace period). |
| Named volumes / long-form `volumes` | Use short-form `host:container[:ro\|rw]` bind mounts on shared storage. |
| `.env` file | Supported. `.env` in the compose file directory is loaded automatically. |

## Migration checklist

1. **Replace Compose `version:`** — Use `version: "1"` or omit the field; values like `"3.9"` are rejected by hpc-compose.
2. **Remove `build:`** — Replace with `image:` pointing to a base image. Move dependency installation to `x-runtime.prepare.commands`.
3. **Remove `ports:`** — Use host-network semantics instead of container port publishing.
4. **Remove `networks:` / `network_mode:`** — There is no Docker-style overlay network or service-name DNS layer.
5. **Remove Compose `restart:`** — use `services.<name>.x-slurm.failure_policy` when you need per-service restart behavior.
6. **Remove `deploy:`** — Use `x-slurm` for resource allocation.
7. **Replace service hostnames** — Change any service-name references (e.g. `redis`, `postgres`) to `127.0.0.1` for same-node helpers, or to explicit allocation metadata for distributed runs.
8. **Replace `healthcheck:`** — Convert to `readiness:` with `type: tcp`, `type: http`, `type: log`, or `type: sleep`.
9. **Add `x-slurm:`** — Set `time`, `mem`, `cpus_per_task`, and optionally `gpus`, `partition`, `account`.
10. **Set cache storage** — Point `x-slurm.cache_dir` or `.hpc-compose/settings.toml` `[profiles.<name>.cache]` (`dir = "..."`) to shared storage visible from login and compute nodes.
11. **Validate** the converted spec with `hpc-compose --offline validate -f compose.yaml`.
12. **Inspect** the dependencies with `hpc-compose --offline plan -f compose.yaml --tree --quiet`.

## Related Docs

- [Examples](examples.md)
- [Choose Your Workflow](task-guide.md)
- [Execution Model](execution-model.md)
- [Spec Reference](spec-reference.md)
