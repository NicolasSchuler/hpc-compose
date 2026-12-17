# Adapt Docker Compose

Keep your original `docker-compose.yaml`. Create a separate `compose.yaml` for the services that will share one Slurm [allocation](glossary.md#allocation). Start with the [web app and Redis example](#side-by-side-web-app--redis) below, or look up individual Compose keys in the table.

The example assumes two services on one node with a container runtime. For [host software](runtime-backends.md#host-runtime-notes) without containers, omit `image`, `prepare`, and `volumes`.

> **Upgrading an older `hpc-compose` v1 file (`x-slurm`)?** That's different from Docker Compose — preview the automatic upgrade with `hpc-compose lint --migrate --dry-run -f compose.yaml`.

## Compose keys at a glance

| Docker Compose feature | `hpc-compose` equivalent |
| --- | --- |
| `image` | `image` (same syntax; bare names auto-prefix `docker://`) |
| `command` / `entrypoint` | `command` / `entrypoint` (string or list, same syntax) |
| `environment` | `environment` (map of strings or list of `KEY=VALUE`; bare pass-through names and `null` are rejected) |
| `env_file` | Path or list of paths read on the login node; later files win, then inline `environment` (see [Per-service `env_file`](#per-service-env_file)) |
| `volumes` | Short-form `host:container[:ro\|rw]` bind mounts on shared storage (named volumes and long-form objects are rejected) |
| `depends_on` | List or map with `condition: service_started`, `service_healthy`, or `service_completed_successfully` |
| `working_dir` | `working_dir` (requires explicit `command` or `entrypoint`) |
| `.env` file | Loaded automatically from the compose file's directory |
| `build` | **Not supported.** Use `image:` + `prepare.commands` (and optional `prepare.mounts`). |
| `ports` / `expose` | **Not supported.** Same-node services share `127.0.0.1`; reach a service from your laptop with `hpc-compose reach`. |
| `networks` / `links` / `hostname` / `extra_hosts` | **Not supported.** No Docker overlay network or service-name DNS; use `127.0.0.1` on one node or `HPC_COMPOSE_PRIMARY_NODE` across nodes. |
| `healthcheck` | **Not supported.** Use `readiness:` (`tcp`, `http`, `log`, or `sleep`, plus short forms like `readiness: 6379`). |
| `restart` | **Not supported.** Use `services.<name>.slurm.failure_policy` (`fail_job`, `ignore`, or `restart_on_failure`). |
| `deploy` / `cpus` / `mem_limit` | **Not supported.** Set resources under `slurm:` (`cpus_per_task`, `mem`, `gpus`, `nodes`, `time`). |
| `stop_signal` / `stop_grace_period` | Use `slurm.signal` (warning signal before time limit) and `slurm.teardown_grace` (shutdown grace period). |
| `profiles` | Use multi-file `-f base.yaml -f site.yaml` overlays or `.hpc-compose/settings.toml` (`--profile`). |
| `configs` / `secrets` | Bind-mount config files with `volumes:`; pass credentials via top-level `secrets:` + `environment:` ([Use secrets](secrets.md)). |
| `user` / `privileged` / `cap_add` / `shm_size` / `devices` | HPC containers run unprivileged as your Slurm user; remove privilege keys and request GPUs via `slurm.gpus` / `slurm.gres`. |
| `logging` / `labels` / `tty` / `stdin_open` | Logs are captured automatically under `.hpc-compose/<job-id>/logs/`; use [`shell` or `alloc`](interactive.md) for interactive terminals. |

## Side-by-side: web app + Redis

### Original Docker Compose

This Docker Compose file builds a local image and connects to Redis by service name:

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

### Adapted `hpc-compose` file

Save this as `compose.yaml` (assuming `./app` holds your Python app). Replace `cache_dir` with a [shared storage path](cache-management.md) on your cluster before submitting:

```yaml
version: "2"
name: my-app

slurm:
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
      timeout: 30s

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
    prepare:
      commands:
        - pip install --no-cache-dir redis fastapi uvicorn
```

### What changed and why

1. **`version: "3.9"` → `version: "2"` (or omit it):** `hpc-compose` uses its own schema version (`"2"` by default), not Docker Compose's version string.
2. **`build: .` → `image:` + `prepare.commands`:** `prepare.commands` runs once on the login node before `sbatch` and saves the result as a reusable cached image (`.sqsh` or `.sif`) in `slurm.cache_dir`.
3. **`ports` removed & `REDIS_HOST: 127.0.0.1`:** Both services run on the same compute node and share its network. To open port `8000` in your laptop browser once the job is running, run `hpc-compose reach -f compose.yaml app --port 8000 --open` (which sets up an SSH tunnel).
4. **`healthcheck` → `readiness`:** `type: tcp` waits until port `6379` accepts connections (short form: `readiness: "127.0.0.1:6379"`).
5. **Added `slurm:` block:** Requests the allocation's time limit, memory, CPUs, and shared cache directory. Because a web server runs until stopped, stop it with `hpc-compose cancel` when done — or pair it with a finite client service and `slurm.complete_on: [client]` so the job ends automatically when the client exits.

Preview the adapted file offline:

```bash
hpc-compose --offline validate -f compose.yaml
hpc-compose --offline plan -f compose.yaml --tree --quiet
```

Look for `app` nested under `redis` with `[service_healthy]`, then check cluster readiness before [submitting your job](runbook.md).

## Common translation patterns

### Networking across one node vs. multiple nodes

- **One node:** Services share the compute node's network directly, so talk over `127.0.0.1`.
- **Multiple nodes:** Do not use `127.0.0.1` between services on different nodes. Use the primary node's hostname from the `HPC_COMPOSE_PRIMARY_NODE` environment variable (or `/hpc-compose/job/allocation/primary_node`) as your rendezvous host.

### Replacing `build:` with `prepare:`

In Docker Compose, you might have:

```yaml
build:
  context: .
  dockerfile: Dockerfile
```

In `hpc-compose`, pick a base image and install packages under `prepare:`. If you need a file like `requirements.txt` during installation, mount it temporarily with `prepare.mounts`:

```yaml
image: python:3.11-slim
prepare:
  commands:
    - pip install --no-cache-dir -r /tmp/requirements.txt
  mounts:
    - ./requirements.txt:/tmp/requirements.txt
```

Keep changing source code in runtime `volumes:` and slower-changing dependencies in `prepare.commands` so cached images are reused across runs.

<a name="health-checks-vs-readiness"></a>

### Replacing `healthcheck:` with `readiness:`

Choose **one** readiness check on the service that must become ready, and set `condition: service_healthy` on the service that waits for it.

**TCP** (short form: `readiness: 6379` or `readiness: "127.0.0.1:6379"`):

```yaml
readiness:
  type: tcp
  host: 127.0.0.1
  port: 6379
  timeout: 30s
```

**HTTP** (short form: `readiness: "http://127.0.0.1:8080/health"`):

```yaml
readiness:
  type: http
  url: http://127.0.0.1:8080/health
  status_code: 200
  timeout: 30s
```

**Log message** (short form: `readiness: "log:Server started"`):

```yaml
readiness:
  type: log
  pattern: "Server started"
  timeout: 60s
```

**Fixed delay** (short form: `readiness: "sleep:5s"` — use only when no better probe is available):

```yaml
readiness:
  type: sleep
  duration: 5s
```

> **Watch out for `timeout`:** Docker Compose's `healthcheck.timeout` is per probe attempt, whereas `hpc-compose`'s `readiness.timeout` is the **total** wait budget. Increase short timeouts (for example `3s` → `60s`) when converting.

### Variables inside `command` and `script`

- **Single-line string `command:`** (for example `command: "echo $SLURM_PROCID"`) and **`script: |`** are **not** expanded on the login node — shell variables expand inside the container when the job runs.
- **List (exec-form) `command:`** (`command: ["/bin/sh", "-lc", "..."]`) **is** expanded on the login node before submission. Write `$$VAR` if you want `$VAR` expanded inside the container instead.

### Resources (`slurm:`)

Top-level `slurm:` reserves the whole job's allocation, and per-service `slurm:` assigns a share of it to each step. In this example, the job reserves 8 CPUs and 1 GPU (leaving room for a second service or system overhead) and gives 4 CPUs and the GPU to `app`:

```yaml
slurm:
  time: "02:00:00"
  mem: 32G
  cpus_per_task: 8
  gpus: 1

services:
  app:
    image: nvidia/cuda:12.4.1-base-ubuntu22.04
    command: nvidia-smi -L
    slurm:
      cpus_per_task: 4
      gpus: 1
```

### Restart policies (`failure_policy`)

Replace Compose's `restart:` key with `services.<name>.slurm.failure_policy`:

- `restart: "no"` → omit `failure_policy` (or set `failure_policy: fail_job`)
- `restart: on-failure:3` → `failure_policy: "restart:3"` (or the full mapping below)
- `restart: always` → use bounded restarts inside a job; for a non-critical helper that should never abort the job, use `failure_policy: ignore`

```yaml
services:
  app:
    image: python:3.11-slim
    slurm:
      failure_policy:
        mode: restart_on_failure
        max_restarts: 3
        backoff: 5s
        window: 60s
        max_restarts_in_window: 3
```

`window` and `max_restarts_in_window` stop fast crash loops without reducing your total `max_restarts` budget for occasional transient failures.

### Per-service `env_file`

Provide one path or a list of paths relative to `compose.yaml`. The login node reads the files and merges their variables into the service's environment (later files win, and inline `environment:` overrides both):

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

File **paths** support `${VAR}` interpolation (`config/${STAGE}.env`), while file **contents** are read literally. Unlike `.env`, per-service `env_file:` entries are scoped to that service and cannot be referenced via `${VAR}` elsewhere in `compose.yaml`. See [`env_file`](spec-reference.md#env_file).

### Overlays, `extends`, and stopping companion servers

- **Layering files (`-f` and `extends`):** Combine a base spec with a cluster override using `-f base.yaml -f site.yaml` or top-level `extends:`. For exact merge rules (including `!reset` and `!override`), see [YAML fields](spec-reference.md#extends) and [Spec grammar](spec-grammar.md#merge-rules).
- **Stopping background servers automatically (`--abort-on-container-exit`):** Set `slurm.complete_on: [client]` so long-running helpers (like Redis or a model server) shut down cleanly as soon as your main client exits `0`.

## Quick migration check

1. Remove unsupported keys (`build`, `ports`, `networks`, `restart`, `deploy`, `healthcheck`) and replace service hostnames with `127.0.0.1` (single-node) or `HPC_COMPOSE_PRIMARY_NODE` (multi-node).
2. Add top-level `slurm:` resources and a shared `slurm.cache_dir` (see [Manage storage](cache-management.md)).
3. Run `hpc-compose --offline validate -f compose.yaml`, `hpc-compose --offline lint -f compose.yaml`, and `hpc-compose --offline plan -f compose.yaml --tree --quiet`.
4. Fix any reported errors or warnings, then run `hpc-compose preflight -f compose.yaml` on your login node.

## Related Docs

- [Choose an example](examples.md)
- [Plan your workflow](task-guide.md)
- [Use secrets](secrets.md)
- [Manage storage](cache-management.md)
- [How it works](execution-model.md)
- [YAML fields](spec-reference.md)
