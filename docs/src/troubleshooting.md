# Troubleshoot a Failed Run

Use this page when the safe authoring path worked but the first real cluster run failed.

For background on Slurm allocations, `sbatch`, `srun`, Pyxis, and Enroot, see [Slurm And Container Basics](slurm-container-basics.md). For HAICORE-specific storage and runtime checks, see [HAICORE Guide](haicore-guide.md).

## First Triage

```bash
hpc-compose validate -f compose.yaml
hpc-compose validate -f compose.yaml --strict-env
hpc-compose plan --verbose -f compose.yaml
hpc-compose lint --fix --dry-run -f compose.yaml
hpc-compose debug -f compose.yaml --preflight
```

`plan --verbose` can print resolved environment values and final mount mappings. Treat its output as sensitive when the spec contains secrets. `validate` and `lint` emit "Did you mean ..." suggestions for misspelled service keys and dependency conditions. `lint --fix --dry-run` previews auto-fixes (for example, making an implicit `depends_on` condition explicit) without writing. `debug` is read-only unless `--preflight` is passed; with `--preflight`, it reruns prerequisite checks and includes those findings in the triage report.

For opaque CLI failures, add global `-v` or `--debug`; set `RUST_LOG` when you need an explicit tracing filter such as `RUST_LOG=hpc_compose=debug`. JSON-output commands keep stdout machine-readable and emit warning notices as one JSON object per line on stderr.

## Common Symptoms

| Symptom | Likely cause | Next step |
| --- | --- | --- |
| `required binary '...' was not found` | Selected backend or Slurm client tool is not on `PATH`. | Run `debug --preflight`; pass `--enroot-bin`, `--apptainer-bin`, `--singularity-bin`, `--srun-bin`, or `--sbatch-bin` as needed. |
| `srun does not advertise --container-image` | Pyxis support is unavailable or not loaded. | Move to a supported login node, load the site module, or choose another backend. |
| Cache directory warning/error | The resolved cache directory is not shared, writable, or policy-safe. | Choose a shared project/work/scratch path through `x-slurm.cache_dir` or `[profiles.<name>.cache]` (`dir = "..."`) in `.hpc-compose/settings.toml`, then rerun `debug --preflight`. |
| Missing local mount or image path | Relative paths are resolved from the compose file directory. | Check paths relative to the copied `compose.yaml`. |
| Mounted symlink exists on the host but fails in the container | The symlink target is outside the mounted directory. | Copy the real file into the mounted directory or mount the target directory. |
| Anonymous pull or registry warning | Registry credentials are missing or rate limits apply. | Configure credentials before relying on private or rate-limited images. |
| Services start in the wrong order | Dependency condition or readiness is too weak. | Use `service_healthy` with `readiness`, or `service_completed_successfully` for DAG stages. |
| `HPC010` or `HPC011`: declared concurrent requests exceed a declared budget | Potentially concurrent service steps request more CPUs or GPUs than the comparable explicit budget. | Review the named services and arithmetic; correct requests, placement, or completion dependencies. This finding does not measure utilization or prove runtime oversubscription. |
| `HPC012`: OpenMP thread setting exceeds the service CPU request | Explicit scalar `OMP_NUM_THREADS` is larger than the service's explicit `cpus_per_task`. | Align the launch setting and CPU request with the workload; also inspect commands and hooks that may change the environment. |
| `HPC014`: submission resource override differs or adds a request | A supported resource-related `SBATCH_*` input variable differs from the configured directive or supplies a resource option outside the spec. | Unset unintended overrides and encode the intended request in the spec where supported, then rerun preflight on the submission host. Matching values are benign; the advisory shows the override and the configured value (cut to 96 characters). |
| Static analysis reports limitations but no findings | Missing declarations, unsupported request forms, or raw options leave a comparison unknown. | Read `lint --verbose` or `lint --format json`; make declarations explicit where practical. Absence of a finding is not a resource-fit guarantee. |
| No service logs exist | The batch script failed before launching a service. | Use `debug` to see scheduler state, the tracked top-level batch log tail, and missing-log hints. |
| `dev` reports no watchable source directories | Services only mount files, missing paths, cache paths, or container-only paths. | Mount the source as a host directory or pass `hpc-compose dev --watch-paths ./src -f compose.yaml`. |
| Readiness never passes | Probe target, pattern, host, or dependency timing does not match the real service. | Inspect the service log with `logs --service <name>` and try a finite `hpc-compose test --local` or short `test --submit` spec. |
| Smoke test times out | The spec is long-running, readiness blocks forever, or the scheduler job never reaches terminal state. | Make the smoke spec finite, lower service readiness timeouts, and use `--format json` to inspect the failed phase and service reason. |
| `logs --tmux` is unavailable or attach fails | `tmux` is not installed or the shell is non-interactive. | Install `tmux`, pass `--tmux-bin <PATH>`, or create the dashboard with `--no-attach`. |
| Local mode is unsupported | Local workflows require Linux plus either Pyxis-compatible Enroot behavior or Apptainer. | Use authoring commands on non-Linux hosts; on macOS use `test --submit --dev-cluster` from a source checkout for local Slurm smoke tests, then run `test --submit` or `up` on a supported Slurm login node for real runtime execution. |
| `up --remote` reports the remote `hpc-compose` is missing or older | The login node has no `hpc-compose` on `PATH` or `~/.local/bin`, or has an older version than your local one. | Default `--remote-install auto` downloads and installs the matching version (`v<local>`) into `~/.local/bin` over the same SSH connection (or latest for dirty dev builds). If your local version has no published release yet, or on a locked-down/air-gapped node, use `--remote-install never` and copy a matching Linux binary to `~/.local/bin` on the login node. |
| `up --remote` job cannot see part of your source tree | The compose file lives in a subdirectory with no repo-root settings, so only that subdir was staged (watch for the `note: staging only '<dir>'; …` notice). | Put `.hpc-compose/settings.toml` at the repo root so the whole source tree is staged. |
| `--remote` fails with `Permission denied (publickey)`, a host-key mismatch, or `Connection refused`/timeout (exit `3`) | SSH itself cannot reach or authenticate to the login node; hpc-compose delegates all authentication to your SSH setup. | Confirm `ssh <login-node>` works on its own first; fix keys/`~/.ssh/config` there, then rerun. See [exit codes](exit-codes.md). |
| OTP/2FA login node prompts on every command, or the OTP prompt never appears | Each SSH connection re-authenticates; without connection multiplexing every remote command costs one OTP, and a broken `ControlMaster` socket can swallow the prompt. | Set up `ControlMaster`/`ControlPersist` so one interactive login is reused, as shown in [OTP / 2FA login nodes](notebook.md#login-nodes-that-require-an-otp--2fa); remove a stale `ControlPath` socket file if the prompt never appears. |
| Job sits in `PENDING` and nothing happens | Queue wait is normal (`Priority`/`Resources`), unless Slurm reports a never-start reason (`PartitionTimeLimit`, `BadConstraints`, `DependencyNeverSatisfied`, `QOSMaxJobsPerUserLimit`, etc.). | Follow [Stage 3: The Job Is Pending](failure-recovery.md#stage-3-the-job-is-pending). Run `hpc-compose status` or `hpc-compose debug`: never-start reasons print a `Diagnosis:` block advising you to cancel and adjust the spec. For normal queue waits, use `up --watch-queue --queue-warn-after`. |
| Job ends `OUT_OF_MEMORY` (exit `137`) | A service exceeded `x-slurm.mem` / `mem_per_gpu` or a cgroup/host memory limit (`SIGKILL`). | Run `hpc-compose debug` and `hpc-compose stats --accounting` to compare peak RSS against the allocation; raise `x-slurm.mem` or reduce batch/model size. |
| Job ends `TIMEOUT` (exit `143` or `137`) | Walltime (`x-slurm.time`) expired before services finished. | Increase `x-slurm.time`, configure `x-slurm.signal` + `x-slurm.resume` for checkpointing, or use `x-slurm.complete_on` so companion servers stop once driver services finish. |
| Job ends `NODE_FAIL` or `PREEMPTED` | Hardware/node failure or higher-priority preemption interrupted the allocation. | Inspect `hpc-compose debug` and `hpc-compose status --history`. Configure `x-slurm.resume` + `x-slurm.signal` (`USR1`) so Slurm requeues and resumes from the last checkpoint. |
| Service exits with `127`, `137`, or `143` | `127`: executable not found in container/host `PATH`; `137`: killed by `SIGKILL` (often OOM or teardown grace expiry); `143`: terminated by `SIGTERM` (cancel, walltime, or `complete_on` teardown). | Run `hpc-compose debug` and `hpc-compose logs --service <name>` to see the `stop_reason` and log tail. |
| Files disappeared after some days, or the cache path no longer exists | The site workspace (`ws_*`-managed storage) expired and was cleaned up. | Check `hpc-compose workspace status`, re-allocate or extend via [workspaces](workspaces.md), and export results you need to keep (see `artifacts`). |
| `--skip-prepare` reports the runtime image is not prepared | `--skip-prepare` reuses an existing image cache and builds nothing; on a first run (or after cache eviction) the image does not exist yet. | Run `hpc-compose up` or `hpc-compose prepare` once without `--skip-prepare`, then reuse the cache with `--skip-prepare`. |
| enroot import fails at `Creating squashfs filesystem...` with `Stale file handle` | The default extraction scratch (`<cache_dir>/enroot/tmp`) is on a shared NFS/Lustre/GPFS filesystem, where the extract-then-`mksquashfs` import triggers ESTALE. | Point the prepare scratch at node-local storage (opt-in): set `x-slurm.enroot_temp_dir` in the spec (e.g. `/tmp/${USER}-hpc-compose-enroot`), `cache.enroot_temp_dir` in `.hpc-compose/settings.toml`, or `HPC_COMPOSE_ENROOT_TEMP_DIR`. `hpc-compose` retries once on a clean temp dir before failing. |
| prepare command fails when a `prepare.mounts` source is on a network filesystem | The prepare step binds that source on the login node, where a network/shared-FS mount can fail. | Use a dependency-only prepare (install deps into the image, mount the source as a runtime `volumes` entry), or ensure the mount source is stable on the login node. `examples/dev-python-app.yaml` shows the pattern. |
| enroot import fails with `manifest unknown` / `manifest not found` / `401 Unauthorized` | The image tag does not exist on the registry (often a typo, or a tag that was never published), or the pull needs credentials. | Verify the reference exists before submitting: `skopeo inspect docker://<image>` or `docker manifest inspect <image>`. `hpc-compose lint` (HPC007) warns about mutable/`latest` tags but cannot confirm a tag exists on the registry; for private images configure registry credentials. |

## Readiness Issues

Use `depends_on` with `condition: service_healthy` when a dependent must wait for a dependency's readiness probe. Plain list form means `service_started`.

Use `condition: service_completed_successfully` for one-shot DAG stages where the next service should start only after the previous stage exits with status `0`, such as preprocess -> train -> postprocess.

When a TCP port opens before the service is fully usable, prefer HTTP or log-based readiness over TCP readiness.

`readiness.type: sleep` only waits for a fixed duration. If a `service_healthy`
dependency uses it, `HPC013` recommends an observed readiness signal. Increasing
the delay does not establish readiness.

Inspect the normalized readiness probe without starting or submitting anything:

```bash
hpc-compose doctor readiness -f compose.yaml --service api
```

If the service is already running, tunneled, or otherwise reachable from the current host, run the same probe host-side:

```bash
hpc-compose doctor readiness -f compose.yaml --service api --run
hpc-compose doctor readiness -f compose.yaml --service api --run --log-file .hpc-compose/<job-id>/logs/api.log
```

`doctor readiness --run` does not launch services, prepare images, or call Slurm. It only checks the selected readiness target from the current host, which makes it useful before testing a dependent service or while debugging an already tracked run.

For `hpc-compose test`, readiness failures are terminal smoke-test failures. A service with configured readiness must become healthy and then complete successfully; ignored sidecars are still expected to pass in a smoke spec.

## Preview A Run

Use `plan` for the static preview. It never prepares images, runs preflight, calls `sbatch`, or writes `hpc-compose.sbatch`:

```bash
hpc-compose plan --show-script -f compose.yaml
```

Use `up --dry-run` when you need static findings and an owner-only rendered
script without host probes, preparing images, contacting SSH or Slurm,
launching, or writing tracked job state:

```bash
hpc-compose up --dry-run -f compose.yaml
```

This static preview does not prove that runtime prerequisites or prepared images
exist. Run explicit preflight and preparation checks separately when you need
evidence from those boundaries.

## Clean Old Tracked Runs

Cleaning up accumulated tracked job metadata and logs is covered in [Manage the Cache and Clean Up](cache-management.md#clean-up-old-tracked-runs).

## Related Docs

- [Operate a Real Cluster Run](runbook.md)
- [Monitor a Run](runtime-observability.md)
- [Manage the Cache and Clean Up](cache-management.md)
- [Develop and Smoke-Test Locally](development-workflow.md)
- [Slurm And Container Basics](slurm-container-basics.md)
- [HAICORE@KIT Guide](haicore-guide.md)
