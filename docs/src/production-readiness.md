# Production checklist

Use this pre-flight checklist before a long, expensive, preemptible, secret-bearing, or publication-relevant run. It assumes [your first cluster job](quickstart.md) already succeeded on your cluster.

Each item is tagged with its cost and risk:

- <span class="risk-label safe">NO ALLOCATION</span> does not spend compute quota.
- <span class="risk-label quota">ALLOCATION-CONSUMING</span> submits a Slurm job and uses compute quota.
- <span class="risk-label destructive">DESTRUCTIVE</span> deletes or releases data and should be run as a separate, confirmed step.

## Images and reproducibility

- [ ] <span class="risk-label safe">NO ALLOCATION</span> Pin container image tags or digests instead of mutable `:latest` tags. Run `hpc-compose lint -f compose.yaml` and resolve [`HPC007`](lint-rules.md) so reruns pull the exact same software.
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Keep tracked job records: every submission automatically saves a copy of the exact submitted script (`.hpc-compose/jobs/<job-id>.sbatch`), image SHA-256 hashes, CLI version, redacted config snapshot, and Git commit state.
- [ ] <span class="risk-label safe">NO ALLOCATION</span> If you maintain a [cluster profile](cluster-profiles.md), check whether site partitions, Slurm version, or runtimes changed with `hpc-compose doctor cluster-report --check` (exits `1` on drift).
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Use `explain` or a private owner-only file when inspecting rendered scripts; never paste unredacted scripts or verbose plans into tickets or public chats.

## Shared storage

- [ ] <span class="risk-label safe">NO ALLOCATION</span> Put your image cache, runtime state, resume checkpoints, and exported results on shared storage with a lifetime that matches your project. Use node-local scratch (`/tmp`, `$TMPDIR`) only for temporary files created and discarded inside the same job.
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Create all mounted host directories and export destinations before submitting, and check remaining disk quota and workspace expiry dates.
- [ ] <span class="risk-label quota">ALLOCATION-CONSUMING</span> Run `hpc-compose preflight --strict --fs-probes -f compose.yaml` to verify that compute nodes can actually see your shared directories, rename files cleanly, and have enough free space (a login-node check alone cannot catch compute-node mount issues).

## Secrets and private outputs

- [ ] <span class="risk-label safe">NO ALLOCATION</span> Load credentials through `secrets:` (`file:` or `env:`) rather than hardcoding them in YAML, commands, image names, or paths. See [Use secrets](secrets.md).
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Confirm that `context`, `config`, and `plan` stay redacted. Never run `--show-values` in shared terminals or CI logs.
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Store rendered scripts and private run bundles in owner-only directories (`chmod 600` / `700`) and review logs before sharing.

## Timeouts, readiness, and smoke testing

- [ ] <span class="risk-label safe">NO ALLOCATION</span> Set realistic `slurm.time` limits and service `readiness.timeout` values so a stuck startup does not burn an entire GPU allocation.
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Use a real readiness check (TCP port, HTTP endpoint, or log message) rather than a fixed `sleep:` delay.
- [ ] <span class="risk-label quota">ALLOCATION-CONSUMING</span> Run a short 2-minute smoke test (`hpc-compose test --submit --time 00:02:00 -f compose.smoke.yaml`) using the same backend, mounts, and readiness probes before scaling up to full wall time, node count, or GPU count.

## Results and archiving

- [ ] <span class="risk-label safe">NO ALLOCATION</span> Configure `slurm.artifacts` paths under `/hpc-compose/job`, set an `export_dir`, and choose a `collect` policy (`always`, `on_success`, or `on_failure`) that matches what you need to recover.
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Keep your live checkpoint directory (`slurm.resume.path`) separate from exported result folders (`export_dir`).
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Test artifact export once on a small run with `hpc-compose artifacts` before relying on it in production. For sharing or publication, create a self-verifying bundle with sanitized host/user aliases and [RO-Crate](glossary.md#ro-crate) metadata via `hpc-compose jobs export --out <DIR> --ro-crate --tarball`, then verify it offline with `hpc-compose jobs export --verify <DIR>`.

## Resume and preemption

- [ ] <span class="risk-label safe">NO ALLOCATION</span> Before restarting a resumable job, run `hpc-compose up --resume-diff-only -f compose.yaml` and review every config difference. Use `--allow-resume-changes` only when a change is intentional and compatible with your saved checkpoint.
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Confirm `slurm.resume.path` points to durable shared storage rather than an expiring scratch path.
- [ ] <span class="risk-label quota">ALLOCATION-CONSUMING</span> If your job uses `slurm.requeue` and a pre-walltime warning signal (`slurm.signal`), verify the full signal → checkpoint → requeue cycle with `hpc-compose test --preemption -f compose.yaml`.

## Metrics and monitoring

- [ ] <span class="risk-label safe">NO ALLOCATION</span> Confirm `slurm.metrics` is enabled at an appropriate interval (for example `15s`–`30s` on long multi-node runs) and that CPU/GPU sampling tools work on compute nodes.
- [ ] <span class="risk-label safe">NO ALLOCATION</span> After your smoke test, check `stats --summary` for [telemetry uptime](glossary.md#telemetry-uptime): confirm all allocated nodes were observed (`allocation` scope) rather than only the batch node (`batch_node`) or degraded coverage.
- [ ] <span class="risk-label safe">NO ALLOCATION</span> Do not make GPU-sizing or cost decisions from degraded or partial-node telemetry.

## Cleanup plan

- [ ] <span class="risk-label safe">NO ALLOCATION</span> Preview cleanup with `hpc-compose clean --dry-run` and `hpc-compose cache prune --dry-run` before deleting anything.
- [ ] <span class="risk-label destructive">DESTRUCTIVE</span> Run `down`, `clean`, `cache prune`, or `workspace release` only after verifying your exported results and checkpoints are safe.

## Go / no-go

Submit the full production run only when the offline plan is clean, `preflight --strict` passes, the short smoke test succeeded, recovery was verified, and any warnings are understood.

## Related Docs

- [Your first cluster job](quickstart.md)
- [Submit a job](runbook.md)
- [Save and resume](artifacts-and-resume.md)
- [Use secrets](secrets.md)
- [Monitoring and reports](runtime-observability.md)
