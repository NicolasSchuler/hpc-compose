# Observe Capacity and Gate Submission

Observe current cluster conditions and gate one intentional submission when
conditions match.

```text
weather ─► when ─► stats/watchdog
 observe     gate     monitor
```

Each stage has a different evidence limit. None reserves capacity.

## Observe Capacity With `weather` {#observe-capacity-with-weather}

```bash
hpc-compose weather
hpc-compose weather --format json
```

`weather` reads one live snapshot from available Slurm tools and may include
node, queue, fair-share, and priority signals. It does not submit, reserve, or
change a spec.

Limits:

- Sites expose different subsets of `sinfo`, `squeue`, `sshare`, and `sprio`.
- “Free” at observation time is not “reserved for this user.”
- Fair-share and priority values are inputs to site policy, not portable start
  time predictions.
- A denied or missing probe reduces evidence; it is not equivalent to zero load.

## Gate Submission With `when`

```bash
hpc-compose when -f compose.yaml --partition gpu --free-nodes 1 --poll-interval 120s
hpc-compose when -f compose.yaml --after-job <job-id>
hpc-compose when -f compose.yaml --between 22:00-06:00
```

`when` prepares and renders, polls typed conditions in the foreground, then
calls `sbatch` once they match. Interrupt before the match to prevent that
submission. `--detach` applies after submission; it does not detach the wait.

This is an **allocation-submitting command**. A matching observation does not
reserve the nodes, so another request can win the race and the job may still
enter `PENDING`. Keep polling gentle on login nodes.

## Monitor With `stats` and the Watchdog

During or after a run:

```bash
hpc-compose stats --format json -f compose.yaml
hpc-compose watch --watch-mode line -f compose.yaml
```

`x-slurm.watchdog` turns sustained sampler history into advisory idle-resource
warnings after its configured grace period. It separates GPU compute from GPU
memory residency and can use CPU utilization where available. The current
watchdog does not cancel jobs.

Read collector coverage before interpreting a metric:

- `allocation` with all expected nodes observed supports allocation-wide views;
- `batch_node` is a one-node fallback and must be shown as partial;
- `unknown` preserves legacy or unavailable evidence without pretending it is complete;
- `degraded: true` plus a reason explains why the intended scope was not observed.

A warning such as `TELEMETRY DEGRADED: GPU covers batch node only (1/4)` is a
semantic warning, not cosmetic color. Partial measurements may be displayed,
but they cannot justify allocation-wide idle conclusions.

## Limits

- Queue observations do not predict an exact start time or reserve capacity.
- Partial telemetry must never be presented as complete allocation coverage.

## Related Docs

- [Production Readiness](production-readiness.md)
- [Runtime Observability](runtime-observability.md)
- [Operate a Real Cluster Run](runbook.md)
- [Spec Reference](spec-reference.md)
