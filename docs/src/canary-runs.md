# Right-Size With Canary Runs

Resource advice is a loop, not one prediction: observe current conditions, gate
one intentional submission, probe a short representative run, monitor it,
evaluate the completed evidence, then change requests manually.

```text
weather ─► when ─► germinate ─► stats/watchdog ─► score ─► inspect --rightsize
 observe     gate      probe          monitor        evaluate       adjust
```

Each stage has a different evidence limit. None reserves capacity or proves
that a short canary represents a long production phase.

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

## Estimate With `germinate`

`germinate` submits a short Slurm canary for an existing spec, enables metrics,
waits for completion, and emits conservative request observations plus a manual
YAML patch.

```bash
hpc-compose germinate -f compose.yaml
hpc-compose germinate --canary-time 00:01:00 --metrics-interval 5 --format json -f compose.yaml
```

This consumes allocation quota. Preview the generated canary without submitting:

```bash
hpc-compose germinate --dry-run --script-out canary.sbatch -f compose.yaml
```

The canary keeps site-binding settings and service topology from the source
plan, minimizes selected resources in memory, writes `latest-canary.json`, and
leaves ordinary `latest.json` untouched.

Recommendation rules are deliberately conservative:

- Reduction candidates require successful final accounting for the allocation
  and named service steps, plus passing configured assertions when present.
  Running, failed, cancelled, time-limited or insufficiently observed runs keep
  their observations and an explanation, with no reduction candidates.
- CPU uses measured accounting CPU time with headroom and rounds up. Average
  CPU use does not establish peak thread demand; allocated CPU time alone is
  insufficient evidence.
- Memory observations can use sampler, `sstat` or `sacct` evidence. Reductions
  require final `MaxRSS` for every named service step. A single-service,
  single-task, single-node workload uses that peak directly. Otherwise separate
  maxima do not establish when the peaks coincide, so the candidate (low
  confidence) comes from an upper bound per node: the batch step's peak plus,
  for each service, its largest task peak times its tasks per node. When any
  service step lacks a positive `MaxRSS`, no memory reduction is suggested.
- GPU reductions require known, job-attributed readings, at least three
  snapshots covering the requested devices, and explicit node coverage. Missing
  or unattributed measurements remain unknown. A canary that requests fewer
  GPUs than the original workload cannot establish that the original devices
  would be idle.
- GPU timestamps must span at least 80% of the accounted allocation duration.
  The longest gap, including the run's start and end, must be no more than two
  configured sampling intervals and no more than 20% of the run (with a
  one-second floor for timestamp resolution). Diagnostics show the observed
  span, gap and limits. Missing intervals, invalid timestamps, samples outside
  the run, or ambiguous allocation bounds withhold GPU reductions and retain
  observations at low confidence. A shorter interval may be needed for short
  runs; three closely spaced snapshots are insufficient.
- A short canary never reduces walltime from its own short elapsed time.

Successful canary candidates have low confidence and require validation on a
representative full workload. An empty manual YAML patch is expected when the
evidence cannot support a reduction.

Accounting queries request UTC timestamps to match the sampler, using the
[Slurm timestamp format setting](https://slurm.schedmd.com/sacct.html#OPT_SLURM_TIME_FORMAT).
The time-coverage thresholds are conservative evidence requirements; passing
them does not establish that every workload phase or brief activity was sampled.

Start with [`canary-right-size.yaml`](example-source.md#canary-right-size) when
you want an explicit practice workload.

## Monitor With `stats` and the Watchdog

During or after the canary:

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

## Evaluate With `score`

```bash
hpc-compose score -f compose.yaml
hpc-compose score --format json -f compose.yaml
```

`score` evaluates post-run efficiency and optional energy estimates. Treat it as
a summary of recorded evidence, not a universal benchmark grade. Missing or
partial collectors, accounting delays, short warmup, and workload phase all
affect confidence; machine-readable reports carry the available coverage and
confidence notes.

## Adjust Manually With `inspect --rightsize` {#adjust-manually-with-inspect-rightsize}

```bash
hpc-compose inspect --rightsize -f compose.yaml
hpc-compose inspect --rightsize --format json -f compose.yaml
```

This is the post-run counterpart to `germinate`. Ordinary `inspect` is static
and explains the current plan; `inspect --rightsize` reads a completed tracked
run and suggests conservative replacements. Review and edit the YAML manually,
then validate, lint, and plan again.

The same completion and measurement safeguards apply here. The JSON `complete`
field means the scheduler is terminal and accounting is available; it does not
mean the job succeeded or qualifies for reductions. Read `notes` for any withheld
recommendations. This remains advice from one observed run: repeated successful
runs, workload phases and variability still need assessment before changing
requests. No request is changed automatically.

## What Canaries Cannot Establish

- Warmup-heavy jobs can look smaller than steady state.
- Lazy model loading can miss later GPU or memory demand.
- Data-dependent peaks can occur after the canary exits.
- Distributed startup can exercise only one phase of a multi-node workload.
- Failed, OOM-like, time-limited, malformed, or missing metrics are diagnostics,
  not permission to reduce requests. Because the canary ran under reduced
  limits, its `OUT_OF_MEMORY` or `TIMEOUT` does not lead to a larger request
  either.
- Queue observations and canaries do not predict an exact start time or reserve capacity.
- Partial telemetry must never be presented as complete allocation coverage.

The next discriminating step is usually a representative finite smoke or a
longer canary that reaches the missing workload phase—not a more aggressive
automatic patch.

## Related Docs

- [Production Readiness](production-readiness.md)
- [Runtime Observability](runtime-observability.md)
- [Run Hyperparameter Sweeps](sweeps.md)
- [Operate a Real Cluster Run](runbook.md)
- [Spec Reference](spec-reference.md)
