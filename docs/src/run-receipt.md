# Read the run receipt

Every job hpc-compose tracks can print a receipt. It answers three questions
in order: what ran, what it cost, and how much of the run was measured.

<div class="receipt-pair">
<figure>

![Run receipt for job 205, completed. vllm was stopped after 2m 07s and client ran 1m 05s. Wall time 2m 07s, GPU energy 6.14 Wh, GPU idle 45s of which 37s were expected. Telemetry uptime 96.8%.](images/receipt-clean.svg)

<figcaption>Measured almost throughout: the totals are exact.</figcaption>
</figure>
<figure>

![Run receipt for job 194, completed with a warning. driver ran 1m 39s. Wall time 1m 41s, GPU energy at least 2.97 Wh, GPU idle at least 46s. Telemetry uptime 71.2%, with 29s not observed, so the totals are lower bounds.](images/receipt-gap.svg)

<figcaption>Telemetry stopped for 29 seconds: the totals are lower bounds.</figcaption>
</figure>
</div>

Both receipts are real output for two recorded GPU runs. In the second run,
`nvidia-smi` was blocked for 30 seconds on purpose to show what a gap looks
like.

## Get a receipt

A job that you watch with `hpc-compose up` prints the receipt in your
terminal when it completes or fails. For any tracked job, ask for it:

```bash
hpc-compose stats -f compose.yaml --job-id 12345 --receipt
```

Replace `12345` with your job ID (`hpc-compose jobs list` shows them).
To save the card as an image, use `--receipt-svg receipt.svg` instead.

Energy, idle time and telemetry uptime come from the metrics sampler. Turn it
on in your YAML before you submit:

```yaml
slurm:
  metrics: true
```

Without it, the receipt still lists the services and the wall time, and says
`no telemetry recorded for this run`.

## Read the three groups

| Group | What it tells you |
| --- | --- |
| **What ran** | Each service, how it ended, and how long it ran. `✓` succeeded, `✗` failed, `■` was stopped on purpose. |
| **What it cost** | Wall time, GPU energy and the time the GPUs sat idle. |
| **How much was measured** | [Telemetry uptime](glossary.md#telemetry-uptime): the share of the run the sampler observed. |

In the first receipt, `vllm` is marked `■ stopped`. The client finished, so
[`complete_on`](execution-model.md#service-teardown-and-complete_on) stopped
the server. That is not a failure.

**GPU idle** can show two numbers. In `45s · 37s expected`, the GPUs were
idle for 45 seconds, and 37 of those fell in a phase that the YAML declared
as idle with [`expect_idle`](spec-reference.md#slurmphases), such as loading
a model. The remaining 8 seconds were not planned.

## When part of the run was not measured

The sampler can miss part of a run, for example when a GPU query times out.
The receipt doesn’t guess what happened in the gap:

- Telemetry uptime drops below 100% and a line names the missing time.
- Energy and idle time get a `≥`. The job used at least that much.
- The status badge changes from `✓` to `▲`.

The chart from `stats --svg` shows the same run. The hatched area is the gap.
Nothing is drawn across it.

<figure class="run-chart">

![Chart of job 194 over 1m 41s. GPU utilization, memory and power are drawn until about 30 seconds, then a hatched area marked no telemetry covers about half a minute, and the lines resume afterwards.](images/run-gap.svg)

</figure>

When two runs are compared, check this number first. A run that was measured
for 71% of its time can look cheaper than one measured for 97%.

## Show more or less

```bash
hpc-compose stats -f compose.yaml --job-id 12345 \
  --receipt-layout summary --receipt-svg receipt.svg
```

- `--receipt-layout summary` keeps the three groups in larger type. A watched
  run prints this one.
- `--receipt-layout full` is the default. It adds utilization, peak memory,
  peak power and the numbers your application reported.
- `--receipt-backdrop transparent` removes the tinted panel behind the card.
- `--no-receipt` on `up` or `watch` leaves the receipt out. So does `--quiet`.

<details>
<summary>See the full layout</summary>

![Full run receipt for job 205, with vllm marked as stopped. Below the three groups it lists sampling every 5s, GPU utilization 53.2% mean and 98.2% p95, peak VRAM 20.6 of 24.0 GiB, peak power 308 of 450 W, three application metrics and the line no telemetry anomalies detected.](images/receipt-full.svg)

</details>

## What the receipt cannot tell you

- A job whose tracked state never recorded how it ended gets no automatic
  receipt at the end of a watch. `stats --receipt` still works afterwards.
- A watched run with more than 16 MiB of logs and metrics prints the `stats`
  command instead of the receipt.
- If the tracked state and Slurm’s final state disagree, the watch leaves the
  receipt out and says so.
- GPU energy is computed from sampled GPU power. It leaves out CPUs, cooling
  and the rest of the node.

The digest under the barcode identifies the data behind the numbers. Anyone
with [the exported run](export-results.md) can print the same receipt offline.

## Read Next

- [Compare runs](compare-runs.md)
- [How gaps, lower bounds and energy are computed](telemetry-methodology.md)
- [Monitoring and reports](runtime-observability.md)
- [Export results](export-results.md)
