# Compare runs

Did a change to your training code make the job faster? Check what else
changed between the two runs before drawing a conclusion.

> **Before you start** · You need two job IDs tracked in the same project.
> This comparison may query Slurm. It won’t submit another job.

## 1. Compare two jobs

Open the folder containing `compose.yaml`. Replace the example IDs with
yours, putting the earlier run first (add `--remote` if you submitted from a laptop):

```bash
hpc-compose diff 12345 12346 -f compose.yaml
```

To compare **three or more runs** (or generate an HTML/CSV matrix), switch from positional IDs to `--jobs 12345,12346,12347`.

The output lists only what differs, grouped by section. This is a shortened
comparison of two recorded GPU runs (`...` marks lines left out):

```text
Comparing jobs 194 -> 205

Exit status:
  services.client.status          <missing> -> exited
  services.driver.status          exited -> <missing>
  ...
Metrics:
  wall time           1m 41s      -> 2m 07s           (+26%)
  GPU energy          >= 3.0 Wh   -> 6.1 Wh           (not comparable: telemetry uptime differs beyond 5 pp (71.3% vs 96.9%))
  GPU utilization     35.2%       -> 53.2%            (+18.0 percentage points)
  ...
Resources:
  slurm.time                           00:15:00 -> 00:30:00
  slurm.cpus_per_task                  4 -> 8
  slurm.mem                            32G -> 48G
  ...
Config:
  name                 benchmark-blackout-injection -> benchmark-vllm-phase-eval
  slurm.complete_on    <missing> -> <redacted>
  ...
note: these runs come from different projects/specs (benchmark-blackout-injection vs benchmark-vllm-phase-eval); differences reflect different workloads
```

Read it from top to bottom:

- **Exit status** shows how each service ended. `<missing>` means the service
  exists in only one of the runs. If both jobs failed in the same way, you
  see `no exit status changes`, so confirm that both completed successfully
  before you compare their runtimes.
- **Metrics** shows time, energy and GPU use. Here the energy values can't be
  compared, because the sampler saw only 71% of the first run.
- **Resources** and **Config** show what you asked for. These two runs used
  different programs, CPUs and memory, so the 26% longer runtime says nothing
  about the code.

<details>
<summary>Try this comparison yourself</summary>

Both runs are part of the source repository. From a checkout, this prints the
full output without a cluster:

```bash
hpc-compose --offline diff 194 205 \
  --archive-root tests/fixtures/run-receipts
```

</details>

<details>
<summary>Where do I find my job IDs?</summary>

Run `hpc-compose jobs list` in the project folder. Use runs from the
same project and cluster. To check a specific run, replace `12345` below
with its ID.

```bash
hpc-compose status -f compose.yaml --job-id 12345
```

If the job is missing, check that you’re on the host where you submitted
it and that you still have its [tracking files](files-and-directories.md).

</details>

## 2. Interpret the differences

If the second run used four GPUs and the first used two, a shorter runtime
could reflect the extra GPUs. To isolate the effect of a code change,
compare runs with the same resources, hardware and inputs.

If a run has no saved configuration, you can still compare recorded
outcomes. You won’t be able to tell from this comparison whether its
settings changed.

## 3. Save an HTML report (live or offline)

`--html comparison.html` works directly on tracked jobs on your login node:

```bash
hpc-compose diff --jobs 12345,12346 -f compose.yaml --html comparison.html
```

To generate the same report **offline** on a laptop without Slurm, first create a portable archive with `hpc-compose jobs export --jobs 12345,12346 --out ./archive` (see [Save and resume](artifacts-and-resume.md#provenance-lineage-and-publish-safe-run-bundles)), then pass `--archive-root ./archive`:

```bash
hpc-compose --offline diff --jobs 12345,12346 \
  --archive-root ./archive --html comparison.html
```

Open `comparison.html` in a browser. Find the **ref.** label under the
baseline, then check which runs counted and how much of each run the
metrics sampler observed under [**Telemetry uptime**](glossary.md#telemetry-uptime).

[![Synthetic comparison with TP_SIZE=1 as the reference. Both jobs completed with 100% telemetry uptime.](images/comparison.png)](images/comparison.png)

*An excerpt of the HTML report with made-up data: one run per setting, where `TP_SIZE` is the number of GPUs the model is split across. The **ref.** label marks the run that the others are compared with. [Open the excerpt at full size](images/comparison.png) to read the numbers.*

Here, the run with `TP_SIZE=2` took 3 minutes 45 seconds, compared with
5 minutes for `TP_SIZE=1`. That’s 75 seconds faster in this pair. Repeat
both settings to see whether the difference holds. Check hardware warnings
and gaps in the measurements before interpreting energy or utilization.

## Read Next

- [Read the run receipt](run-receipt.md)
- [How the report chooses a reference and counts runs](runtime-observability.md#n-way-comparison-matrix--offline-htmlsvg-reports)
- [Export results](export-results.md)
- [Check a saved configuration against your current YAML](runtime-observability.md#pre-submit-what-changed-since-a-run)
