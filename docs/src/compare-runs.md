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

Look under **Outcome**, **Resources** and **Config**. The comparison
shows differences. If both jobs failed in the same way, you might see
`no outcome changes`. Confirm that both completed successfully before
comparing their runtimes.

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

*One synthetic run per setting (here `TP_SIZE` is the model's tensor-parallelism setting). [Open the full-size report excerpt](images/comparison.png).*

Here, the run with `TP_SIZE=2` took 3 minutes 45 seconds, compared with
5 minutes for `TP_SIZE=1`. That’s 75 seconds faster in this pair. Repeat
both settings to see whether the difference holds. Check hardware warnings
and gaps in the measurements before interpreting energy or utilization.

## Read Next

- [Read the run receipt](run-receipt.md)
- [How the report chooses a reference and counts runs](runtime-observability.md#n-way-comparison-matrix--offline-htmlsvg-reports)
- [Export results](export-results.md)
- [Check a saved configuration against your current YAML](runtime-observability.md#pre-submit-what-changed-since-a-run)
