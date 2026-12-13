# Performance Audit Checklist

On-demand performance review for `hpc-compose`. Do not recommend micro-optimizations without measured evidence.

## Step 1: Require Baseline Measurements First

Collect numbers before diagnosing or proposing code changes:

- **Plan & render hot path:**

  ```bash
  HPC_COMPOSE_BENCH_ITERS=500 cargo bench --locked --bench plan_render
  ```

- **Telemetry / report / archive paths:** Measure representative run sizes (sample counts, tick counts, file sizes, archive sizes) and capture CPU/allocation profiles (`samply`, `cargo flamegraph`, `perf`, or Instruments) showing the top hot functions.
- **Subprocess / remote / TUI paths:** Measure wall-clock time spent in `sbatch`/`squeue`/`sacct`/`enroot`/`ssh`/`rsync` subprocesses and `job::polling` tail reads separately from Rust CPU time.

If no benchmark or profile output is supplied, stop and ask for (or capture) baseline measurements first.

## Step 2: Algorithmic & I/O Review (Before Micro-Tuning)

Inspect the hot paths identified by the profile in order of leverage:

1. **Algorithmic complexity & redundant work:** Check for repeated full-file scans, quadratic dependency/placement/diff loops, duplicate spec parsing/validation, or recomputed telemetry derivations (all surfaces must share `insight::run_telemetry`).
2. **Bounded I/O & streaming:** Verify large logs/JSONL files stay bounded (`job::polling` 64 KiB–4 MiB tail expansion, `insight::run_telemetry` pre-bucketing above `50_000` ticks, streaming `sha2`/`tar`/`flate2` without buffering whole archives in RAM).
3. **Subprocess & SSH latency:** Check for redundant scheduler/SSH round trips (`ControlMaster` reuse in `commands/runtime/remote`, shared probe tails in `job::polling`).
4. **Allocations & cloning:** Only after (1)–(3), inspect hot-loop `.clone()`, intermediate `Vec`/`String` allocations, or `format!` building in hot paths.

## Step 3: Verification

Compare before/after measurements on the same workload and run `just check` (plus `just examples-check` if script rendering changed).

## Output Format

Report: (1) baseline benchmark/profile summary, (2) hot functions and dominant bottleneck class (algorithmic / I/O / subprocess / allocation), (3) ranked recommendations with expected impact and trade-offs.
