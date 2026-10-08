# Handoff: assess and implement anti-pattern detection in hpc-compose (written 2026-10-06, updated 2026-10-07)

Read this first in the new session, then `STATE.md` in this directory for the full review state.

**Status (paused 2026-10-07).** Step 1 is done. In step 2, wave 1 is done and wave 2 is about half done. Step 3 is current for the implemented work, except mining-protocol §2 and the H-M0/H-M1 review. Progress and the resume point are in `STATE.md` under "Paused 2026-10-07".

## Update 2026-10-07: start here

Since this handoff was first written, the catalog has a **mechanism hierarchy** (S16): 7 root classes → 25 categories → 89 groups over the same 399 entries, reviewed by Fable 5.1 and GPT-6-astra. See [`hierarchy.md`](hierarchy.md), `synthesis/hierarchy/tree.json` and `synthesis/hierarchy/assignment.json` (entry → root, category, group, optional secondary group). The user's next question is:

> Which anti-patterns can we **safely assess** with our tooling, and which could we **actually implement**?

Treat these as two separate decisions per entry, then group the results by hierarchy category:

1. **Assessability (safety).** Can a check decide this entry from information the tool actually has, with known and acceptable false positives? This depends on the entry, not on our code.
2. **Implementability (effort and fit).** Does a check fit hpc-compose's architecture and scope, how large is it, and is it worth it compared with its evidence and consequences?

Use the **25 categories as the working unit** (both reviewers recommended this). Work through them in the priority order below, and keep the 89 groups and their entries as the rows of the result. The coverage class (P/L/S/R/M/N) of every entry is already in `synthesis/coverage/<A..J>.jsonl`; this table aggregates it by hierarchy node (computed 2026-10-07):

| Node | Entries | P | L | S | R | M | N | T1–T2 | Conflict or borderline |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **M1 Interpretation gap** | 52 | 9 | 9 | 27 | 6 | 0 | 1 | 47 | 5 |
| M1.1 Script text not parsed as intended | 14 | 4 | 4 | 5 | 1 | 0 | 0 | 14 | 0 |
| M1.2 Defaults, precedence and option scope | 27 | 5 | 5 | 17 | 0 | 0 | 0 | 23 | 3 |
| M1.3 Submission-time state assumed at run time | 11 | 0 | 0 | 5 | 5 | 0 | 1 | 10 | 2 |
| **M2 Site and scheduler mismatch** | 32 | 0 | 5 | 18 | 1 | 5 | 3 | 3 | 6 |
| M2.1 Site names, entitlements and limits | 12 | 0 | 5 | 5 | 1 | 1 | 0 | 0 | 3 |
| M2.2 Node hardware and operating modes | 10 | 0 | 0 | 9 | 0 | 1 | 0 | 1 | 0 |
| M2.3 Scheduling delay from request shape and queue handling | 10 | 0 | 0 | 4 | 0 | 3 | 3 | 2 | 3 |
| **M3 Workload mismatch** | 82 | 0 | 5 | 35 | 6 | 23 | 13 | 26 | 18 |
| M3.1 Quantity sizing | 20 | 0 | 0 | 5 | 1 | 14 | 0 | 2 | 3 |
| M3.2 Usable parallelism | 13 | 0 | 0 | 1 | 1 | 8 | 3 | 2 | 1 |
| M3.3 Concurrency versus assigned CPUs | 13 | 0 | 4 | 5 | 0 | 0 | 4 | 6 | 3 |
| M3.4 Placement and locality | 25 | 0 | 0 | 17 | 2 | 0 | 6 | 8 | 8 |
| M3.5 GPU mapping | 11 | 0 | 1 | 7 | 2 | 1 | 0 | 8 | 3 |
| **M4 Execution-control gap** | 89 | 3 | 5 | 30 | 28 | 4 | 19 | 55 | 10 |
| M4.1 Launch structure | 27 | 1 | 3 | 7 | 12 | 0 | 4 | 23 | 4 |
| M4.2 Termination and restart | 19 | 0 | 0 | 12 | 2 | 1 | 4 | 10 | 3 |
| M4.3 Failure detection and propagation | 18 | 1 | 2 | 3 | 5 | 3 | 4 | 10 | 0 |
| M4.4 Workflow structure | 18 | 1 | 0 | 5 | 7 | 0 | 5 | 9 | 3 |
| M4.5 Concurrent instances interfere | 7 | 0 | 0 | 3 | 2 | 0 | 2 | 3 | 0 |
| **M5 Environment gap** | 54 | 5 | 5 | 10 | 12 | 1 | 21 | 16 | 10 |
| M5.1 Environment construction in the job | 17 | 0 | 2 | 6 | 4 | 0 | 5 | 9 | 3 |
| M5.2 Compatibility and runtime settings | 25 | 2 | 1 | 4 | 7 | 1 | 10 | 3 | 4 |
| M5.3 Containers | 12 | 3 | 2 | 0 | 1 | 0 | 6 | 4 | 3 |
| **M6 Shared-system externality** | 57 | 1 | 1 | 17 | 16 | 2 | 20 | 20 | 18 |
| M6.1 Scheduler load and fair use | 19 | 0 | 1 | 3 | 5 | 2 | 8 | 8 | 5 |
| M6.2 Shared storage load | 31 | 0 | 0 | 10 | 9 | 0 | 12 | 5 | 12 |
| M6.3 Security | 7 | 1 | 0 | 4 | 2 | 0 | 0 | 7 | 1 |
| **M7 Fragile or opaque script** | 33 | 2 | 4 | 13 | 6 | 4 | 4 | 21 | 2 |
| M7.1 Shell robustness | 8 | 0 | 1 | 4 | 2 | 1 | 0 | 4 | 0 |
| M7.2 Missing validation and run evidence | 14 | 1 | 0 | 7 | 2 | 2 | 2 | 11 | 0 |
| M7.3 Uncontrolled configuration change | 11 | 1 | 3 | 2 | 2 | 1 | 2 | 6 | 2 |

Coverage classes: P prevented by construction, L detected today, S feasible spec check, R raw-script analyzer only, M runtime advice, N out of scope. The S13 coverage pass was written before the hierarchy and has not been human-checked; treat its classes as a starting hypothesis, and P/L claims as needing a code check (several were corrected in the errata of `capabilities.md`).

Observations that shape the order:

- **M1 first.** 47 of 52 entries are T1–T2, 18 are already P/L, 27 are S, and only 5 are conflict or borderline. This is the core for both spec checks and the raw-script analyzer used in mining.
- **Then M4.1–M4.3, M7.2, M2.2, M3.3–M3.5.** These are mostly S, with T1–T2 entries. M2.2 depends on cluster-profile fields (`cpus_per_node`, `gres`) that are collected but unused.
- **M3.1–M3.2 are runtime.** 22 of 33 entries are M: they belong to `inspect --rightsize`/`score` and the metrics sampler, not to lint. Assess them as "runtime advice", and fix the rightsize defects (#3, #4, #5 below) as part of that.
- **M6.2 and M5.2 last.** They are mostly R/N, and M6.2 has 12 of 31 entries in conflict or borderline scope. Expect most to end as "not assessable safely" or "documented guidance".
- **R entries matter for mining, not for hpc-compose.** 75 entries can only be checked in a raw script. Assess them for the static-analysis pilot and mining rule list, not for spec checks.

## Goal and user direction

The user decided (2026-10-06) to work on detection in hpc-compose **before** the repository mining. The steps are:

1. **Assess** which detection mechanisms from the coverage mapping are feasible in hpc-compose.
2. **Implement** the doable ones: new spec-level checks, plus fixes for the defects found.
3. **Re-assess**: what hpc-compose can check automatically decides which rules matter most for mining. The mining protocol (`mining-protocol.md`, draft, gate H-M0) is revised afterwards. Its §2 rule selection should prefer rules that are also checkable at spec level, so that part 3 (correction) has a measured prevention/detection story.

Standing preferences:

- **Token use.** Conserve tokens. Use Sonnet agents for exploration and mechanical extraction, and Opus only for judgement-heavy steps. Keep status messages short.
- **Commits.** Commit only when the user asks.
- **Testing.** The user said earlier that `just check` is known to pass, so don't run it routinely. Run targeted `cargo test --locked` for touched areas, and offer `just check` at the end.
- **Repository conventions** are in `AGENTS.md`:
  - explicit validation in `src/spec/validation.rs` rather than silently accepting input;
  - tests named by observed behavior;
  - README, docs and examples kept aligned with parser behavior;
  - scope limited to one allocation per application, with no bin packing or heterogeneous jobs.

## Inputs (all in `docs/research/slurm-script-review/v2/`)

- **`synthesis/antipatterns.json`.** The catalog: 399 entries (AP-J19 withdrawn), each with best practice, conditions, benign cases, detectability tier T1–T5, `scope`, `conflict` and evidence profile.
- **`synthesis/coverage/<A..J>.jsonl`.** One line per entry: `primary` class (P/L/S/R/M/N), `secondary`, `evidence` (code and test references), `boundary` and `proposal`. Totals: P 20, L 34, **S 150**, R 75, M 39, N 81.
  - S proposals are predicate sketches over spec fields.
  - Some M, L and R lines carry a `"(secondary S) ..."` proposal too.
- **`synthesis/coverage/capabilities.md`.** Inventory of 205 existing hpc-compose capabilities with code and test references. The **Errata from S13** section at the end corrects several rows.
- **`catalog.md`.** The human-readable catalog including coverage, rendered by `tools/render_catalog.py`.
- **`hierarchy.md` and `synthesis/hierarchy/`.** The mechanism hierarchy: `tree.json` (source), `assignment.json` (entry → root, category, group, secondary), `review-decisions.json` (reviewer findings; group M6.2.6 is deferred to H3). `tools/hierarchy.py check|render` validates and renders it.
- **`mining/rule-candidates.json`.** 178 entries that are T1/T2, in scope and not M/N, with evidence families and whether a baseline linter covers them.

## Step 1: assessment (output: `implementation/assessment.json`, `implementation/check-candidates.md`)

Work category by category, in the order above. Per category, one batch:

1. **Gather (script, no model).** For the category's entries, collect into one compact file:
   - name, symptom, best practice and benign cases from `antipatterns.json`;
   - conflict, scope, tier and consequences;
   - coverage class and proposal from `coverage/<X>.jsonl`;
   - hierarchy group and secondary group from `assignment.json`.

   Write a small `tools/assessment_input.py` for this (in the style of `tools/hierarchy.py`). Keep the input compact so a category fits in a few thousand tokens.
2. **Classify assessability, per entry (main session, or one Sonnet agent per category for a first pass that the main session checks).** Pick one:

   | Class | Meaning | Allowed output |
   | --- | --- | --- |
   | `prevented` | hpc-compose cannot express the anti-pattern (verify the P claim in code) | none; cite the code |
   | `definite` | A contradiction decidable from the spec alone, with no benign case in the entry | validation error |
   | `strong` | Decidable from the spec, but the entry names benign cases or the effect depends on intent | lint warning naming the benign case |
   | `profile` | Decidable only with cluster-profile facts (partition limits, node shape, GRES, Slurm version) | preflight warning; silent without a profile |
   | `raw-only` | Visible only in raw script or command text, not in spec fields | raw-script analyzer / mining rule, or a precise command-text heuristic |
   | `runtime` | Needs measured usage or job outcome | `inspect`/`rightsize`/`score` advice |
   | `not-safe` | Needs workload intent, or sources conflict on whether it is a problem | none; document as guidance |

   Rules: `conflict: true` entries can never be `definite`. `scope: borderline` entries are classified, but flagged for the user's H3 decision. An entry whose `benign_cases` is not "not stated" is at most `strong`.
3. **Assess implementability, per distinct check (not per entry).** Several entries often share one predicate, for example step `cpus_per_task` inheritance across M1.2.4, M3.3.1 and M3.4.1. Merge them into one check. For each check, record:
   - the kind: fix-defect, render change (turns the entry into P), validation error, lint warning (`HPC015`+), preflight with profile, or command-text heuristic;
   - the code location (`src/spec/validation.rs`, `src/lint.rs`, `src/preflight.rs`, `src/render*.rs`, `src/spec/raw_options.rs`);
   - the spec fields read, and whether they exist today;
   - size (S/M/L);
   - fit with `AGENTS.md` scope;
   - evidence (families, verified share) and consequence severity (F1/F4 above F3/F5 above F6/F7);
   - the decision: now, later or no, with one reason.
4. **Record.**
   - `implementation/assessment.json`: one row per entry with `id`, `group`, `assessability`, `check_id` or null, and `reason`.
   - `implementation/check-candidates.md`: one row per distinct check, grouped by hierarchy category, with the implementability fields and the decision.

   Add a per-category summary (safe / profile / raw-only / runtime / not-safe counts) for the paper. This replaces the coverage table as the measured "what hpc-compose can assess" result.
5. **Get user sign-off** on the "now" shortlist before implementing. Start with the known defects below; most are fix-defect checks in M1.2 and M3.3.

Token plan: one category per batch. Use scripts for gathering and the main session for judgement. Use Sonnet agents only to verify P/L claims and code locations (read-only), never for the assessability decision itself.

## Step 2: implementation

The existing rule surface:

- lint rules `HPC001`–`HPC014` and `HPC900` in `src/lint.rs`; only `HPC006` has `lint --fix` (`src/lint_fix.rs`);
- static analysis in `src/static_analysis.rs`;
- raw option validation in `src/spec/raw_options.rs`;
- preflight in `src/preflight.rs`;
- the renderer in `src/render.rs` and `src/render/`.

Rules are documented in `docs/src/cli-reference.md` (lint rules) and `docs/src/spec-reference.md`. The static-analysis pilot (`scripts/static_analysis_pilot.py`, `tests/fixtures/static-analysis-pilot/`, `tests/static_analysis_pilot.rs`) has positive, benign and unknown fixtures; extend it for new rules.

### Known defects

Fix these first, each with a regression test. "Verified" means checked in code or against the Slurm manual in the review session. "Reported" means a coverage agent reported it; read the code before fixing.

| # | Defect | Where | Status |
| --- | --- | --- | --- |
| 1 | HPC002 divides per-node `--mem` by the CPU count of the whole allocation (`ntasks_per_node × nodes`), giving false "below 512 MiB per CPU" warnings on multi-node jobs; it also misfires on `mem: 0` | `src/lint.rs:369-417`, `allocation_cpu_count` at `:538` | verified; user deferred the fix to "later", which is now |
| 2 | Top-level `x-slurm.cpu_bind` renders `#SBATCH --cpu-bind`, but `sbatch(1)` has no `--cpu-bind` (srun only); the value never reaches steps; also passed to salloc | `src/render.rs:492-494`, test `tests/cli_spec.rs:1974` asserts it, docs `docs/src/spec-reference.md:261`, `src/commands/runtime/resources.rs:260` | verified against the cached sbatch manual |
| 3 | Top-level `cpus_per_task` never reaches service steps (no `-c`, no `SRUN_CPUS_PER_TASK`); on Slurm > 22.05 steps get default CPUs, and `rightsize` may advise reducing CPUs the step never had | `src/render/command.rs:143`; `src/job/rightsize.rs:526` | reported by B and D |
| 4 | `rightsize` and `score` read a bare `x-slurm.mem` as bytes; Slurm and HPC002 read it as MB | `src/job/rightsize.rs:425`, `src/job/score.rs:963` | reported |
| 5 | The OOM hint says "raise x-slurm.mem" for a service-level `mem` that does not exist; the timeout and OOM hints point to `inspect --rightsize`, which withholds advice for failed and timed-out runs | `src/terminal_state.rs:25-60`, `src/output/mod.rs:3558` | reported by B, C, J |
| 6 | The HPC011 message says Slurm "may serialize or block steps"; with `--overlap` the steps actually share GPUs | `src/lint.rs` (HPC011) | reported |
| 7 | `hint` together with `cpu_bind` is accepted and rendered at both levels; srun says `--cpu-bind` overrides `--hint` | same test as #2 | reported |
| 8 | A `submit_args` entry starting with `#` is accepted and renders as an inert line, so the option disappears silently | raw options or render | reported |
| 9 | The HPC014 allowlist misses `SBATCH_ACCOUNT`, `SBATCH_PARTITION`, `SBATCH_QOS`, `SBATCH_TIMELIMIT` and `SBATCH_RESERVATION` | `src/lint.rs` (HPC014) | reported |
| 10 | Service `environment` values `SLURM_*`/`SRUN_*` reach `srun` unchecked and override generated step flags | `src/render.rs:2955-3002` | reported |
| 11 | `--dependency`/`-d` are not in the srun-owned flag list, so they pass through `extra_srun_args` | `src/spec/raw_options.rs:89-112` | reported |
| 12 | Signal forwarding: the trap does `kill -s` on the PIDs of backgrounded launch subshells, which have no trap of their own; USR1 may kill the subshell instead of reaching `srun`. No test sends a signal to a running rendered script | `src/render.rs:1555-1563`, traps at `:1687`, `:1745-1750` | **unverified**; write a fake-tool test first |
| 13 | `extra_srun_args` are single-quoted literals, so `$SLURM_JOB_ID` and `$USER` are not expanded at job time (may be intended; document or support) | `src/render/text.rs:1-8` | reported |

### Generated anti-patterns (hpc-compose produces them; decide whether to fix or document)

- **Pyxis rootfs on shared storage.** The job-time rootfs (`ENROOT_DATA_PATH`) is extracted under the shared `cache_dir` by default (`src/render.rs:756-762`). `x-slurm.enroot_temp_dir` affects only prepare.
- **Apptainer isolation.** `apptainer exec` is emitted without `--cleanenv`, `--containall` or `--no-home`, and no field can add them (H41).
- **Metrics sampler load.** The in-job sampler runs `squeue --steps` and `sstat` every 5 s, and on multi-node jobs starts one `srun --exact --overlap` step per tick for both CPU and GPU (`src/render/metrics.rs:554`). The interval is only required to be > 0.
- **Sweep submission.** `sweep submit` issues one `sbatch` per trial with no pacing (`src/commands/runtime/sweep.rs:279-318`); arrays are rejected for sweeps.
- **Hugging Face stage-in.** `stage_in[].hf` downloads inside the allocation with no proxy handling (`src/render/stage.rs:274-315`).
- **Unpinned docs example.** The documented prepare example is an unpinned `pip install` (`docs/src/spec-reference.md:1459-1473`).
- **Notebook preset.** It binds 0.0.0.0, uses the fixed port 8888 and puts the token in argv (`src/commands/runtime/notebook.rs:123-141`).
- **Pyxis pass-through.** `--container-remap-root` and `--container-writable` pass through `extra_srun_args`.

### Top S proposals reported per element (seed for step 1)

- **A:**
  - service-only GPU or CPU requests without a top-level counterpart (`validate_step_limit` skips an unset allocation, `src/planner.rs:840`);
  - shell syntax left in directives after interpolation (`$`, backticks, `~`);
  - option conflicts: `gpus_per_*` with GPU `gres`, `hint` with `cpu_bind`, `mem` with raw `--mem-per-cpu`;
  - raw `submit_args` value checks: `--mail-type` without a user, `--export` without ALL, bare `--begin`;
  - partition and QoS fit against the profile.
- **B:**
  - node-shape fit against profile `cpus_per_node` and GPUs (B14, enables B31);
  - GPU or threaded service without `cpus_per_task` (B32/B02);
  - GPU intent without a GPU request (B03);
  - no explicit memory (B01);
  - `mem: 0` vs. `--exclusive` (B06/B15).
- **C:**
  - `requeue` without `x-slurm.resume`, reusing `validate_preemption_contract` (`src/commands/runtime/mod.rs:2455`);
  - missing `x-slurm.time` (quote the profile's `default_time`);
  - ambiguous time format (`24:00` validates as 24 minutes);
  - in-job budgets over `time` minus `signal.at_seconds`;
  - time at, or just over, a partition limit.
- **D:**
  - inherited task counts that duplicate helpers, non-MPI programs or torchrun;
  - unused allocated nodes and node fill;
  - CPU-only helpers that see all GPUs (`--overlap`, no `--gres=none`);
  - concurrent steps sharing the job `--mem`;
  - per-task variables expanded on the submit host without `$$`;
  - HPC012 extended to MKL and OpenBLAS thread variables.
- **E:**
  - binding scope: top-level `cpu_bind` never reaches steps;
  - per-rank GPU assignment;
  - `OMP_PROC_BIND`/`OMP_PLACES` missing when `OMP_NUM_THREADS` > 1;
  - typed `cpu_bind`/`mem_bind` values;
  - raw-token checks: `--oversubscribe`, literal `--nodelist`/`--exclude`, `--switches` without a wait.
- **F:**
  - distributed jobs without NCCL async error handling or heartbeat timeout (the existing NCCL preflight is satisfied by any `NCCL_*`);
  - multi-task steps without `--kill-on-bad-exit` or a bounded `-W`;
  - `signal` unset for long, requeueable or resume jobs;
  - `at_seconds` ≥ walltime.
- **G:**
  - per-phase demand vs. allocation over `service_completed_successfully` edges;
  - array lints (no `%N` limit, no `%A_%a` in logs, index ≥ MaxArraySize);
  - reject `--dependency` in `extra_srun_args`.
- **H:**
  - `module purge` and versionless modules;
  - `PATH`/`LD_*` in env maps that replace rather than extend.
- **I:**
  - node-local scratch with cleanup and no `stage_out`;
  - output patterns without `%j`/`%A`/`%a`, and the same writable host path in two services;
  - scratch without `TMPDIR`.
- **J:**
  - literal secrets in env (reuse `is_sensitive_name`, `src/redaction.rs`);
  - preflight for user-set output, error and chdir directories;
  - env keys colliding with renderer variables (`JOB_ROOT`, `STATE_FILE`, ...) or with the `SLURM_*`, `HPC_COMPOSE_*` and `ENROOT_*` prefixes.

## Step 3: re-assessment

1. For every implemented check or fix, update the affected lines in `synthesis/coverage/<X>.jsonl`. Change `primary` (S→L, or →P for render changes) and add the new code and test references. Record the mapping from new rule ID to AP IDs in `implementation/rule-map.json`.
2. Run `python3 tools/render_catalog.py` to re-render the catalog, and recompute the coverage-by-category table above from `assignment.json` and the updated coverage files (it becomes the paper's "what hpc-compose can assess" table).
3. Revise `mining-protocol.md` §2: mark which candidate rules hpc-compose now checks at spec level, and re-rank the mining rules. Then ask the user to review the protocol (H-M0) and the rule list (H-M1).

### Coverage by category (current, 2026-10-08)

Primary coverage class per entry after waves 1 and 2, the safe-check batch, the render defaults, the runtime batch and the shell analyzer, from `synthesis/coverage/*.jsonl` and `synthesis/hierarchy/assignment.json`. P+L: 54 at S13, 92 after wave 2, 135 after the safe-check batch, 179 now. Validation errors and shell-text findings count as L. Records also carry `runtime_detection` (M entries) and `raw_detection` (entries `hpc-compose scan` detects in plain scripts: 89).

| Node | Entries | P | L | S | R | M | N |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **M1 Interpretation gap** | 52 | 12 | 32 | 6 | 1 | 0 | 1 |
| M1.1 Script text not parsed as intended | 14 | 4 | 10 | 0 | 0 | 0 | 0 |
| M1.2 Defaults, precedence and option scope | 27 | 7 | 15 | 5 | 0 | 0 | 0 |
| M1.3 Submission-time state assumed at run time | 11 | 1 | 7 | 1 | 1 | 0 | 1 |
| **M2 Site and scheduler mismatch** | 32 | 0 | 8 | 15 | 1 | 5 | 3 |
| M2.1 Site names, entitlements and limits | 12 | 0 | 5 | 5 | 1 | 1 | 0 |
| M2.2 Node hardware and operating modes | 10 | 0 | 1 | 8 | 0 | 1 | 0 |
| M2.3 Scheduling delay from request shape and queue handling | 10 | 0 | 2 | 2 | 0 | 3 | 3 |
| **M3 Workload mismatch** | 82 | 1 | 25 | 17 | 3 | 23 | 13 |
| M3.1 Quantity sizing | 20 | 0 | 4 | 2 | 0 | 14 | 0 |
| M3.2 Usable parallelism | 13 | 0 | 1 | 0 | 1 | 8 | 3 |
| M3.3 Concurrency versus assigned CPUs | 13 | 1 | 5 | 3 | 0 | 0 | 4 |
| M3.4 Placement and locality | 25 | 0 | 8 | 10 | 1 | 0 | 6 |
| M3.5 GPU mapping | 11 | 0 | 7 | 2 | 1 | 1 | 0 |
| **M4 Execution-control gap** | 89 | 4 | 40 | 13 | 11 | 2 | 19 |
| M4.1 Launch structure | 27 | 1 | 15 | 1 | 6 | 0 | 4 |
| M4.2 Termination and restart | 19 | 1 | 8 | 6 | 0 | 0 | 4 |
| M4.3 Failure detection and propagation | 18 | 1 | 6 | 3 | 2 | 2 | 4 |
| M4.4 Workflow structure | 18 | 1 | 7 | 3 | 2 | 0 | 5 |
| M4.5 Concurrent instances interfere | 7 | 0 | 4 | 0 | 1 | 0 | 2 |
| **M5 Environment gap** | 54 | 5 | 17 | 4 | 6 | 1 | 21 |
| M5.1 Environment construction in the job | 17 | 0 | 8 | 2 | 2 | 0 | 5 |
| M5.2 Compatibility and runtime settings | 25 | 2 | 6 | 2 | 4 | 1 | 10 |
| M5.3 Containers | 12 | 3 | 3 | 0 | 0 | 0 | 6 |
| **M6 Shared-system externality** | 57 | 2 | 15 | 11 | 7 | 2 | 20 |
| M6.1 Scheduler load and fair use | 19 | 0 | 6 | 2 | 1 | 2 | 8 |
| M6.2 Shared storage load | 31 | 1 | 4 | 8 | 6 | 0 | 12 |
| M6.3 Security | 7 | 1 | 5 | 1 | 0 | 0 | 0 |
| **M7 Fragile or opaque script** | 33 | 5 | 13 | 6 | 3 | 2 | 4 |
| M7.1 Shell robustness | 8 | 0 | 4 | 2 | 1 | 1 | 0 |
| M7.2 Missing validation and run evidence | 14 | 4 | 3 | 4 | 1 | 0 | 2 |
| M7.3 Uncontrolled configuration change | 11 | 1 | 6 | 0 | 1 | 1 | 2 |
| **Total** | 399 | 29 | 150 | 72 | 32 | 35 | 81 |

## Still open from the review (not part of this handoff, keep tracking in `STATE.md`)

Human gates:

- H2: the user's blind screen in `screening/agreement-sample-human.csv`;
- H3: catalog review (50 conflict entries, 23 borderline, 70 agreement disagreements, AP-F29 removal candidate);
- H4: 10% quote check.

Open checks: `--nodelist` before 23.02, step sharing around Slurm 20.11 (AP-D22), and I2256. Nothing from v2 is committed yet, and `.playwright-mcp/` in the repository root needs cleanup before committing.
