# Parsl: Pervasive Parallel Programming in Python

## Identity and relevance

- Authors/year/status: Yadu Babuji, Anna Woodard, Zhuozhao Li, Daniel S. Katz, Ben Clifford, Rohan Kumar, Lukasz Lacinski, Ryan Chard, Justin M. Wozniak, Ian Foster, Michael Wilde, Kyle Chard; HPDC 2019.
- Identifier/source: [10.1145/3307681.3325400](https://doi.org/10.1145/3307681.3325400); [project-hosted manuscript](https://parsl-project.org/publications/babuji19parsl.pdf), internally marked arXiv:1905.02158v2, 18 May 2019.
- Retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/workflows/parsl.pdf`. Publisher edition not compared.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Supporting HPC evidence**: executor selection, task duration, worker count and elasticity explicitly change latency, scaling and allocation utilization (questions 1, 3, 4).
- Family: Parsl, PyDFlow and later RPEX integration; five motivating applications are examples, not five measured evaluations in this paper.

## Full-reading receipt

- **12 pages**, verified by `pdfinfo`; complete consecutive untruncated reads **1-4, 5-8, 9-12**. An initial combined tool response truncated pp. 1-4; the entire range was re-read in a separate untruncated call before proceeding.
- All sections 1-7, acknowledgement, 39 references, Tables 1-2, Figures 1-7 and Listing 1 read; no appendix/designated supplement.
- Visual inspection pp. **9-11** checked latency distributions, scaling axes, Table 2 footnotes, elasticity DAG and worker timeline. Figure 7's textual recommendations were fully extracted.
- Code repository not audited or rerun. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: p. 6 defines blocks as allocation units; p. 7 recommends multiple MPI worker pools to limit failure propagation; p. 10 explicitly identifies HTEX/EXEX scale maxima as allocation-budget bounds rather than measured failure ceilings.

## Research question, design, and context

Parsl separates Python task dependencies from execution configuration, including provider, launcher, worker count, allocation size and duration. HTEX uses node managers and batching; EXEX uses hierarchical MPI communication; LLEX removes tracking/provisioning features to reduce latency. The paper asks whether this separation supports different scientific execution patterns, then benchmarks executors rather than the five motivating scientific applications.

Tests use Midway's 28-core Intel E5-2680v4 nodes with 64 GB/Infiniband and Blue Waters XE nodes with 16 AMD cores/32 integer scheduling units and 64 GB. The latter experiments deploy 32 workers/node. Latency uses two preconnected Midway nodes and 1,000 sequential tasks, explicitly excluding worker provisioning. Strong scaling uses 50,000 independent no-op or 10/100/1,000-ms sleep tasks; FireWorks is limited to 5,000 tasks by allocation budget. Weak scaling uses ten tasks/worker. IPP, Dask and FireWorks are compared with one worker per execution unit and caching disabled. Maximum-throughput tests use 50,000 no-op tasks on Midway; maximum-connected-worker tests use Blue Waters defaults. Thus Table 2 combines measurements from different machines.

Elasticity uses a synthetic four-stage DAG alternating twenty 100-second tasks with one 50-second task. Worker utilization is task walltime divided by acquired-worker walltime, not CPU utilization (the tasks sleep). Independent repeated-run counts, confidence intervals and exact software versions are not reported. The latency histogram samples tasks within a run, not independent site campaigns.

## Extracted evidence

**Synthesis use.** Executor measurements support task-size/scale-dependent execution choices and a turnaround-versus-worker-occupancy tradeoff. Preconnected-worker timings and sleep/no-op workloads do not measure provisioning or CPU efficiency; historical recommendations, allocation-limited maxima and unevaluated failure-isolation advice remain separately coded.

| Claim/practice | Locator | Finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Executor choice trades functionality for latency | §§4.3, 5.1 pp. 7, 9, Fig. 3 | Average measured latency is 3.47 ms for LLEX, 6.87 for HTEX, 9.83 for EXEX, 11.72 for Parsl-IPP and 16.19 for Dask. LLEX omits worker-loss detection and elasticity. | Preconnected workers, small tasks, two Midway nodes; no allocation/startup time. | Measurement/design | Task granularity and scheduler load; Steps and lifecycle | Support; Qualification: lower internal latency omits lifecycle features and provisioning |
| Throughput and maximum scale are different objectives | §§5.2-5.3 p. 10, Table 2 | Dask reaches 2,617 no-op tasks/s on Midway versus HTEX 1,181 and EXEX 1,176. On Blue Waters, HTEX reaches 65,536 and EXEX 262,144 workers without reaching a failure limit. | Different machines for columns; these maxima are allocation-limited. Other framework limits reflect tested defaults/historical versions. | Measurement | Task granularity and scheduler load | Method; Qualification: throughput and allocation-limited scale use different machines |
| Elasticity exchanges turnaround for occupied-worker efficiency | §5.4 pp. 10-11, Figs. 5-6 | Worker utilization changes from 68.15% to 84.28%, while makespan increases from 301 to 331 seconds. | Single synthetic DAG; reported 23.6% utilization gain is relative, not percentage points; no CPU-work interpretation. | Measurement | Capacity and scaling | Support; Qualification: elasticity improves sleeping-worker occupancy while delaying completion |
| Workload and scale condition executor guidance | §7 p. 12, Fig. 7 | Authors recommend LLEX for interactive work on at most ten nodes; HTEX for batch work up to roughly 1,000 nodes with duration/node-count at least 0.01 s; EXEX at larger scale with tasks at least a minute. | Historical author guidelines, not universal measured thresholds or current configuration rules. | Prescription based on characterization | Task granularity and scheduler load | Advice; Qualification: historical workload/scale guidance is not a portable threshold |
| Allocation blocks constrain elasticity | §§4.2.3, 4.4 pp. 6, 8 | Batch requests scale in blocks, and queue delays can complicate automatic growth/shrinkage. | Configuration mechanism; elasticity benchmark does not characterize arbitrary queue congestion. | Design/limitation | Capacity and scaling; Task granularity and scheduler load | Method; Qualification: block granularity and queue delays constrain elasticity |
| MPI pool size affects failure scope | §4.3.2 p. 7 | Authors recommend dividing an allocation into multiple smaller MPI worker pools because one job/node failure may terminate an MPI application. | No fault-injection experiment in this paper. | Prescription/mechanism | Steps and lifecycle | Advice; Qualification: smaller MPI pools limit failure scope without fault-injection evidence |

## Appraisal

| Domain | Judgment/reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Two HPC platforms, multiple executor modes; synthetic tests dominate. | Relevant configuration mechanisms, not scientific workload effect sizes. |
| Measurement/comparison | Explicit provisioning exclusion, task counts and Table 2 footnotes; FireWorks task count differs. | Avoid unconditional performance rankings or cross-column combinations. |
| Dependence/uncertainty | Repeated-campaign count/statistical intervals absent; within-run latency distributions only. | Precise means are descriptive and version/site-bound. |
| Transparency/reproducibility | Configuration listing and source link, but no versioned benchmark artifact audited here. | Reproduction pending. |
| Context/transferability | Includes Slurm provider configuration but evaluation mainly concerns executor internals. | Transfer task-size/worker/allocation reasoning, not literal historic limits. |

## Implication for the Slurm review

- Contribution: executor, worker and block configuration must match task granularity and desired latency/throughput; measure whole-allocation costs alongside internal task latency and worker occupancy.
- Does not establish: CPU efficiency from sleep-task occupancy, universal superiority, or failure-free operation at arbitrary scale.
- Information requirement: launch/executor and allocation configuration plus task duration, dependency width, availability delays and failure/recovery requirements.
- Qualifications: faster execution and better resource utilization can conflict; sharing a scheduler allocation does not require one failure-coupled MPI pool.
- Follow-ups, unread: *Scheduling Many-Task Workloads on Supercomputers: Dealing with Trailing Tasks*; *Supporting Task-level Fault-Tolerance in HPC Workflows by Launching MPI Jobs inside MPI Jobs*. RPEX has its own record.
- Decision: **Include, Supporting HPC evidence, full_read**; human validation pending.
