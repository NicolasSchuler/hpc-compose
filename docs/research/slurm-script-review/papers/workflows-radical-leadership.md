# Design and Performance Characterization of RADICAL-Pilot on Leadership-class Platforms

## Identity and relevance

- Authors/year/status: Andre Merzky, Matteo Turilli, Mikhail Titov, Aymen Al-Saadi, Shantenu Jha; 2021 manuscript, subsequently cited as IEEE TPDS. This reading uses the preprint, not a compared publisher edition.
- Identifier/source: [arXiv:2103.00091v2](https://arxiv.org/abs/2103.00091v2), 2 November 2021; [PDF](https://arxiv.org/pdf/2103.00091v2).
- Retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/workflows/radical-leadership.pdf`.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Supporting HPC evidence**: pilot size, launcher configuration, execution partitioning and runtime installation location affect throughput, idle time and failure (review questions 1, 3, 4).
- Family: RADICAL-Pilot (RP), earlier Titan pilot experiments, Summit launch characterization and later partitioned PRRTE paper. arXiv flags textual overlap with 1801.01843. Treat system descriptions and possibly reused Titan data as dependent; Summit heterogeneity and Frontera campaign are distinct reported experiments, not evidence of independent research groups.

## Full-reading receipt

- **12 pages**, sequential complete ranges **1-4, 5-8, 9-10, 11-12**, including §§I-V, acknowledgements, references 1-48 and author biographies. A truncated 9-12 response was discarded and both ranges reread.
- Figures 1-10 and Table I covered; rendered pp. **8-11** inspected for resource-utilization denominators, task-event traces, execution timelines and RAPTOR plots.
- Poppler issued an xref reconstruction warning. The recovered text was continuous and the evidence-bearing pages rendered legibly; no missing claim-bearing content was identified. No appendix/designated supplement. Linked experiment repository was not audited or executed.
- **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: §IV-A p. 6 deliberately excludes emulated I/O from Titan experiments; p. 8 says Titan and Summit results are not directly comparable; p. 9 reports DVM and task failures despite successful scheduling; p. 11 explicitly calls for common pilot benchmarks because cross-system comparisons remain difficult.

## Research question, design, and context

The paper asks whether RP can execute heterogeneous task workloads at leadership scale and where overhead arises. Pilots acquire batch resources; an Agent schedules and launches tasks using site-specific execution methods. Five experiments evaluate homogeneous emulated molecular dynamics on Titan, heterogeneous synthetic CPU/GPU tasks on Summit, and real OpenEye Python docking functions on Frontera.

Titan weak scaling uses 32-4,096 tasks, each using 32 cores and approximately 828±14 seconds; strong scaling uses 16,384 tasks over 16,384-65,536 worker cores. Synapse emulates GROMACS-derived CPU work but omits I/O because filesystem variation would dominate. Summit tests use 1,024 or 4,097 nodes, tasks lasting 500-900 seconds, 1-42 CPUs and zero or six GPUs, with MPI and non-MPI forms. Strong-scaling task totals differ slightly (24,784 and 24,552), so they are not an identical fixed workload. Frontera runs 126,471,524 function calls on 7,000 nodes/392,000 cores, partitioned into 70 masters and 6,930 workers.

Metrics include elapsed execution, event delays and fractions of allocated resource-time spent executing, idle or in runtime overhead. Resource utilization is accounting from task/event states, not measured useful CPU instructions. Table I's run counts primarily enumerate scale configurations, not independently replicated campaigns; the text describes repetitions but gives no comprehensive repetition schedule. Tracing raises an example run from 1,045.5±29.4 to 1,069.2±49.5 seconds, about 2.5%; reported experiments include tracing. Data/scripts are linked at `radical-experiments/rp.paper`, not checked here.

## Extracted evidence

**Synthesis use.** The RP experiments support launch/tail amortization, completion-state handling and shared-runtime startup costs, with selected recovery and task-failure observations. Runtime, platform and workload changes are bundled and some Titan evidence recurs in the pilot family; high occupancy and proposed node-local or multi-pilot remedies are not isolated benefits or general reliability guarantees.

| Claim/practice | Locator | Finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| More generations amortize launch and tail costs | §IV-B pp. 7-8, Table I, Figs. 6-7 | Titan weak-scaling resource utilization falls from 81% to 34%; strong-scaling runs reach 85-93% because later generations reuse cores as preceding tasks finish. | Homogeneous emulated CPU workload, historical scheduler/ORTE; percentage overhead of elapsed time and percentage resource-time are different denominators. | Measurement/author explanation | Task granularity and scheduler load; Capacity and scaling | Support; Qualification: generation count changes launch/tail amortization and accounting boundaries |
| Task completion acknowledgement can extend allocation occupancy | §IV-C p. 8, Fig. 8 p. 9 | Mean completion-notification delay rises from 29±16 seconds for 512 tasks to 135±107 for 4,096; mean launch preparation remains roughly 35-41 seconds but becomes variable. | ORTE-era Titan traces; reported spreads are task-event variability, not a confidence interval on a treatment effect. | Measurement | Steps and lifecycle; Task granularity and scheduler load | Support; Qualification: completion acknowledgement extends allocation occupancy |
| Partitioned launch mitigates one bottleneck without eliminating others | §IV-D p. 9 | Summit uses at most 256 nodes per PRRTE DVM: four DVMs at 1,024 nodes and sixteen at 4,097, with one Agent node. Two DVMs fail in the larger weak-scaling run; remaining DVMs still receive the tasks. | Improved scheduler, different launcher, platform and workloads change together; no isolated ORTE-versus-PRRTE effect estimate. | Configuration/observation | Task granularity and scheduler load; Steps and lifecycle; Preparation and runtime environment (runtime policy tuning) | Support; Qualification: partitioned launch recovery coexists with DVM failures; changes bundled |
| Shared runtime installation can delay many concurrent starts | §IV-D pp. 9-10, Fig. 9 | Summit utilization is 77%/41% for weak scaling and 76%/38% for strong scaling at the two node counts. Authors attribute much lost time to concurrent small I/O on the filesystem hosting PRRTE; 1,148 task failures further reduce utilization in the larger weak run. | Attribution is trace-based; node-local installation is proposed, not benchmarked. DVM recovery does not imply every task succeeded. | Measurement/author explanation | Storage and staging; Preparation and runtime environment (preparation location and repetition); Task granularity and scheduler load | Support; Qualification: attributed shared-runtime I/O and task failures; node-local remedy untested |
| Large function campaigns can use partitioned workers efficiently | §IV-E p. 10, Fig. 10 p. 11 | With 70 masters, reported overall utilization is 90%, reaching 98% for roughly 3,000 seconds; throughput averages about 37,000 calls/s, peaking around 40,000. | Single exceptional-scale campaign, tuned filesystem/libraries/Python. No otherwise-identical unpartitioned control. | Measurement | Task granularity and scheduler load | Support; Qualification: one tuned campaign lacks an otherwise-identical partitioning control |
| Allocation lifetime includes the final task tail | §IV-D p. 9 | A pilot cannot release all acquired resources until its remaining tasks complete; delayed starts therefore produce both launch waste and a longer final tail. | Multi-pilot partitioning is recommended for this case, but the proposed four-pilot alternative is not directly evaluated here. | Mechanism/prescription | Capacity and scaling; Steps and lifecycle; Task granularity and scheduler load | Support; Advice; Qualification: final-task tails persist; alternative pilot split untested |

## Appraisal

| Domain | Judgment/reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Three major platforms and multiple task forms; selection is capability-driven. | Strong mechanism evidence, no prevalence estimate for user mistakes. |
| Measurement/comparison | Authors explicitly forbid direct Titan/Summit comparison; several changes are bundled. | No single-knob speedup inference. |
| Dependence/uncertainty | Earlier RP family overlap, incomplete repetition reporting and one Frontera campaign. | Do not pool these reports as independent replications. |
| Transparency/reproducibility | Detailed tables/traces and artifact link; artifact not audited. | Published descriptions support extraction; reproduction remains pending. |
| Context/transferability | Historic launch stacks and specially tuned Frontera filesystem. | Site/runtime evidence is essential before recommending the same partition sizes. |

Reporting qualification: §IV-E calls concurrency “tasks/s” although Fig. 10b measures a count. Its claim that 390,000 concurrent calls, a 34-second average duration and approximately 37,000 completions/s are mutually consistent is not arithmetically explained; retain the separately plotted quantities and avoid deriving an average duration or universal throughput law. Some core/node counts also include Agent resources while workload counts do not.

## Implication for the Slurm review

- Contribution: pilot configuration includes allocation width, launcher partitioning, runtime deployment and workload granularity. Whole-allocation timelines can expose launch and tail costs hidden by internal scheduler throughput.
- Does not establish: Slurm-specific prevalence, universally optimal DVM size, or independent causal benefits of one setting.
- Information requirement: resolved pilot/task resource configuration, runtime/site filesystem placement, task duration distribution and event traces; script text alone is insufficient.
- Qualification: successful scheduling and DVM recovery can coexist with individual task failures; high steady-state occupancy can coexist with expensive startup/tails.
- Follow-ups: *Using Pilot Systems to Execute Many Task Workloads on Supercomputers* and *RADICAL-Pilot and PMIx/PRRTE* are separately queued family members; no additional count from references alone.
- Decision: **Include, Supporting HPC evidence, full_read**; human validation and family/data-overlap checks pending.
