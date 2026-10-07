# Workflow Task Clustering for Best Effort Systems with Pegasus

## Identity and relevance

- Authors/year/status: Gurmeet Singh, Mei-Hui Su, Karan Vahi, Ewa Deelman, Bruce Berriman, John Good, Daniel S. Katz, Gaurang Mehta; Mardi Gras Conference 2008 paper.
- DOI/source: [10.1145/1341811.1341822](https://doi.org/10.1145/1341811.1341822); [author-hosted paper](https://scitech.group/files/publications/singh2008clustering.pdf).
- Edition/retrieval/path: unversioned eight-page manuscript, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/workflows/pegasus-clustering.pdf`.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Supporting HPC evidence** for grouping, allocation shape and queue-wait/concurrency tradeoffs (questions 1, 3, 4).
- Family: Pegasus/Montage series; related provisioning and overhead papers share authors, system and application. Related PMC/CyberShake paper uses a different application and later implementation, not an independent replication here.

## Full-reading receipt

- **8 pages**, verified with `pdfinfo`; complete sequential untruncated reads **1-4, 5-8**.
- All sections 1-7, acknowledgement, 35 references, Table 1 and Figures 1-13 read. No appendix or designated supplement.
- Visual checks pp. **5-6**: overlay architecture, completion-time comparison and the backfill-window output. Other diagrams, axes and table entries were clear in extraction.
- Source code/data not separately inspected or reproduced. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: p. 3 requires convex clusters so dependencies do not create impossible inter-cluster ordering; p. 5 says records differing widely were removed before averaging; p. 6 explicitly cautions that a faster overlay can use allocated resources less efficiently.

## Research question, design, and context

The study asks how workflow task clustering changes completion time on shared batch resources. Montage builds one-, two- and four-square-degree mosaics of M17, with respectively 201, 724 and 3,008 tasks. Table 1 reports average module runtimes of 10-131 seconds. Tasks communicate via files on NFS; this grouping does not eliminate those communication costs. Tests use the live NCSA TeraGrid cluster, PBS/Condor-G and DAGMan; processor model, software versions and concurrent site load traces are not reported.

Level grouping creates one, five or ten clusters per level, executing tasks sequentially within each cluster and requesting the sum of constituent walltimes. Label-plus-level grouping additionally combines levels 3-4 and 5-7. The baseline submits unclustered tasks. Means usually represent three runs; the largest unclustered workflow was run only once. The authors also discard execution records differing widely from the others, without reporting a numerical rule or excluded count. These design choices constrain causal interpretation under changing queue loads.

An overlay experiment requests eight processors through a Condor Glidein job for 10, 20 or 30 minutes according to workflow size, then groups tasks into eight clusters per level. Completion time includes the Glidein's initial queue wait. Three overlay runs are averaged. Metrics are workflow completion time and average task/cluster slowdown, defined as (queue wait plus runtime)/runtime. Head-node load reduction and accounting benefits are explanations, not separately measured outcomes.

## Extracted evidence

**Synthesis use.** The live-site case supports conditional task grouping while distinguishing grouping alone from a persistent-allocation overlay. Queue conditions, unequal baseline replication and unspecified outlier removal limit numerical effects; longer requests, lost parallelism and idle allocation capacity qualify the turnaround gains.

| Claim/practice | Locator | Finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Grouping reduced observed turnaround | §4.1 p. 4, Fig. 8 | Averaging the three grouping factors, reported reductions are 68%, 72% and 65% for the three sizes; best level-only result is 82% for the largest workflow with ten clusters per level. | Live queue conditions; largest unclustered baseline has one run; outlier filtering not specified. | Measurement | Task granularity and scheduler load | Support; Qualification: live queue, sparse baseline replication and unspecified filtering |
| Larger groups can lose scheduling opportunities | §4.1 p. 4 | For the largest workload, fewer clusters per level increases completion time. Authors explain this through longer requested walltimes, less backfilling or slower queues. | Queue-mechanism explanation is not isolated by a controlled scheduling experiment. | Measurement plus explanation | Task granularity and scheduler load; Time requests | Support; Qualification: longer-group queue explanation is not independently isolated |
| Headline 97% reduction combines overlay and clustering | §5 pp. 5-6, Fig. 12 | Four-degree workflow averages 24 minutes with eight-processor Glidein and grouping, versus 816 minutes unclustered. | Initial allocation wait included; combined intervention, not clustering alone; baseline replication differs. | Measurement | Task granularity and scheduler load | Support; Qualification: overlay and grouping change together; baseline replication differs |
| Faster completion can coexist with lower allocation utilization | §5 p. 6 | Serial workflow levels leave seven of eight allocated processors idle in the simple example; ordinary independent jobs release resources when finished. | Mechanistic example, not an empirical utilization percentage. | Explanation/counterexample | Task granularity and scheduler load; Capacity and scaling | Qualification: faster turnaround can leave allocated processors idle |
| Grouping must preserve ordering | §3 pp. 2-3, Figs. 3-5 | All paths between two tasks in a cluster must stay inside it; otherwise best-effort allocation cannot guarantee required co-scheduling. Label groups are topologically ordered and run sequentially. | Current implementation limitation; parallel intra-cluster dependency management is future work. | Design/constraint | Task granularity and scheduler load; Steps and lifecycle | Method; Background: dependency-preserving grouping is an implementation constraint |
| Allocation shape is a workflow/site decision | §5 p. 6, Fig. 13 | Processor count trades runtime against queue availability; `showbf` exposes a possible eight-processor, roughly 38-minute window. | Illustrative snapshot, not guaranteed start time; user limits/other policy may still intervene. Automatic queue-prediction optimization is future work. | Illustration/prescription | Capacity and scaling; Time requests | Advice; Qualification: backfill window is illustrative, not a guaranteed start |
| Benefits depend on granularity | §7 p. 7 | Authors expect less benefit for longer tasks and caution against clusters with long walltime requests. | No universal grouping threshold or optimal factor established. | Qualified conclusion | Task granularity and scheduler load; Time requests | Advice; Qualification: long tasks and long group limits may reduce benefit |

## Appraisal

| Domain | Judgment/reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Three sizes of one data-intensive astronomy application on one operational site. | Mechanism relevance; no prevalence or application-general effect estimate. |
| Measurement/comparison | Queue-inclusive timing useful; shared-load confounding, single largest baseline, and bundled overlay/grouping. | Treat reductions as observed case results, not controlled causal constants. |
| Dependence/uncertainty | Small repeat count; unspecified exclusion of distant results; no intervals or retained/raw distribution. | Material uncertainty and possible selection effect; reporting gap does not establish misconduct. |
| Transparency/reproducibility | Explicit grouping/request values and task counts; versioned artifacts and raw data absent. | Independent reproduction limited. |
| Context/transferability | PBS/Condor/TeraGrid, historically specific; task and allocation tradeoffs remain conceptually relevant. | No direct Slurm option recommendation without site/workload evidence. |

## Implication for the Slurm review

- Contribution: longstanding empirical support for conditional fine-task grouping; record both turnaround and allocated-resource efficiency, distinguish batching from persistent allocation, and check dependency-preserving grouping.
- Does not establish: universal pilot superiority, an optimal group size, a standalone 97% clustering benefit, or measured head-node pressure reduction.
- Information requirement: script launch pattern, DAG/dependency structure, per-task duration, requested walltime/processor count, queue policy and runtime evidence.
- Qualifications: large groups lose concurrency/backfill flexibility; overlays can idle resources; firewall compatibility and allocation limits matter.
- Follow-ups, unread unless separately recorded: *Performance Impact of Resource Provisioning on Workflows*; *Optimizing Grid-Based Workflow Execution*; *Overhead Analysis of Grid Workflow Applications*; *A Provisioning Model and its Comparison with Best-Effort for Performance-Cost Optimization in Grids*.
- Decision: **Include, Supporting HPC evidence, full_read**; preserve substantial comparison/uncertainty caveats; human validation pending.
