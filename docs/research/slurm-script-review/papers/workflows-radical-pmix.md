# RADICAL-Pilot and PMIx/PRRTE: Executing Heterogeneous Workloads at Large Scale on Partitioned HPC Resources

## Identity and relevance

- Authors/status: Mikhail Titov, Matteo Turilli, Andre Merzky, Thomas Naughton, Wael Elwasif, Shantenu Jha; JSSPP 2022, revised proceedings published January 2023, pp. 88-107 per [ORNL metadata](https://www.ornl.gov/publication/radical-pilot-and-pmixprrte-executing-heterogeneous-workloads-large-scale-partitioned).
- Exact reading source: [workshop manuscript](https://www.jsspp.org/papers22/11.pdf), PDF creation date 8 March 2022; publisher edition not compared.
- Retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/workflows/radical-pmix.pdf`.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Supporting HPC evidence**: configuring DVM count, launch topology and Agent placement changes task setup, allocation overhead and completion (questions 1, 3, 4).
- Family: RP/Summit/PRRTE; explicitly extends 2019 homogeneous-task work with new heterogeneous synthetic workloads and partition-count comparisons. Motivating INCITE applications are not five additional evaluated datasets.

## Full-reading receipt

- **20 pages**; complete sequential untruncated ranges **1-4, 5-8, 9-12, 13-16, 17-20**. All §§1-6, 34 references, Figures 1-7 and Tables 1-2 covered.
- Visual inspection pp. **13-15** checked setup/concurrency axes, startup offset and resource-time decomposition. Tables were fully extracted. No appendix/designated supplement.
- Experiment repository `radical-experiments/summit_prrte_multi_dvm` not audited/run. No missing main text. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: p. 6 explicitly permits oversubscription in `prun` while RP itself prevents overscheduling; p. 12 excludes unexecuted tasks with setup delays up to 60 minutes from a plot; p. 14 excludes four service nodes from workload-node denominators; p. 17 warns this configuration is unsuitable for many tiny non-GPU tasks.

## Research question, design, and context

The study asks how splitting one allocation into independent PRRTE distributed virtual machines changes launch performance. RP schedules tasks and launches them through `prun`; each persistent DVM manages a subset of Summit nodes. Flat routing avoids daemon relay work, and DVMs start/stop sequentially to reduce connection pressure. A ten-second post-allocation delay precedes DVM startup. PRRTE version is `2.0a1psrvr-v2.0.0rc1-3912-gff83b55e2e`.

Synthetic executables check environment allocation and sleep; they do not perform the motivating scientific computation, GPU work or I/O. With SMT=4, nodes expose 168 schedulable hardware threads and six GPUs. Tasks comprise 90% small/short and 10% large/long; the refined 256-node workload has 7,380 tasks using 1-9 slots for 8-10 minutes and 820 using 68-84 slots for 16-20 minutes, including GPU requirements. Sizes use approximately 97% of capacity, leaving 3% slack to reduce tailing. Multi-node MPI tasks are explicitly omitted.

At 256 workload nodes/8,200 tasks, DVM count is 1, 2 or 256. Weak-scaling cases use 512/16,400, 1,024/32,800 and 2,048/65,600 nodes/tasks with 2, 8 and 32 DVMs. Four additional service nodes are reserved for sub-agents at scale and excluded from reported available workload nodes. Metrics include startup/termination overhead, task execution interval (TTX), setup distributions and resource occupancy by execution stage. The paper does not give a complete independent repetition count or define every ± term; task distributions are not campaign confidence intervals.

## Extracted evidence

**Synthesis use.** Fixed-scale DVM comparisons support a launch-latency versus bootstrap/occupancy tradeoff, while weak scaling changes several factors together. Setup censoring, service-resource exclusions and sleep-task occupancy limit the measurements; an allowed oversubscription flag is a valid layered configuration when upstream assignment prevents excess work.

| Claim/practice | Locator | Finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Excess partitioning can reduce useful allocation occupancy | §4.3 p. 11, Table 1; §5 p. 17 | From 1 to 256 DVMs on 256 nodes, total overhead rises from 51.59 to 829.57 s, despite per-DVM startup/termination falling; reported utilization falls from 85% to 65%. | Sequential startup/shutdown is part of configuration; no claim about fully parallel bootstrap. | Measurement | Task granularity and scheduler load; Preparation and runtime environment (preparation location and repetition); Preparation and runtime environment (runtime policy tuning) | Support; Qualification: sequential bootstrap makes excess partitioning costly |
| Task-only timing hides bootstrap cost | Table 2 p. 16, Fig. 4 p. 13 | The same comparison lowers task TTX from 2,417 to 2,340 s (about 3%), while startup overhead rises from 41.18 to 555.39 s. | TTX excludes startup; total overhead in Table 1 includes more than startup, so the two columns are not contradictory. | Measurement | Task granularity and scheduler load; Preparation and runtime environment (preparation location and repetition) | Method; Qualification: task-only timing excludes rising startup cost |
| Smaller DVMs shorten per-task setup at fixed total scale | Tables 1-2, pp. 11, 16 | Mean setup is 9.54/9.13/0.21 s for 1/2/256 DVMs; corresponding medians are 0.35/0.28/0.17 s. | Strong skew; improved setup does not imply improved total occupied time. | Measurement | Task granularity and scheduler load | Support; Qualification: lower skewed setup times do not ensure lower allocation time |
| Maximum viable DVM size depends on payload | §4.3 pp. 10-11 | Tested single-DVM maximum is 512 nodes without substantive payload, 256 with 8,200 tasks per 256 nodes. Larger settings fail to become ready or lose connections. | Only doubling sequence tested; exact threshold and root cause remain unknown. | Observation | Task granularity and scheduler load; Preparation and runtime environment (runtime policy tuning) | Support; Qualification; Unresolved: payload-dependent readiness failures lack an exact threshold/cause |
| Scaling can expose different bottlenecks | §4.3 pp. 14-16, Fig. 5, Table 2 | Weak-scaling task TTX is 3,208±5, 3,169±12 and 3,823±53 s; reported 2,048-node utilization is about 52%. Shared-filesystem task-script preparation is a proposed contributor. | Node count, DVM count and payload all change; filesystem explanation is tentative. Sleep-resource occupancy is not CPU/GPU computation. | Measurement/hypothesis | Task granularity and scheduler load; Storage and staging; Preparation and runtime environment (preparation location and repetition) | Support; Qualification: several scaling factors change; filesystem explanation tentative |
| Walltime expiry can censor setup measurements | §4.3 p. 12 | At 1,024 nodes, some tasks with setup delays up to 60 minutes never execute before walltime; values beyond three sigma are omitted from the plot. | Number omitted and effects on table statistics are not clearly reported. Preserve this alongside scaling claims. | Observation/limitation | Time requests; Task granularity and scheduler load | Qualification; Method: walltime censors delayed task starts and omitted-count effects are unclear |
| Oversubscription flag alone is insufficient evidence of overscheduling | §2.3 p. 6 | `prun` allows oversubscription, but RP's available-slot scheduler avoids assigning excess tasks. | Need resolved behavior across layers before labeling the flag a configuration smell. | Design | Effective concurrency; Effective submission semantics (valid resolution context) | Qualification; Background: upstream scheduling safely constrains permitted oversubscription |

## Appraisal

| Domain | Judgment/reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Real Summit launch stack, synthetic tasks informed by five applications. | Strong deployment relevance; applications themselves not evaluated. |
| Measurement/comparison | Fixed-scale DVM comparison isolates a meaningful setting; weak scaling changes multiple factors. | Prefer fixed-scale tradeoff over broad partitioning superiority. |
| Dependence/uncertainty | Repetitions/spread definitions incomplete; setup censoring disclosed but not quantified. | Descriptive outcomes; no universal bound or success-rate estimate. |
| Transparency/reproducibility | Exact PRRTE revision and data link, explicit geometry. | Reproduction possible in principle; artifact and publisher revision checks pending. |
| Context/transferability | Historical Summit LSF/JSM/PRRTE, compute-node service placement and flat routing. | Site configuration and runtime versions required for transfer to Slurm. |

Minor reporting conflicts: abstract says 65,500 tasks while experimental table says 65,600; conclusion pairs 512 nodes with 8,200 tasks, contrary to Table 2's 16,400. Extraction follows the experimental table. The paper's universal-sounding fourfold-DVM scaling guidance is supported only by the selected sequence, not an exhaustive optimum search.

## Implication for the Slurm review

- Contribution: count allocation startup, termination and service resources when evaluating task batching/partitioning. Check actual completion and censored tails, not just task-rate distributions.
- Does not establish: a universally optimal number of runtime partitions, current Slurm behavior or useful GPU efficiency.
- Information requirement: complete allocation geometry, launcher/runtime topology, task resource requirements and event/completion evidence.
- Qualification: partitioning can improve launch latency and worsen allocation utilization simultaneously; permitted oversubscription may be constrained safely by an upstream scheduler.
- Follow-ups: *Job Management with mpi_jm* and *TaskWorks* are discovery candidates; no new full-read counts here.
- Decision: **Include, Supporting HPC evidence, full_read**; human validation pending.
