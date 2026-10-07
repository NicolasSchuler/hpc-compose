# Balsam: Automated Scheduling and Execution of Dynamic, Data-Intensive HPC Workflows

## Identity and relevance

- Authors, year, status: Michael A. Salim, Thomas D. Uram, J. Taylor Childers, Prasanna Balaprakash, Venkatram Vishwanath, Michael E. Papka; PyHPC 2018 paper, read its 2019 arXiv deposit.
- Identifier/source: [arXiv:1909.08704v1](https://arxiv.org/abs/1909.08704v1); DOI not verified.
- Edition/retrieval/source: v1, 18 September 2019; retrieved 2026-10-03, `/private/tmp/icpe-slr-corpus/workflows/balsam-dynamic.pdf`.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Supporting HPC evidence**, connecting task packing, database concurrency, MPI launch mode and fork configuration to execution throughput and failures (questions 1, 3, 4).
- Family: earlier Balsam edge service and later real-time Balsam report are related systems, not independent replications. DeepHyper supplies two workloads; its scientific search accuracy is not evaluated here.

## Full-reading receipt

- **12 pages**, verified by `pdfinfo`; complete sequential untruncated reads **1-4, 5-8, 9-12**.
- Covered sections I-V, pp. 1-10; all 20 references p. 11; Appendix VI pp. 11-12; listings 1-6 and figures 1-6. The appendix's SQLite concurrency explanation and MPI fork failures are included below.
- Visually inspected pp. **9-10**, checking occupancy/scaling plots and the water potential-energy surface. Other diagrams/listings were legible in extraction.
- No separately designated supplement found. Linked source and documentation were not audited; experiments were not reproduced.
- **full_read** of this edition. Human validation: **pending; produced by an AI reader**.

Beyond-abstract observations: p. 6 separates serial and MPI launcher modes; pp. 8-9 use different denominators for active-window versus whole-allocation throughput; Appendix VI reports failed forks and a remedy with a substantial runtime cost.

## Research question, design, and context

Balsam asks how a database, decoupled launcher and elastic submission service can execute changing collections of HPC tasks. Tasks specify nodes, ranks per node, walltime and packing count. Serial mode wraps forked single-node tasks inside one MPI launch; MPI mode issues separate launches for tasks, retaining fault isolation but potentially burdening the resource manager. Automatic submission groups runnable tasks under user-specified queue/node/walltime policies. That architecture does not imply every capability was benchmarked.

Evaluation uses Theta (4,392 64-core Xeon Phi nodes, Cobalt) and Cooley (126 12-core nodes, each with a dual-GPU K80). DeepHyper random RNN search runs one serial worker per Theta node; a Cooley Bayesian convolutional-network search runs two workers per node. Software includes Python 3.6.3, TensorFlow 1.3.1, Keras 2.0.9 and scikit-optimize 0.4. PostgreSQL transactions are compared with a custom SQLite serialization workaround. Node counts scale from 128 to 1,024; task duration, completed evaluations per hour and occupied-worker fractions are measured. The appendix defines the Theta worker denominator as allocated nodes minus two.

A separate NWChem 6.6 experiment evaluates 1,600 water geometries using SCS-MP2/aug-cc-pVTZ, with 64 MPI ranks across two nodes per task inside one 128-node Theta allocation. It measures completion time including input staging and MPI launches. Independent campaign repetition counts, randomization and confidence intervals are not reported. The runtime/search comparison is not a fixed-budget ML accuracy comparison.

## Extracted evidence

**Synthesis use.** Balsam contributes conditional packing/launch evidence, full-allocation accounting and a concrete fork-safety tradeoff. Database/runtime implementation differences, active-window denominators and an unmatched launch-rate comparison limit benefit claims; resource estimation features described as future work are method requirements, not evaluated capabilities.

| Claim/practice | Locator | Source-supported finding | Conditions and uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Database concurrency can limit packed short-task throughput | IV.A pp. 8-9, Figs. 3-4; Appendix VI | Little occupancy difference at 128 nodes; at 1,024, the SQLite implementation fluctuates around 30-80% worker occupancy while PostgreSQL stays near full occupancy for most of the run. | SQLite adapter/workaround serialized writes and lost Django transaction support; not a universal claim about all SQLite applications. | Measurement/mechanism | Task granularity and scheduler load; Preparation and runtime environment (runtime policy tuning) | Support; Qualification: specific serialized database adapter limits throughput |
| Active-window throughput differs from allocation efficiency | IV.A pp. 8-9 | 5,328 tasks completed in a 54.31-minute active interval give 5.75 tasks per node-hour against an inverse-median ideal of 5.80. Including the full hour gives 5.20, reported as 90% efficiency. | Active interval excludes four minutes before random search and two minutes of incomplete tail work. These are task-throughput ratios, not CPU utilization. | Measurement | Task granularity and scheduler load; Capacity and scaling | Method; Qualification: active-window throughput differs from allocation efficiency |
| Scale-out retained most throughput in this workload | Fig. 4 p. 9 | Reported evaluation rates rise from 770.1/hour at 128 nodes to 5,886.2/hour at 1,024 nodes, approximately 96% weak-scaling efficiency. | Uses an approximately 54.5-minute active window; no independent uncertainty intervals. | Measurement | Task granularity and scheduler load | Support; Qualification: active-window weak scaling without independent intervals |
| Task resource shape and launch mode determine useful packing | III.C pp. 5-6; IV.B p. 10 | Two-node MPI tasks lasting 8-30 seconds (mean 11) complete 1,600 evaluations in 9 min 56 s from launcher start to last completion, about 2.7 tasks/s including staging and launch. | Compared in prose with a typical one-launch-per-second recommendation, not a measured matched baseline. | Measurement; author comparison | Task granularity and scheduler load | Support; Qualification: measured packed execution lacks a matched native-launch baseline |
| Fork-safety configuration can trade reliability for speed | Appendix VI p. 12 | Twelve tasks segfaulted during fork at 1,024 nodes. `MPICH_GNI_FORK_MODE=FULLCOPY` removed observed sporadic failures but median total task time rose from 621 to 781 s; 90th-percentile training time rose from 614 to 1,787 s. | Total task and training-component timings have different denominators. Root cause remained unresolved; loading/preprocessing were unaffected. | Observation and configuration experiment | Preparation and runtime environment (runtime compatibility) | Support; Qualification; Unresolved: fork remedy trades observed reliability for time; root cause unresolved |
| Resource requests require workload knowledge | III.D p. 7; V p. 10 | Queue policy bounds node counts/walltimes; task estimates guide packing. Accurate automatic runtime prediction and data-local sequential co-location are future work. | Do not describe these future mechanisms as evaluated Balsam features. | Design/limitation | Capacity and scaling; Time requests; Task granularity and scheduler load | Method; Qualification: resource estimates guide packing; automatic prediction remains future work |

## Appraisal

| Domain | Judgment and supporting reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Two developer-selected scientific workloads and two systems; direct packing/launch configuration evidence. | Mechanisms are relevant, prevalence is unknown. |
| Measurement/comparison | Explicit timing windows and appendix denominator help; SQLite implementations differ in concurrency support. | Retain whole-allocation efficiency and implementation conditions. |
| Dependence/uncertainty | No repeated-campaign count/error bars; same project supplies runtime and applications. | No independent replication or portable precise performance guarantee. |
| Transparency/reproducibility | Versions, listings, deployment details and failure appendix supplied; artifacts not inspected here. | Reproduction and code-level verification pending. |
| Context/transferability | Cobalt/Cray execution, not Slurm measurements; workload duration and launcher semantics matter. | Transfer conditional mechanisms rather than exact thresholds. |

## Implication for the Slurm review

- Contribution: evidence for matching task grouping, per-task resources and launch mode to duration/concurrency; measure database/launcher bottlenecks and full-allocation time, not occupancy alone.
- Does not establish: an unconditional advantage of pilots, Slurm-specific launch rates, CPU efficiency from busy-worker counts, or fault-free execution at scale.
- Information requirement: script/resource metadata plus intended task parallelism and runtime evidence; site MPI/fork support and database deployment cannot be inferred from script syntax alone.
- Qualifications: persistent wrappers need fork-compatible software; separate MPI launches can stress management services; a safety configuration may increase scientific runtime.
- Follow-up discoveries, unread: reference 10, *Supporting task-level fault-tolerance in HPC workflows by launching MPI jobs inside MPI jobs*, DOI [10.1145/3150994.3151001](https://doi.org/10.1145/3150994.3151001); reference 11, *Enabling high job throughput for uncertainty quantification on BG/Q* (Cram, SciComp 2014).
- Decision: **Include, Supporting HPC evidence, full_read**; human validation pending.
