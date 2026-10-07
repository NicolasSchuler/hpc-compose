# A Performance Analysis of Task Scheduling for UQ Workflows on HPC Systems

## Identity and relevance

- Authors, year, venue/publication status: Chung Ming Loi, Anne Reinarz, Linus Seelinger, William Hornsby, James Buchanan, Mikkel Lykkegaard; 2025. Read the arXiv manuscript associated with ISC 2025, not a separately compared publisher edition.
- DOI/arXiv and primary source URL: [arXiv:2503.22645v2](https://arxiv.org/abs/2503.22645v2); [PDF](https://arxiv.org/pdf/2503.22645v2).
- Exact edition, retrieval date, local source path: v2, 1 April 2025; retrieved 2026-10-03, `/private/tmp/icpe-slr-corpus/workflows/uq-task-scheduling.pdf`.
- Reader and lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance class and specific connection to a review question: **Direct**. Compares individual Slurm submissions with HyperQueue (HQ) within Slurm allocations, including task time requests, allocation sizes, initialization, and queue overhead (questions 1, 3, 4).
- Related reports/shared dataset or study family: UM-Bridge/HyperQueue; GS2/GP physics datasets derive from cited earlier research. Those physics studies are not independent scheduling evaluations. The Flux comparison and HyperQueue poster in the references are separate discovery leads.

## Full-reading receipt

- Total pages and consecutive ranges actually read: **14**, `pdfinfo` verified; complete sequential untruncated reads **1-4, 5-8, 9-11, 12-14**.
- Coverage: introduction and implementation pp. 1-5; GS2, GP, and integral background pp. 5-7; experimental design and metrics pp. 7-8; comparisons pp. 8-10; conclusion p. 10; acknowledgements and all 41 references pp. 11-12; Appendix A pp. 13-14. All three tables and six figures covered through text/captions and visual checks as needed.
- Visual inspection: pp. **8-10, 13-14**, including Table III and all main/appendix result plots. Confirmed log axes, box/mean/median distinctions, queue-concurrency conditions, and large outliers; no plot values digitized.
- Supplements: Appendix A fully read. Public code/data link is supplied (`github.com/chun9l/UMBridge_Loadbalancer`); repository, raw logs, dependencies, and external physics papers were not audited or rerun. No missing main text; no separate designated supplement identified.
- Status: **full_read** for this edition. Human validation: **pending; produced by an AI reader**. No parent check beyond the lane's pilot is claimed.

Specific observations beyond the abstract: p. 7 includes queue wait in overhead and defines CPU time at the scheduled-job boundary; p. 8 inserts at least five server-information jobs only in HQ; p. 10 explicitly limits the demonstrated workloads to embarrassingly parallel cases; Appendix A exposes a third, UM-Bridge/Slurm implementation rather than silently treating interface overhead as zero.

## Research question, design, and context

The study asks whether an HQ-backed UM-Bridge load balancer can improve scheduling for many variable-duration UQ evaluations. Hamilton8 standard nodes have two AMD EPYC 7702 processors, 128 cores, 246 GB user-available RAM, local SSD and InfiniBand; hyperthreading is disabled (p. 7). It is a live shared cluster, approximately 60 online users and 700 running jobs at testing; no exclusive queue or priority was used. Tests were spread over days to mitigate submission deprioritization. Exact scheduler/HQ versions and randomized execution order are not reported.

Four workloads are used: NumPy eigenproblems of sizes 100 and 5000, linear initial-value GS2 simulations with seven sampled inputs, and a pretrained GP surrogate. Each benchmark has 100 evaluations per scheduler with either two or ten jobs kept in the queue. Seeded inputs are reused; the number of independent repeated benchmark campaigns is unclear. GS2 uses eight cores/32 GB; the others one core/4 GB. Table III specifies differing Slurm task limits and HQ allocation/task limits: GS2 has 240-minute Slurm task limits, 36,000-minute HQ allocation limit, 15-minute HQ task requests and 240-minute task limits. These are study settings, not recommended defaults.

The baseline is the users' Python-driven individual Slurm submissions, independent of UM-Bridge. HQ acquires persistent resources once, then runs model servers inside them. Logs measure makespan, job CPU time, residual overhead, and schedule-length ratio. Queue wait is included; Slurm timestamp granularity requires zero-duration corrections. HQ includes server setup and extra metadata queries in CPU time. Thus the comparison evaluates complete deployment configurations, not an isolated scheduler algorithm.

## Extracted evidence

**Synthesis use.** The deployment comparisons support amortizing repeated allocation/launch work while accounting for model-server initialization and filesystem coordination. Persistent resources, queue-inclusive timing and differing accounting boundaries are part of the treatment; counterexamples and inconsistent headline wording prevent a general scheduler or CPU-saving effect claim.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Repeated allocation/launch overhead matters for short tasks | V, pp. 8-10; Figs. 3-4 | HQ largely pays Slurm acquisition once, with subsequent HQ scheduling on millisecond scales; authors report overhead reductions up to three orders of magnitude. | Includes queueing and unequal accounting boundaries; no portable Slurm latency constant follows. | Measurement plus explanation | Task granularity and scheduler load | Support; Qualification: queueing and unequal accounting boundaries are part of the comparison |
| Task initialization can consume the saved overhead | V, p. 8; Fig. 3 | HQ model-server startup adds roughly one second per task and at least five extra metadata jobs; short workloads have higher HQ CPU time. | Some makespan gains remain; GP with two queued jobs is a counterexample to universal faster completion. Persistent servers are proposed, not evaluated. | Measurement/author explanation | Task granularity and scheduler load; Preparation and runtime environment (preparation location and repetition) | Support; Qualification: startup can consume savings; persistent servers untested |
| Claimed 38% improvement has inconsistent outcome wording | Abstract p. 1 versus V p. 10 | Abstract calls it a maximum CPU-time reduction; results describe about 38% lower **mean makespan** for GS2 at both concurrency settings. | Raw logs were not checked; do not equate CPU-time and elapsed-time effects or use one unqualified headline. | Reporting inconsistency | Task granularity and scheduler load | Qualification; Unresolved: CPU-time and makespan wording conflict |
| Allocation placement differs between arms | V, p. 9 | Authors attribute lower GS2 CPU time under HQ to persistent nodes, less reinitialization and possible reduced contention. | These mechanisms were not independently isolated; shared-node filesystem/contention explanations remain hypotheses. | Author explanation | Placement and visibility; Preparation and runtime environment (preparation location and repetition) | Qualification: placement, persistence and reinitialization explanations are not isolated |
| Filesystem-based server discovery may stall coordination | IV, p. 7 | A written connection-address file was not promptly visible on Hamilton8; a `sync` workaround was added. Collaborators did not encounter it on Helix. | Site-specific observation; no quantified cause or delay distribution. Network metadata exchange is future work. | Operational observation | Storage and staging; Steps and lifecycle | Support; Qualification: site-specific delayed discovery affects coordination |
| Interface-only wrapping is insufficient | Appendix A, pp. 13-14, Figs. 5-6 | Additional plots compare UM-Bridge/Slurm with the original Slurm baseline and show variable results/outliers, especially at ten jobs. | Only GS2; no numeric effect estimate extracted from plots. | Qualifying measurement | Task granularity and scheduler load | Qualification: interface wrapping alone does not ensure faster completion |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Direct Slurm deployment comparison and realistic physics workload; only one reported test cluster and four workloads. | Useful contextual evidence, not prevalence or broad UQ coverage. |
| Measurement and comparison | Common seeded inputs, but queue wait, different placement, per-job server setup, extra HQ metadata tasks, and coarse Slurm timestamps affect outcomes. | Interpret as configuration-level comparison; separate scheduler overhead from total cost. |
| Dependence and uncertainty | 100 evaluations are not 100 independent campaign repetitions; shared cluster state and long GS2 outliers matter. No effect confidence intervals. | Do not treat boxplot spread as uncertainty of an independently replicated causal estimate. |
| Transparency and reproducibility | Code/data link and resource table help, but versions, repeated-campaign count and precise matched-placement controls are not supplied in the paper. | Reproduction is plausible but unverified; needed before numerical pooling. |
| Context and transferability | Independent variable-duration tasks are relevant; complex/adaptive dependencies remain future work (p. 10). | Candidate rules require workload duration, concurrency, site state and server lifecycle. |

The p. 4 explanation that Slurm allocates resources for a whole time limit even when a job finishes early is not demonstrated by these experiments. It should not be imported as a general Slurm semantic claim. The paper's own p. 10 warning that overhead can simply move into CPU time is central to interpreting its metric.

## Implication for the Slurm review

- Contribution: repeated per-task submission and per-task initialization are measurable deployment choices; include acquisition/queueing, initialization, execution and shutdown consistently when comparing them.
- Does not establish: that every individual Slurm submission is inefficient, a general 38% CPU saving, native Slurm holding completed jobs until their requested time, or performance of adaptive dependent UQ workflows.
- Information requirement: script/configuration and resolved submission loops; workload/task duration and independence; runtime timestamps, node-sharing context, queue state and initialization costs.
- Qualifiers: HQ can lose for very short tasks; site-specific filesystem behavior; inconsistent 38% wording; unequal resource persistence and timing resolution.
- Follow-up references, not yet read evidence: [21] Runtime vs Scheduler: Analyzing Dask's Overheads; [23] Enabling Machine Learning-Ready HPC Ensembles with Merlin; [24] HyperQueue poster; [25] VECMA toolkit. Physics references alone are not automatically eligible.
- Final decision: **Include, Direct, full_read**. Human validation pending; raw-data reconciliation and exact version checks remain future work.
