# Scheduling Many-Task Workloads on Supercomputers: Dealing with Trailing Tasks

## Identity and relevance

- Authors/year/venue: Timothy G. Armstrong, Zhao Zhang, Daniel S. Katz, Michael Wilde, Ian T. Foster; MTAGS 2010 workshop paper.
- Identifier: [10.1109/MTAGS.2010.5699433](https://doi.org/10.1109/MTAGS.2010.5699433). Complete [workshop proceedings PDF](https://datasys.cs.iit.edu/events/MTAGS10/paper10.pdf), linked by title from the official workshop program.
- Exact edition: complete 10-page workshop manuscript, PDF created 11 November 2010, retrieved 2026-10-03 to `/private/tmp/icpe-slr-corpus/workflows/trailing-tasks.pdf`. IEEE page unavailable through the web interface; publisher edition not compared. Main text is available, not an access request.
- Reader/lane: AI `/root/remaining_workflows`; workflow execution continuation.
- Relevance: **Supporting HPC evidence**, questions 1/3/4: user internal task order, allocation size and idle-fraction cancellation threshold alter allocated resource cost and completion time.
- Family: Swift/Falkon/Blue Gene/P. The DOCK5 runtime trace is explicitly reused from the 2008 loosely-coupled-computations report. That record gives 934,803 tasks versus this paper's 934,710; filtering/difference unresolved. New DOCK6 validation and new simulations are not independent task-population replications.

## Full-reading receipt

- **10 pages**, full sequential untruncated **1-3, 4-6, 7-10**; §§I-XII, acknowledgements, all 18 references; no appendix/designated supplement.
- Figures **1-8** visually inspected on rendered pp. **3-9**; no tables. Figure 8 confirms an initial 2,048-core allocation and a later 256-core allocation separated by substantial waiting.
- Runtime traces, simulator code and raw queue logs not retrieved/audited; no main-text gap. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: §V pp. 3-4 separates production allocation policy from machinery; §IX p. 6 fixes task runtimes and omits dispatch overhead; §X pp. 8-9 exposes the queue-induced completion penalty; §XI p. 9 treats migration/shrinkage as future possibilities.

## Research question, design, and context

The paper asks how to reduce idle allocation tails for independent nonpreemptable single-core tasks. It studies longest-first ordering and a tail-chopping heuristic: cancel a large partition when an idle-fraction threshold is reached, then obtain a smaller partition for remaining work. It is user workflow execution inside batch allocations, not a proposed global scheduler-policy improvement.

Intrepid Blue Gene/P has four cores/node; ordinary production policy requires a 512-node/2,048-core block. Simulation explores sizes including 256 cores, thresholds 0/0.2/0.5/0.8 and task/worker ratios 1-60. Workloads are 934,710 measured DOCK5 runtimes, 15,000 DOCK6 runtimes and a synthetic 15,000-task lognormal population with the same mean and fourfold runtime SD. Random orders use 100 shuffles; sorted order is deterministic. Runtimes are fixed, so contention, stragglers and machine faults are absent. Mean partition startup of 170 seconds and deletion of 2.4 seconds are measured, but simulation assumes constant startup, zero dispatch delay and no walltime limit. Allocation utilization divides useful task time by allocated time, excludes startup, and cancelled unfinished progress is lost.

A real DOCK6 validation compares tail chopping on/off with task/worker ratio five and a 50% idle threshold. Queue waits appear in real completion time and are the decisive difference from simulation. Replicated empirical-run uncertainty is not reported.

## Extracted evidence

**Synthesis use.** The simulations and one real validation support jointly assessing task ordering, allocation size, idle tails and reacquisition. Longest-first ordering removes chopping benefit in the tested simulations, while real CPU-hour savings more than double completion time; fixed-runtime assumptions and reused traces prevent automatic-cancellation advice or universal thresholds.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Runtime spread makes an idle tail substantial | §§VII-IX pp. 5-8, Figs. 1-7 | Long-tailed populations trade allocation utilization against completion time differently from the less variable DOCK6 population. | Fixed runtimes/nonpreemptable tasks; no general script-prevalence estimate. | Simulation | Task granularity and scheduler load; Capacity and scaling | Support; Qualification: fixed-runtime simulations relate tail spread to cost/latency tradeoffs |
| Ordering can eliminate the apparent need for chopping | §IX pp. 7-8, Figs. 3-7 | Longest-first scheduling improves utilization; tail chopping provides no benefit after sorting in the reported tests. | Assumes useful runtime knowledge; not necessarily available from script text. | Simulation counterexample | Task granularity and scheduler load; Capacity and scaling | Qualification: longest-first ordering removes chopping benefit when runtime knowledge is available |
| Chopping has a completion-time cost | §IX pp. 7-8 | At fixed task/worker ratio, chopping invariably increases simulated time-to-solution while sometimes saving allocated time. | Queue dynamics simplified to constant startup. | Simulation | Capacity and scaling; Steps and lifecycle | Support; Qualification: simulated chopping saves some allocation time while delaying completion |
| Real allocation savings can coexist with much slower completion | §X pp. 8-9, Fig. 8 | Tail chopping reduces consumed CPU-hours from 1,251 to 1,179 and raises allocation utilization from 83.7% to 89.0%; time-to-solution rises from 39.6 to 87.7 minutes. | One DOCK6 validation; the second allocation suffers queue waiting. No equal-latency efficacy claim. | Measurement | Capacity and scaling; Steps and lifecycle | Support; Qualification: one real validation saves CPU-hours but more than doubles completion time |
| Reacquisition latency limits simple tail heuristics | §X p. 9 | Authors attribute the unusually large real completion penalty to waiting for the new partition, absent from constant-startup simulations. | Attribution plausible in the timeline but not a controlled queue-wait intervention. | Author explanation/observation | Capacity and scaling; Steps and lifecycle | Qualification: reacquisition queue delay limits the apparent remedy |
| In-place shrinking would need additional runtime support | §XI pp. 9-10 | Migration, proactive allocations and in-place release are discussed as alternatives. | Proposed, not evaluated capabilities; nonpreemptable tasks and middleware/site support constrain them. | Future direction | Capacity and scaling; Steps and lifecycle | Method; Qualification: migration/shrinkage alternatives are proposed, not evaluated |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Real scientific runtime distributions and one actual allocation experiment. | Strong conditional connection to user allocation/order choices, narrow generalization. |
| Measurement and comparison | Allocation denominator defined; simulations simplify queues/dispatch; empirical TTS overturns optimism. | Keep cost and latency outcomes together. |
| Dependence and uncertainty | DOCK5 trace reused; 100 random shuffles, deterministic sorted runs; empirical variance absent. | No independent campaign replication or pooled confidence estimate. |
| Transparency and reproducibility | Algorithm, populations and assumptions described; trace count differs from earlier report, raw artifacts unread. | Preserve dependency and unresolved 93-task difference. |
| Context and transferability | Blue Gene/P partition hierarchy and production queue rules. | Current Slurm shrink/requeue behavior and queue risk require separate validation. |

The p. 8 discussion of 13-14-hour/95%-utilization runs points to Figure 6, whose displayed time axis is seconds on a much shorter scale. That cross-reference is not reconciled; the record does not use it as a verified numerical result. Simulated 256-core sizes must also not be confused with the stated regular 2,048-core production minimum.

## Implication for the Slurm review

- Contribution: detect idle tails with allocation-aware runtime data; evaluate task ordering and requested size jointly, reporting charged resources and end-to-end completion separately.
- Does not establish: beneficial automatic cancellation, a universal idle threshold, safe task migration, or a rule that the smallest allocation is best.
- Information requirement: **workload independence/runtime estimates, allocation/job-state evidence, site queue/requeue policy and user latency objective**. Script-only detection cannot establish a beneficial remedy.
- Qualifications: sorting can remove chopping's benefit; saved CPU-hours coexist with more than doubled real TTS. Cancelling loses unfinished task work.
- Follow-ups: runtime-estimation and malleable-job references are discovery leads; the cited loosely-coupled report already has a full-reading record. No new candidate admitted merely because cited.
- Decision: **Include, Supporting HPC evidence, full_read**. Human validation pending; deduplicate the DOCK5 trace and preserve the real latency counterexample.
