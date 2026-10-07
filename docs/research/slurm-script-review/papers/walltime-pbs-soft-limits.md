# Improving Accuracy of Walltime Estimates in PBS Professional Using Soft Walltimes

## Identity and relevance

- Václav Chlumský and Dalibor Klusáček. JSSPP 2022 workshop paper; revised proceedings published January 2023, LNCS 13592, pp. 192–210. [Publisher identity](https://doi.org/10.1007/978-3-031-22698-4_10).
- Edition read: complete 18-page [workshop preprint](https://jsspp.org/papers22/3.pdf), retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/walltime/pbs-2022.pdf` and `.txt`. The workshop explicitly labels its downloads preprints. Publisher edition has 19 pages and was available only as a preview; comparison remains optional outstanding work, not a missing main text.
- Reader: parent Codex AI, walltime lane. **Direct:** production observations of user-requested job time limits and their correction; answers the resource-specification and consequence questions.
- Family: CERIT-SC/MetaCentrum soft-walltime research; earlier simulation study in reference 7 and later trace papers should not be counted as independent replications without checking overlap.

## Full-reading receipt

- All 18 PDF pages read consecutively through references 1–18; extracted ranges 1–230, 231–500 and 501–731. No appendix. All ten figures inspected visually on PDF pages 3, 4, 6, 8–11, 13–15; both algorithm listings read.
- Specific observations: §2.2 distinguishes scheduling predictions from kill limits; Algorithm 2 uses the maximum recent relative use rather than the mean runtime; §3.3 shows that queue routing remains based on the original user request; §4 explicitly warns against causal comparison across different workloads; §5 discusses stale predictions while jobs wait.
- Predictor repository and workload archive are identified in references 5–6 but their contents were not reviewed or rerun. No unavailable supplement prevents reading this edition; artifact functionality and publisher changes remain unverified.
- Status: full read, include. Human eligibility, claim and completeness validation pending; AI extraction only.

## Research question, design, and context

Can a deployed, inexpensive predictor refine user walltime requests while preserving the user's original termination limit? The setting is CERIT-SC, a 6,656-CPU MetaCentrum partition with its own PBS server. A PostgreSQL-backed hook updates a prediction on arrival and start, learns after completion, and allows the scheduler to extend underestimated soft limits. Users cannot normally set the soft limit themselves. PBS release is not precisely identified in the read edition.

The study combines three different comparisons. A roughly 67,000-job replay compares prediction algorithms on the same workload. Successive production periods compare the initial last-two-runtimes mean, the mean with a fifteen-minute reserve, and a conservative maximum ratio from the last fifteen completed jobs with that reserve. Finally, predeployment January–August 2021 jobs are contrasted with October 2021–January 2022 jobs; these are different workloads, not randomized or matched executions. The later trace has 351,853 jobs, of which 254,663 with recorded soft limits are retained. Cold-start jobs therefore do not have equal inclusion.

Units are jobs and users, with repeated jobs within users and changing arrival patterns. Metrics include signed/absolute prediction error, underestimation, wait time, CPU-hour distribution and bounded slowdown with a ten-minute floor. The study reports descriptive distributions, not confidence intervals or a controlled causal estimate of faster scheduling.

## Extracted evidence

**Synthesis use.** The PBS deployment contributes conditional evidence about prediction conservatism, workload-history variation and the separation of scheduling, queue-routing and termination values. Replay tradeoffs support the time-request family, while denominator differences and changing production workloads remain measurement qualifications rather than causal scheduling gains. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Shorter predictions can be unsafe for reservations | §2.2 p. 3; §3.1 pp. 7–8, Fig. 4 | The mean predictor underestimates over 40% of replayed jobs; reserve reduces this to nearly 31%, relative-history method to below 12% | Conservative method also increases overestimation; soft-limit overruns do not kill jobs | Replay measurement and operational mechanism | Time requests | Support; Qualification — replay underestimation trades off against overestimation without soft-limit job killing |
| User identity alone is not workload identity | §2.3 pp. 5–7, Fig. 3; §5 p. 16 | One user's batches have widely varying runtimes; final predictor still applies one factor across that user's job classes | Recent history can age and change; no general per-user stationarity guarantee | Observation and stated limitation | Time requests | Support; Qualification — observed history variation limits user-level prediction assumptions |
| Better prediction does not change queue eligibility | §3.3 pp. 10–12, Fig. 7 | Original requests still route jobs to queues with different node pools | A newly short predicted job can remain in a restricted long queue | Deployed-system explanation | Time requests; Effective submission semantics (valid resolution context) | Support; Qualification — original-request routing remains valid despite a shorter scheduling prediction |
| Scheduling and termination limits are separate | §2.2–2.3 pp. 3–6 | Soft limits can be extended up to the original user limit | Administrative integration needed; not a reason to lower a user's hard limit blindly | Design and operational observation | Time requests; Effective submission semantics (valid resolution context) | Background; Qualification — soft-limit extension preserves the original hard-limit role |
| Most jobs and most resource time can describe different populations | §4.1 pp. 12–14, Figs. 8–9 | Short jobs dominate counts while long jobs dominate consumed CPU time | Different pre/post workloads and excluded cold-start jobs | Descriptive observation | Time requests; Capacity and scaling | Method; Qualification — job and CPU-time denominators and selection describe different populations |
| Before/after scheduling comparisons are confounded | §4 pp. 12–16, Fig. 10 | Authors discuss distributional trends and explicitly reject direct wait-time comparisons | No common-workload causal deployment comparison | Stated limitation | Time requests | Method; Qualification — changing workloads preclude a causal deployment comparison |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Relevant operational workload from one partition; missing soft-limit jobs excluded | Supports this deployment, not all batch systems/users |
| Measurement and comparison | Same-workload prediction replay is clearer than changing-period system comparison | Keep prediction accuracy separate from scheduling benefit |
| Dependence and uncertainty | Many jobs per user; sequential policy changes; no reported uncertainty intervals | Job count is not independent replication |
| Transparency and reproducibility | Algorithms, architecture and artifact links provided; source and figure coverage checked | Reproduction still requires retrieving artifacts and exact setup |
| Context and transferability | PBS hooks, queue routing and soft-limit semantics explicit | Transfer mechanisms, not implementation assumptions, to Slurm |

The text's aggregate error-improvement percentages are not used as a causal effect. Some figure/text denominators and boundaries merit checking against the final edition and trace: §3.2 overlaps the 24-hour group boundary, and the predeployment job total reported in §4 does not readily reconcile with the displayed category counts in Fig. 8. These are reporting concerns, not evidence of fabricated results.

## Implication for the Slurm review

- Add a conditional time-request category with separate hard limit, scheduler estimate, queue-routing rule and restart policy fields.
- Do not label every conservative request wasteful, equate improved prediction error with faster scheduling, or transplant the fifteen-minute margin to another site.
- Information needed: historical runtime evidence, workload classes, effective site/queue policy and termination semantics; script text alone is insufficient.
- Preserve the tradeoff between reducing overestimation and invalidating reservations, and the cold-start/heterogeneous-user limitations.
- Follow-up candidates: Chiang et al. requested-runtime impact; Lee et al. user estimates; the authors' earlier soft-walltime simulation and later trace release. References are discovery leads until separately read.
- Include as direct evidence. Final-edition comparison, artifact checking and human validation remain pending.
