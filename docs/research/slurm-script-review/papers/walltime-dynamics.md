# The Dynamics of Backfilling: Solving the Mystery of Why Increased Inaccuracy May Help

## Identity and relevance

- Dan Tsafrir and Dror G. Feitelson, IISWC 2006, pp. 131–141. DOI: [10.1109/IISWC.2006.302737](https://doi.org/10.1109/IISWC.2006.302737).
- Edition: complete 11-page [author PDF](https://dants.github.io/papers/BackfillDyn06IISWC.pdf), retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/walltime/dynamics-2006.pdf`. Publication identity also checked against the Hebrew University publication record.
- Reader: parent Codex AI, walltime lane. **Direct:** examines the consequences of inaccurate batch-job runtime requests and the conditions under which a seemingly bad request helps a particular scheduler.
- Study family: the authors' runtime-estimate modeling and system-generated prediction papers use related historical workload archives. Treat these as related reports, not independent modern-site replications.

## Full-reading receipt

- All 11 pages, sections I–V, references 1–28, Tables I–II and all thirteen figures read. Initial two-column layout extraction was partly truncated; the affected ranges were reread in smaller chunks, all pages 1–7 were inspected visually, and pages 8–11 were reread from plain-flow extraction. Figures and tables on pages 1–10 were inspected visually.
- Beyond-abstract observations: §II specifies 100 random seeds and warm/cool-down exclusions; §III's heel-and-toe example explains delayed reservations rather than merely reporting average improvement; §IV discusses modal requests, maximum-limit truncation, and failures that misleadingly appear accurate; Fig. 13 changes even the real-estimate baseline by truncating runtimes above the maximum estimate.
- No appendix or unavailable supplement identified. Workload archive links and cited modeling software were not downloaded or executed; artifact reproducibility is unverified.
- Full read, included. Human validation pending; this is AI extraction.

## Research question, design, and context

Why can less accurate runtime estimates sometimes improve EASY backfilling, and does the effect generalize to real user estimates? An event-based simulator hides actual runtimes from the scheduler and replays four historical parallel-machine logs: CTC SP2 (512 processors; 77,222 jobs), KTH SP2 (100; 28,490), SDSC SP2 (128; 59,725), and SDSC Blue Horizon (1,152; 243,314). The trace periods span 1996–2003. Table I identifies cleaned archive versions; this is not a study of current Slurm deployments.

Experiments perturb estimates using uniform multiplicative errors, deterministic factors, altered arrival intensity, and maximum-limit truncation. There are 100 random seeds per parameter setting. The first 1% of terminated jobs and jobs terminating after the final arrival are excluded from reported steady-state measures (§II, PDF p. 3). Outcomes include mean wait, bounded slowdown with a ten-second floor, backfilling and delayed-job fractions, and how often the next job selected is the shortest waiting job. The plotted 5th–95th percentile range across seeds is an empirical simulation range, not a confidence interval for a population mean or independent-site replication.

## Extracted evidence

**Synthesis use.** The simulations qualify a universal benefit from more accurate requests and explain how average gains can delay particular jobs. The modeling and metric rows preserve modal requests, site maxima and failure status, so the source supports conditional scheduling mechanisms and evaluation design rather than advice to inflate or automatically shorten limits. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| More accurate requests do not mechanically imply lower mean waiting time | §II, pp. 2–4, Figs. 2–4 | Multiplying estimates can improve average EASY outcomes for some traces and loads; curves are not uniformly monotonic | Specific scheduler, synthetic error model and workload; not evidence that users should inflate limits | Simulation | Time requests | Qualification — scheduler-specific simulated counterexamples preclude a monotonic accuracy rule |
| Aggregate benefit can delay particular waiting jobs | §III, pp. 4–7, Figs. 5–9 | Overestimated reservations enable successive short backfills that postpone the head job, giving a short-job preference | Fairness and per-job harm differ from mean improvement | Mechanistic explanation and simulation | Time requests | Support; Qualification — a reservation mechanism links short-job benefits to individual delay |
| Multiplicative errors preserve unrealistic information | §III–IV, pp. 7–10, Figs. 10–13 | Synthetic estimates retain ordering and lack the strongly repeated rounded values present in real estimates | Artificial inaccuracy cannot stand in for real request behavior without calibration | Model analysis and trace observation | Time requests | Method; Qualification — synthetic-error assumptions require calibration against actual request behavior |
| Maximum queue limits alter the apparent relationship | §IV, pp. 8–10, Figs. 11–13 | Real requests are modal; truncation at a common maximum can reverse trends found with unbounded synthetic estimates | Truncation creates only one mode and remains an incomplete user model | Observation and sensitivity analysis | Time requests; Effective submission semantics (valid resolution context) | Support; Method; Qualification — site caps change simulated trends but do not supply a complete user model |
| Runtime/request ratio can misclassify failed work | §IV, pp. 9–10, Fig. 12 | A killed job may appear perfectly estimated, and a startup failure may appear heavily overestimated | Termination status and useful completion must accompany ratios | Author explanation grounded in log semantics | Time requests | Method; Qualification — outcome-aware interpretation is required before diagnosing request accuracy |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Four named production traces, all old parallel systems | Strong mechanism relevance; weak current prevalence transfer |
| Measurement and comparison | Controlled simulator contrasts and explicit load sensitivity | Supports scheduler-specific effects, not live causal deployment claims |
| Dependence and uncertainty | Many parameter trials share the same four traces; seed percentile ranges reported | Do not count simulations as independent workloads or sites |
| Transparency and reproducibility | Trace versions, model choices, metrics and exclusions described | Exact reproduction still requires simulator and workload retrieval |
| Context and transferability | EASY behavior and modal request distributions are central | Slurm settings, priority, reservations, partitions and admission rules need separate validation |

The paper itself explains why simplified inaccuracy models can produce misleading conclusions. Its claims about improvements from other prediction algorithms are citations to other papers, not additional experiments conducted here. Interpretation of request accuracy should preserve failure status, and a reproducer should resolve the exact perturbation parameterization from the formulas and implementation rather than relying only on informal descriptions.

## Implication for the Slurm review

- Treat excessive requested time as a conditional candidate practice, not a universally harmful syntactic defect. Evaluate waiting time, fairness, successful completion, useful work and resource time separately.
- A static detector cannot infer the correct duration from a time directive alone. Historical successful runtimes, workload identity, site maximums and scheduler configuration are necessary.
- Preserve this paper as qualifying evidence against a simple “more accurate time request always improves scheduling” claim.
- Follow-up references: *Modeling User Runtime Estimates*, *Backfilling Using System-Generated Predictions Rather Than User Runtime Estimates*, and Mu'alem and Feitelson's backfilling comparison. These become evidence only after separate reading.
- Include as direct evidence; human claim checking and artifact reproduction remain pending.
