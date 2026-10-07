# Correcting Job Walltime in a Resource-Constrained Environment

## Identity and relevance

- Jessi Christa Rubio, Aira Villapando, Christian Matira and Jeffrey Aborot, SCFA 2020, LNCS 12082, pp. 118–137. DOI: [10.1007/978-3-030-48842-0_8](https://doi.org/10.1007/978-3-030-48842-0_8).
- Complete 20-page [publisher PDF](https://link.springer.com/content/pdf/10.1007/978-3-030-48842-0_8.pdf), retrieved 2026-10-03. Local source: `/private/tmp/icpe-slr-corpus/walltime/correction-2020.pdf`; plain-flow extraction `correction-2020-flow.txt`. The chapter states CC BY 4.0 licensing.
- Reader: parent Codex AI, walltime lane. **Direct:** describes long default job requests in a Slurm facility and simulates alternative prediction/correction policies.
- Family: COARE study; the other workload archives and prediction methods overlap with broader runtime-estimate research. Their reuse does not establish independent current-site replications.

## Full-reading receipt

- All 20 pages read, including sections 1–7, acknowledgments, references 1–30 and license. Consecutive plain-text ranges: 1–180, 181–430, 431–690, 691–950, 951–end. No truncated outputs in those reads.
- All six figures, five tables, two algorithms and both equations covered. Figures and structured content visually inspected on PDF pages 5–6, 8, 10–13 and 15–17; Table 1 is fully legible in extraction.
- Specific observations: §5.2 imputes missing node/task counts using a model trained on COARE; §5.1 removes jobs above seven days and a large single-user flurry; Table 4 shows severe Gaia wait-time regression for correction alone; Equation 2 and Tables 4–5 have an unresolved consistency problem detailed below.
- Repository and trace linked in reference 26 were not downloaded or executed; no unavailable main-text pages or appendix. Artifact validation pending.
- Full read, include with serious quantitative appraisal concerns. Human validation pending; AI extraction only.

## Research question, design, and context

Would runtime prediction and automatic time-limit extension improve scheduling at COARE, a resource-constrained Slurm facility where defaults of seven or fourteen days are reportedly rarely changed? The paper characterizes requests and runtimes, then modifies a Slurm simulator to compare user estimates, last-two-job prediction, AdaBoost-based prediction, and two automatic correction functions. Correction-only runs start at ten minutes. The simple correction adds one hour shortly before expiry, up to a seven-day hard limit. These are scheduler modifications, not ordinary user script edits or demonstrated production rollouts.

Table 3 lists five cleaned workloads: COARE 199,054 jobs over twelve months; Gaia 51,834 over three months; MetaCentrum2 197,368 over one month; Curie 11,268 over one month; Seth 45,333 over twelve months. The paper filters jobs longer than seven days, removes a Seth user's flurry exceeding 55% of the original log, and discards the first 1% of simulated jobs from aggregation. Some archive formats lack node/task counts; a decision tree trained on COARE infers these, with an additional node-capacity correction. This introduces modeled geometry into supposedly real-workload replay.

Reported metrics are average waiting time in minutes and average bounded slowdown with a ten-second floor. Repeated-run counts, confidence intervals, model train/test timing boundaries and complete simulation configuration are not sufficiently reported in the chapter to establish uncertainty or rule out leakage. The regression description names runtime among features without clearly separating historical runtime from a future target's unavailable runtime; Algorithm 1 also presents a classification-style sign output while prose describes median regression. These are reproducibility questions, not proof of what the code actually did.

## Extracted evidence

**Synthesis use.** This study contributes descriptive evidence about long site defaults and a proposed correction mechanism that changes termination behavior. Unfavorable waiting-time results qualify the policy, and the unresolved slowdown inconsistency excludes the headline reduction from established effect evidence. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Site defaults can dominate requested walltime | §1, pp. 119–120; §3.1 and Fig. 1, pp. 121–122 | Authors report seven-/fourteen-day defaults and display a large request/runtime gap at COARE | One facility; descriptive evidence does not establish causal queue-delay magnitude | Operational account and workload observation | Time requests; Effective submission semantics (valid resolution context) | Support; Qualification — one site's default/request observations do not establish causal delay |
| The same user can run different jobs | §4.2, p. 125, Fig. 4 | Two users' runtime distributions differ markedly | User identity alone is an incomplete workload class | Trace illustration | Time requests | Support; Qualification — historical user-level illustrations do not establish a stationary workload class |
| Automatic correction changes termination semantics | §4.4, pp. 127–129, Algorithm 2 | Time limits are repeatedly extended while work continues | Requires scheduler integration and a hard-limit policy; not safe to infer “request ten minutes” for ordinary jobs | Proposed mechanism | Time requests; Effective submission semantics (resolution mechanism) | Background; Qualification — a proposed scheduler integration is not a safe ordinary short-limit rewrite |
| Correction is not uniformly better on waiting time | §6.1, p. 133, Table 4 | Gaia rises from 260.96 minutes with user estimates to 1,137.67 with simple correction; COARE is 4.89 versus 4.90 | Simulated means; no intervals or controlled deployment | Simulation, unfavorable result | Time requests | Qualification — unfavorable simulated means limit a general correction benefit |
| Headline slowdown improvements need reconciliation | §5.3, p. 132, Eq. 2; Tables 4–5, pp. 133–134 | Table 5 reports COARE baseline slowdown 29,447 and correction 30 | Baseline is incompatible with Table 4 under the stated formula, units and common denominator; do not use its reduction as an established effect | Reported result with review consistency check | Time requests | Unresolved — inconsistent reported metrics prevent using the headline reduction as an established effect |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concrete Slurm request problem; selected traces, heavy filtering, unequal windows | Direct relevance; no general prevalence estimate |
| Measurement and comparison | Simulation, inferred job geometry and unresolved metric inconsistency | Exclude headline quantitative slowdown reduction from effect synthesis |
| Dependence and uncertainty | Related archive traces; no reported uncertainty or clear repetition protocol | No independent-site causal estimate |
| Transparency and reproducibility | Trace/code link provided, but algorithms and feature descriptions leave ambiguities | Human/code audit needed before reproducing or endorsing policy |
| Context and transferability | Small Slurm facility and deliberately modified termination policy | Mechanism motivates context fields; not a portable script fix |

**Consistency check (reviewer's derivation):** for nonnegative wait `w` and runtime `r`, the stated per-job metric is `max((w+r)/max(r,10 seconds),1)`, which is at most `1 + w/10 seconds`. Averaging over the same jobs preserves the bound. A mean wait of 4.89 minutes therefore bounds mean slowdown by 30.34, whereas Table 5 reports 29,447 for the same COARE baseline. Several other cells also require reconciliation. Different unstated populations, units or metric implementations could explain this; the paper does not resolve it. The abstract's 98.95%/99.90% reductions must not be treated as verified performance evidence. The much worse Gaia waiting time also limits the broad recommendation even independently of that inconsistency.

## Implication for the Slurm review

- Add site-imposed defaults, workload history, termination/correction semantics and job-geometry reconstruction to walltime evidence requirements.
- Retain the observed default-request phenomenon and the existence of this prior approach; do not reuse its headline effect sizes without resolving the metric calculation.
- Necessary information: effective site policy, successful historical runs, workload identity, runtime evidence and scheduler implementation. Script text alone is insufficient.
- Follow-up candidates include runtime-underestimation prediction, soft walltimes and the Slurm simulator paper. References alone are not counted as read.
- Included with quantitative-use restriction. Human verification of the identified discrepancy and a code/trace audit remain pending.
