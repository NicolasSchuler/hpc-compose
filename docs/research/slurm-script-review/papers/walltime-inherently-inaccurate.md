# Are User Runtime Estimates Inherently Inaccurate?

## Identity and relevance

- Cynthia Bailey Lee, Yael Schwartzman, Jennifer Hardy and Allan Snavely. JSSPP 2004, revised proceedings published 2005, LNCS 3277, pp. 253–263. DOI: [10.1007/11407522_14](https://doi.org/10.1007/11407522_14).
- Full 11-page [publisher PDF](https://link.springer.com/content/pdf/10.1007/11407522_14.pdf), retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/walltime/inherently-inaccurate.pdf`.
- Reader: parent Codex AI, walltime lane. **Direct:** investigates the distinction between a batch script's termination limit and a user's estimate, including incentives and reported confidence.
- Family: Blue Horizon user–scheduler interaction research. The later [Lee/Snavely 2006 journal article](walltime-user-dialogue.md), recovered from Zotero and fully read on 2026-10-03, repeats this runtime survey and adds a separate utility survey. Its repeated runtime results are not independent evidence.

## Full-reading receipt

- All 11 pages, sections 1–8, acknowledgments and fourteen references read in consecutive plain-text ranges 1–270, 271–590 and 591–end. All eight figures visually inspected on PDF pages 5–9; no tables or appendices.
- Beyond-abstract observations: §2 keeps the actual script/termination limit unchanged; §3 excludes near-limit jobs because completion versus killing cannot be distinguished; §4 finds high-confidence unchanged responses more accurate on average, contrary to the authors' initial speculation; §6 acknowledges uncertainty about whether prizes sufficiently motivated users.
- No supplementary artifact identified or rerun. Full read, include. Human validation pending; AI extraction only.

## Research question, design, and context

During a nine-week survey on SDSC Blue Horizon, the `llsubmit` program randomly prompted approximately one in five submissions for a nonbinding duration estimate and confidence score. Participants were offered prizes for accuracy and participation. The normal requested limit remained in the script and scheduling was unchanged. This is a survey intervention with paired answers, not a controlled test of removing termination from production jobs.

The study reports 10,397 submissions, 2,870 reaching its completion category, and 143 completed jobs with survey responses before further exclusions. It omits automated submissions, very short requests, nonresponse/opt-outs, near-limit jobs with ambiguous termination, estimates above the requested limit and a zero estimate. Its final comparison describes 56 unchanged and 51 tightened responses. These are responses/jobs, not necessarily distinct users. The screening counts do not form a fully reconciled disjoint flow; repeated responses per user and uncertainty intervals are not reported.

Inaccuracy is absolute estimate error divided by the requested or estimated duration. Consequently, tightening a very large bound may substantially change the request while barely changing this ratio. Job failure and successful useful completion remain important interpretation problems.

## Extracted evidence

**Synthesis use.** The survey distinguishes nonbinding estimates from termination limits and supplies selected paired responses with confidence information. Its censored outcomes, unreconciled screening and unchanged production scheduling qualify the behavioral observations; it does not establish general user incapacity or scheduling gains, and the later dialogue paper reuses this experiment. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| A termination limit is not the same as an expected runtime | §1–2, pp. 254–255 | Survey asks separately for a best estimate while preserving the original limit | The experiment removes penalty from the answer, not from actual scheduling | Design and conceptual distinction | Time requests | Method; Qualification — nonbinding elicitation preserves the real termination policy |
| Incentives and a nonbinding answer produce limited average improvement | §3, p. 256, Fig. 1 | Authors report mean inaccuracy moving from 61% to 57%; 51 responses tighten estimates and 56 retain them | Selected responses, no randomized no-prize comparison, no uncertainty; not a general user prevalence result | Paired survey observation | Time requests | Support; Qualification — selected paired responses do not isolate incentive effects or user prevalence |
| Limit-reaching records can be censored observations | §3, p. 256 | Twenty near-limit records are discarded because successful completion cannot be distinguished from killing | A runtime/request ratio near one is not proof of an accurate successful estimate | Measurement limitation | Time requests | Method; Qualification — ambiguous completion limits runtime/request accuracy interpretation |
| Confidence is neither proof of accuracy nor proof of ignorance | §4, pp. 259–261, Figs. 5–8 | High confidence is common; highest-confidence responses are more accurate on average in both groups | Small categories, repeated users and no calibration validation | Survey association | Time requests | Method; Qualification — small-group confidence associations lack calibration validation |
| Scheduler benefit was not measured here | §5–7, pp. 260–262 | Scheduling effects are discussed from prior work and deferred to future evaluation | Do not turn survey accuracy into measured speedup | Scope statement | Time requests | Qualification — survey accuracy is not a measured scheduling intervention |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Real submission-time survey, one site, extensive exclusions and nonresponse | Direct behavior evidence with limited generalizability |
| Measurement and comparison | Paired answers but unchanged production requests; completion ambiguity acknowledged | Does not isolate incentive versus wording effects or test scheduling gains |
| Dependence and uncertainty | Response counts differ from distinct users; no intervals or user-cluster analysis | Avoid “half of all HPC users” claims |
| Transparency and reproducibility | Survey text, metric and figures provided; flow counts and raw data incomplete | Human reconciliation needed before exact denominator reuse |
| Context and transferability | Historical LoadLeveler/Blue Horizon practice and particular prize design | Supports separating semantics and eliciting intent, not a universal training intervention |

## Implication for the Slurm review

- Record requested termination limit, nonbinding expected duration, confidence, successful completion and restart capability separately.
- A long request alone does not identify ignorance or a defect. A warning should explain evidence and uncertainty rather than assume a uniquely correct value.
- This paper does not establish that incentives cannot work, that users are inherently incapable, or that changing limits improves performance.
- The later *On the User–Scheduler Dialogue* article, DOI `10.1177/1094342006068414`, has now been fully read and reconciled: its runtime groups and results repeat this study, while its utility survey is additional evidence. Prior backfilling studies remain separately assessed.
- Included as direct evidence; human validation remains pending.
