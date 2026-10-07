# On the User–Scheduler Dialogue: Studies of User-Provided Runtime Estimates and Utility Functions

## Identity and relevance

- Cynthia Bailey Lee and Allan Snavely, 2006. *International Journal of High Performance Computing Applications* 20(4), pp. 495–506. DOI: [10.1177/1094342006068414](https://doi.org/10.1177/1094342006068414).
- Exact edition: complete 12-page publisher article supplied through Zotero, retrieved 2026-10-03. Zotero item `APVJX5BQ`, attachment `UNRSKS6K`; original PDF at `/Users/nicolas/Zotero/storage/UNRSKS6K/Lee und Snavely - 2006 - On the User–Scheduler Dialogue Studies of User-Provided Runtime Estimates and Utility Functions.pdf`. Working copy: `/private/tmp/icpe-slr-corpus/zotero-recovery/walltime-user-dialogue.pdf`.
- Reader: parent Codex AI, walltime lane. **Direct:** studies the distinction between a job script's termination limit, expected duration and the user's preferences about completion time and cost.
- Study family: the runtime-estimation experiment repeats the Blue Horizon survey in [Are User Runtime Estimates Inherently Inaccurate?](walltime-inherently-inaccurate.md). Identical response groups and results establish reuse of that experiment; it is not an independent replication. The journal article additionally reports a separate utility survey.

## Full-reading receipt

- All 12 consecutive PDF pages read in bounded reading-order text chunks covering pages 1–4, 5–8 and 9–12. Coverage includes §§1–5, acknowledgments, author biographies, notes and all reference entries. No appendix or table appears in the supplied article.
- All figures inspected visually: Fig. 1 on PDF p. 3; Fig. 2 on p. 4; Figs. 3–5 on p. 5; Figs. 6–7 on p. 6; Fig. 8 on p. 7; Figs. 9–10 on p. 8; Fig. 11a–g on p. 10. Page 9's utility equations were also visually checked.
- Beyond the abstract: §2.3 leaves the actual script limit unchanged; §2.4 excludes limit-reaching jobs with ambiguous outcomes; §3.3 merges repeated hypothetical answers using only user, processor count and requested time to approximate the same job, discards most answers, and adds an inferred baseline acceptance point. §5's BlueView and utility-aware scheduler are future work, not evaluated interventions.
- No separate supplement was attached to the Zotero parent. Linked/cited tools, raw survey records and referenced studies were not independently retrieved or reproduced for this record.
- **Full read; include. Human validation pending; this record was produced by an AI reader.**

## Research question, design, and context

The paper asks whether users can provide better runtime estimates when prompted for a nonbinding answer, and whether their preferences are richer than a fixed priority or linear loss of value with delay. Both studies modify the submission-time dialogue of `llsubmit` on SDSC's Blue Horizon, an IBM Power3 system using LoadLeveler. They are historical user surveys, not Slurm experiments.

The nine-week runtime survey randomly prompts approximately one in five submissions, asks for expected duration and confidence, and offers prizes. Actual script limits and scheduling remain unchanged. It reports 2,870 jobs that ran, 143 survey responses, and final groups of 56 unchanged and 51 tightened estimates. The stated exclusions do not reconcile as a disjoint flow: 143 minus 20 limit-reaching responses, 16 higher estimates and one zero estimate gives 106, while the paper reports 107. Overlap between exclusions is not explained. Preserve the reported group counts without silently repairing the flow. Responses are not necessarily distinct users.

The month-long utility survey again samples roughly one in five submissions. A hypothetical change to turnaround time is paired with the user's stated willingness to pay in service units. Neither scheduling nor charges change. Analysis requires multiple responses for a nominally repeated job, identified by the same user, processor count and requested runtime; executable and input identity are not checked. Most responses are discarded for lack of a repeat. Figure 11 shows seven users, some with multiple jobs; total response and participant denominators are not supplied for this survey.

For the utility analysis, hypothetical turnaround is `time_factor × (requested_runtime + predicted_wait)`. Utility is the cost factor multiplied by requested processors, requested runtime and a site priority weight. The constructed curves combine answers given on different days or weeks and an inferred acceptance point from the actual submission. Figure 11 reports time in minutes and utility in service units. No raw-data artifact, confidence intervals or validation against actual willingness to pay is supplied.

## Extracted evidence

**Synthesis use.** The repeated runtime survey and exploratory utility survey separate expected duration, termination protection and user objectives. They contribute qualified observations and elicitation/measurement methods, not an independent replication of the earlier runtime survey or evidence that richer dialogue improves scheduler outcomes. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact section/page/figure | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Requested walltime and expected runtime have different meanings | §2.2–2.3, pp. 496–497; Fig. 1 | The experiment elicits a separate best estimate while retaining the script's termination limit | No production removal of the kill limit; the prompt and reward also change together | Design and semantic distinction | Time requests | Method; Qualification — nonbinding elicitation preserves the actual termination limit |
| A better answer need not be an accurate duration | §2.4, pp. 498–499; Figs. 2–5 | Reported average relative inaccuracy changes from 61% to 57%; 51 responses tighten the request and 56 do not | Same experiment as the predecessor; selected sample, unclear exclusion arithmetic, no randomized no-prize control | Paired survey observation | Time requests | Support; Qualification — selected paired responses repeat the predecessor survey and retain exclusion uncertainty |
| Runtime/request ratios need outcome information | §2.4, p. 498 | Twenty limit-reaching records are discarded because completion cannot be distinguished from termination | A ratio near one does not establish a successful, well-sized request | Measurement limitation | Time requests | Method; Qualification — ambiguous termination outcomes limit accuracy interpretation |
| Confidence requires calibration rather than dismissal | §2.5, pp. 499–501; Figs. 6–8 | About 70% report confidence 4 or 5; highest-confidence responses have lower average inaccuracy in both groups | Small confidence bins and repeated users; not a calibrated predictive model | Survey association | Time requests | Method; Qualification — selected confidence associations do not constitute a calibrated predictor |
| User benefit may depend on deadlines and cost | §3.2–3.3, pp. 502–504; Figs. 10–11 | Selected repeated answers produce curves with flat, steep and deadline-like segments | Hypothetical preferences, seven selected users, approximate job identity, inferred baseline and changing preferences; no population rate | Exploratory descriptive evidence | Time requests | Qualification — hypothetical selected preferences limit a uniform time-benefit objective |
| More expressive submission dialogue is proposed, not shown to improve scheduling | §4–5, pp. 503–505 | Authors motivate richer interactions and describe future visual queue and utility-aware scheduling work | No implemented-scheduler comparison, measured speedup or resource saving follows from these surveys | Author interpretation and future work | Time requests | Method; Background — prospective elicitation/scheduling work has no measured outcome benefit |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Submission-time questions concern real batch jobs, but one historical site, voluntary participation, exclusions and selected repeats limit coverage | Direct evidence about request semantics and elicitation; not representative Slurm-user prevalence |
| Measurement and comparison | Runtime answers are paired but production limits remain unchanged; utility answers are hypothetical and depend on imperfect requested durations and predicted waits | Do not infer an intervention effect or stable economic utility from the plotted curves |
| Dependence and uncertainty | Runtime experiment repeats the predecessor; utility curves aggregate possibly different jobs and changing preferences, with no interval estimates | One underlying runtime survey; seven displayed users are a selected illustration, not a prevalence denominator |
| Transparency and reproducibility | Survey prompts, equations and figures are provided; raw data, complete utility sample flow and reconciled runtime exclusions are absent | Human checks required before exact denominator reuse or reanalysis |
| Context and transferability | LoadLeveler, Blue Horizon service-unit accounting and local priorities shape the setting | Transfer distinctions among termination, prediction and user intent, not numeric rules or expected Slurm benefits |

## Implication for the Slurm review

- Supports the walltime family and evaluation design: retain expected duration, termination policy, completion outcome, restart options and user objective as separate fields. Queue delay, completion time and resource use can answer different questions.
- It does not establish that long limits are necessarily wasteful, that incentives never work, that users are inherently incapable of estimating, or that the proposed dialogue improves scheduler performance.
- Tentative information requirement: **workload intent, runtime outcomes and site accounting/scheduling policy**, in addition to script text. A script alone cannot reveal the user's deadline or willingness to trade time for cost.
- Qualification to preserve: the authors reject their padding hypothesis, but the paired survey does not separately identify effects of wording, prizes, fear of termination or inherent unpredictability. The utility study adds exploratory evidence without establishing another automatically detectable error type.
- Follow-up references are discovery candidates only unless separately recorded: utility-based scheduling by Irwin, Grit and Chase; predictive scheduling work; the proposed BlueView interface and utility-aware scheduler.
- Final decision: **include as Direct**, count one additional report and 12 supplied pages; reconcile the repeated runtime survey with the earlier paper. Human validation and artifact reproduction remain pending.
