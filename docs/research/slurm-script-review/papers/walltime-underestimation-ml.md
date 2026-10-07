# Machine Learning Predictions for Underestimation of Job Runtime on HPC System

## Identity and relevance

- Jian Guo, Akihiro Nomura, Ryan Barton, Haoyu Zhang and Satoshi Matsuoka, SCFA 2018, LNCS 10776, pp. 179–198. DOI: [10.1007/978-3-319-69953-0_11](https://doi.org/10.1007/978-3-319-69953-0_11).
- Complete 20-page [publisher PDF](https://link.springer.com/content/pdf/10.1007/978-3-319-69953-0_11.pdf), retrieved 2026-10-03, `/private/tmp/icpe-slr-corpus/walltime/underestimation-2018.pdf`. Revised edition explicitly identifies the corrected second-author affiliation and erratum DOI `10.1007/978-3-319-69953-0_17`; the separate erratum was not read. Chapter license: CC BY 4.0.
- Reader: parent Codex AI, walltime lane. **Direct:** predicts whether a batch job reaches its user-requested duration using request and utilization data.
- Family: TSUBAME job-log prediction research; later online-prediction studies may share this system/data and must be checked before treating them as replications.

## Full-reading receipt

- All 20 pages, sections 1–6, acknowledgments, references 1–23 and license read consecutively from plain-flow ranges 1–270, 271–575, 576–875, 876–1170 and 1171–end. No missing/truncated reading output or appendix.
- Five figures, six tables and all equations covered. Visually inspected tables/plots on PDF pages 7, 9 and 13–17; the workflow diagram and Table 1 remain legible in text. Checked confusion-matrix arithmetic against the rendered original.
- Beyond-abstract observations: labels are defined by actual runtime reaching requested runtime (§3.2); standardization uses training statistics only (p. 186); the described validation is five-fold training cross-validation plus a 30% holdout despite being called leave-one-out; minority counts are extremely small for several applications.
- No code/data artifact or separate erratum inspected; no missing main-text material. Full read, include. Human validation pending; AI extraction only.

## Research question, design, and context

The study trains random forest and XGBoost classifiers on PBS Professional 11 and Ganglia records from TSUBAME 2.5 (1,408 nodes, three K20X GPUs per node). From a larger database of 14.3 million jobs, its cleaned January 2015–December 2016 dataset has 987,123 jobs, including 51,197 positive labels (5.18%). It analyzes the whole dataset and application subsets. A positive label means recorded walltime is at least the requested walltime; this operational proxy is not independent adjudication of why useful work failed to finish.

Features combine requests, user/group/application identity and normalized runtime resource measurements. The paper proposes eventual online use, but does not evaluate a specified early observation window or demonstrate that all features are available at the claimed decision time. Normalizing completed-job usage by duration is not itself validation of an early-warning system.

The stated procedure reserves 30% for testing, tunes 50 sampled hyperparameter settings on the remaining data with five-fold cross-validation and AUC, then evaluates minority-class precision, recall and F1. Table 4 reports 500 trees for both models. Chronological/user-held-out evaluation, equal tuning budgets across application subsets, training times and convergence/budget curves are not fully reported. The paper's repeated term “LOOCV” does not match its described five-fold procedure. No deployment or measured resource-saving intervention is shown.

## Extracted evidence

**Synthesis use.** This paper contributes offline runtime-limit classification and evaluation methods, including class-specific errors, application variation and false-alarm costs. Runtime telemetry, an unspecified decision horizon and descriptive feature importance prevent treating its scores as validated submission-time warnings or causal resource-saving evidence. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Request-limit prediction needs more than script text | §3, pp. 182–186, Tables 1–2 | Models combine requested resources with measured CPU, memory and GPU use plus identity/context | Prediction time and partial-run feature construction are not established | Method | Time requests | Method; Qualification — runtime/context features lack a validated prospective decision horizon |
| Overall scores conceal missed underestimates | §5.1, p. 192, Table 5 | XGBoost has TP 10,677, FP 2,749, FN 4,596, TN 278,115; minority precision/recall/F1 round to .80/.70/.74 while aggregate F1 is .97 | Random split within one site's historical dataset; not prospective accuracy | Held-out classification | Time requests | Method; Qualification — minority-class errors qualify aggregate offline scores |
| Application-specific performance differs | §5.2, pp. 193–194, Figs. 2–4 | Results vary widely; small minority groups have unstable folds; POV-Ray is highlighted as strong | Selecting the strongest subset does not describe the whole population | Cross-validation and selected-subset result | Time requests | Method; Qualification — selected small application subsets do not establish population-wide prediction quality |
| False alarms have different practical costs from misses | §5.2, p. 194 | Authors discuss user and administrator preferences for precision versus recall | No utility, cancellation-cost or saved-resource experiment validates those preferences | Author interpretation | Time requests | Method; Qualification — evaluation-cost preferences lack an outcome or saved-resource study |
| Feature importance is descriptive | §5.3, pp. 195–196, Fig. 5 | Memory, virtual memory, CPU use, requested time and GPU use rank differently by application | Tree split frequency is not a causal resource-effect estimate | Model analysis | Time requests | Method; Qualification — split-frequency analysis does not establish causal resource effects |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Large explicit two-year dataset; NaN filtering and very small application minorities | Direct batch-request relevance; site and subgroup boundaries matter |
| Measurement and comparison | Explicit class metrics and useful confusion matrix; positive label is a proxy; online horizon unspecified | Use as offline prediction prior art, not validated pre-submission or early cancellation |
| Dependence and uncertainty | Random split with repeated users/applications; fold variability reported | Does not establish temporal or unseen-user generalization |
| Transparency and reproducibility | Feature and parameter tables provided, but naming/arithmetic inconsistencies remain | Code and data needed before reproduction |
| Context and transferability | PBS/TSUBAME GPU system; no Slurm script parser | Transfer evaluation lessons, not accuracy estimates |

Table 6's random-forest confusion matrix sums to a positive population of 15,465, whereas its class summary reports 15,304; it also implies a different recall. Tables 5 and 6 have different class totals despite equal test-set size. The XGBoost counts reconcile; the RF exact comparison needs checking. Table 4's parameter names/values, including a reported fractional-leaf parameter of 8, also need code-level resolution. These are reporting concerns, not established findings about the actual training implementation.

## Implication for the Slurm review

- Include runtime-limit prediction among existing approaches, with explicit distinction between static configuration checking, offline log classification and prospective warnings.
- Evaluate minority precision/recall, confusion counts, decision time, held-out users/workflows, chronological transfer and the cost of false alarms. Preserve label uncertainty and effective training budgets.
- This paper does not establish that canceling flagged jobs saves resources, that its best application result generalizes, or that requested time alone is a sufficient warning signal.
- Follow-up candidates: McKenna runtime/I/O prediction, Klinkenberg operations mining and later TSUBAME online prediction. References alone are not full reads.
- Included as direct evidence; human checking, artifact audit and online validation remain pending.
