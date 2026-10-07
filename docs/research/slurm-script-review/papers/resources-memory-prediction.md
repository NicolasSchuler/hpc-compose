# Helping HPC Users Specify Job Memory Requirements via Machine Learning

## Identity and relevance

- Authors, year, venue/publication status: Eduardo R. Rodrigues, Renato L. F. Cunha, Marco A. S. Netto, Michael Spriggs; 2016; author preprint marked forthcoming in the Third Annual Workshop on HPC User Support Tools (IEEE).
- DOI/arXiv and primary source URL: [arXiv:1611.02905v1](https://arxiv.org/abs/1611.02905v1).
- Exact edition, retrieval date, local source path: v1 dated 9 November 2016, retrieved 2026-10-03 from `https://arxiv.org/pdf/1611.02905v1`; `/private/tmp/icpe-slr-corpus/resources/memory-prediction-1611.02905v1.pdf`. Locators use PDF pages 1-8. Publisher version not compared.
- Reader and lane: `/root/review_resource_waste` (AI); Resource use and waste.
- Relevance class and specific connection: **Direct.** A command-line tool predicts memory requirements from submission-time attributes, directly informing users' resource requests and review questions on detection/support methods.
- Related reports/shared dataset or study family: IBM/LSF prediction-tool work; the related turnaround/placement-advisor papers are not established as independent replications. Workload traces are not linked publicly in this edition.

## Full-reading receipt

- Total pages and consecutive page ranges actually read: **8 pages; 1-3, 4-6, 7-8**, without truncation, including all 28 references and acknowledgment. No appendix.
- Main sections, tables and figures covered: sections I-V; Tables I-VII; Figures 1-3. Rendered pages 2, 3, 5 and 6 inspected visually, verifying the workflow, feature list, search grids and model/result tables. Poppler reported an xref reconstruction warning, but complete text and page renderings were obtained.
- Supplementary material: none identified; source code and raw traces not obtained. All cited work remains separate discovery evidence.
- Status: **full read of this author preprint**. Human validation: **pending; produced by an AI reader**. Parent claim checking pending.
- Beyond-abstract observations: pp. 2-3 discretize maximum memory into 512 MiB bins and include command, working directory and requested processors; pp. 3-4 implement prediction through a suspended temporary LSF job that is then killed; p. 4 explicitly prevents using jobs that have not finished when evaluating future requests; pp. 5-6 reveal sharply different validation/test performance and limited gain over the mode on POWER8; pp. 7-8 separate memory prediction from queue/runtime literature.

## Research question, design, and context

The paper asks whether historical batch logs can help users specify memory, and which predictors work across different workloads. It evaluates an LSF-integrated `lspredict` prototype on a 26-node POWER8 research cluster and a 2,128-node x86 production system. The workloads contain single- and multi-host applications; hardware memory capacities, LSF version, observation dates and detailed application counts are not reported.

Each system supplies 25,000 test jobs in five consecutive 5,000-job segments. At each retraining point, the most recently finished 10,000 jobs provide 9,000 training and 1,000 validation entries. Models are reused for the following segment. Finished-before-prediction eligibility protects against a specific form of temporal leakage; the trace is not an independent collection of repeated randomized trials. Labels are maximum observed memory classified into 512 MiB bins. Baseline is the training-set mode, not the user's original requested memory. Exact-bin accuracy is the main metric.

Seven predictors span two SVMs, a random forest, two MLPs and two nearest-neighbor methods; validation accuracy selects and weights four voters. The forest uses 20 trees; kNN uses five neighbors. Tables II-III give SVM/MLP search grids, including MLP architectures and optimizers. Training epochs/iterations, learning curves, stopping criteria, seeds, cross-validation folds and compute budgets are not reported. Consequently, this is an evaluation under reported configurations, not proof of converged algorithm superiority. The paper describes training taking minutes but gives no measured latency distribution. The tool architecture can support other labels; only memory is evaluated.

## Extracted evidence

**Synthesis use.** Retain as prior art for submission-time memory advice and chronological evaluation. Prediction-bin accuracy and model comparisons evaluate a method; they do not measure over-requesting, safety, adoption or scheduler savings. Label imbalance, validation/test deterioration and unreported training convergence limit transfer. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Submission context can inform memory advice | II.A, pp. 2-3, Table I | Predictors use job/user/queue identifiers, command, working directory, requested time/processors and time-derived features. | Historical maximum-memory labels are required; strings identifying workloads can change or be uninformative. | Implemented method | Capacity and scaling | Method: submission-context memory predictor |
| Respect label availability in retrospective evaluation | III.A, p. 4 | Training uses jobs already completed before the test job; retraining occurs after each 5,000-job segment. | Does not establish robustness to entirely new users/applications or later workload changes. | Methodological prescription / implementation | Not assigned | Method: preserve availability of historical labels in evaluation |
| Voting improves bin accuracy over the mode in this trace | III.B, p. 5 Fig. 2, p. 6 Tables VI-VII | For x86 segment 0, four-voter accuracy is 0.9092 versus mode 0.7910; for POWER8 segment 0, 0.9886 versus 0.9856. | Each segment contains 5,000 test jobs. The second workload is highly concentrated in one bin; gains are not uniform in size. No confidence intervals or repeated-seed results. | Measurement | Capacity and scaling | Method; Qualification: memory-bin prediction accuracy, not operational benefit |
| Good validation performance need not transfer | III.B, pp. 4-5, Tables IV-V | The authors report severe test deterioration for the tuned SVM and some MLP settings, and discuss possible overfitting. | Overfitting is the authors' proposed explanation, not a demonstrated causal diagnosis. | Measurement plus author explanation | Not assigned | Method; Qualification: validation/test transfer and proposed overfitting explanation |
| More models do not guarantee a better result | III.B, p. 6, Tables VI-VII | Changing the voter count can increase or decrease test accuracy. | Validation-weighted selection is a heuristic, with stochastic effects not quantified. | Measurement | Not assigned | Method; Qualification: model-selection result without general superiority |
| Accuracy alone is not safe memory sizing | II.A, p. 2; III, pp. 4-6 | The reported outcome is correct classification into a memory bin. | The study does not report under- versus over-prediction costs, OOM failures, scheduling savings or actual user adoption. This limitation is the reviewer's inference from the reported evaluation. | Reviewer inference about evidence boundary | Capacity and scaling | Method; Qualification: reviewer-identified gap between bin accuracy and safe sizing |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Two production contexts and real requests; trace dates/selection and detailed application mix are unspecified. | Supports feasibility, not representativeness of Slurm users. |
| Measurement and comparison | Mode baseline exposes label imbalance; error direction and scheduler outcomes are absent. | Do not translate bin accuracy into prevented failures or saved resources. |
| Dependence and uncertainty | Explicit temporal availability handling is a strength; recurring jobs and random-model variability remain unquantified. | Avoid treating 50,000 jobs as independent replications or ranking methods universally. |
| Transparency and reproducibility | Architecture, feature list and some hyperparameters are supplied; traces, release artifact, training budgets/convergence and several fitting details are absent. | Implementation can be studied conceptually; performance cannot be independently reproduced from the paper alone. |
| Context and transferability | LSF interface and suspended-job query are system-specific; historical resource-label method transfers conceptually. | A Slurm implementation needs its own accounting semantics and safety margins. |

## Implication for the Slurm review

- Contribution: prior art for submission-time memory advice and a concrete requirement to evaluate on past completed jobs, with an imbalance-aware baseline.
- Does not establish: prevalence of memory over-requesting, superiority to user requests, safe automatic request replacement, fewer failures or improved throughput.
- Information requirement: **submission metadata/resolved command + historical runtime memory labels + site/accounting context**. Static syntax alone is insufficient.
- Qualifications: workload-specific bin concentration; substantial validation/test mismatch; more voters sometimes worse; advice uncertainty is not operationally calibrated.
- Follow-up references, not read here: Lee et al. (2004), *Are user runtime estimates inherently inaccurate?*; Lee and Snavely (2006), user-scheduler dialogue; Chiang et al. (2002), requested-runtime accuracy; Tsafrir and Feitelson (2006), why increased inaccuracy may help. No generic ML reference counts toward the domain corpus.
- Final decision: **include, one full-read direct paper**; human validation, publication-edition comparison and parent claim check pending.
