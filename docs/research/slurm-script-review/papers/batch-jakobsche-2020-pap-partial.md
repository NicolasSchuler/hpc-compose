# PAP: Performance Analysis Portal for HPC Applications — partial screening record

Historical receipt from the initial screening. A fresh complete reading and final eligibility assessment are now recorded in [the full PAP record](batch-jakobsche-2020-pap.md). The partial coverage and provisional statements below are retained as history; they are not the current canonical status. In particular, the complete visual review found the generator image in Figure 5.4 on PDF p.69, resolving the earlier Figure 5.3 caption mismatch.

## Identity and relevance

- Thomas Jakobsche; University of Basel master's thesis, 14 February 2020. Examiner Florina M. Ciorba; supervisor Jonas H. Müller Korndörfer.
- No DOI identified. [Primary institutional PDF](https://hpc.dmi.unibas.ch/wp-content/uploads/sites/87/2020/10/2020_thomas_jakobsche_ma_thesisfebruary2020.pdf), retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/jakobsche-2020-pap.pdf`.
- Reader/lane: review_batch_configuration, AI; batch-job configuration.
- Provisional **Direct** candidate because it contains a Slurm job-script generator. Its principal subject is application profiling, a database and comparative performance analysis. Final eligibility/appraisal not completed.
- References Oxbow/PADS and other profiling approaches; report-family overlap not fully assessed.

## Full-reading receipt

- PDF has **94 pages**. Only **1–9, 54–55, 68–69 and 85–90** were read, in untruncated screening chunks. These correspond to title/abstract/contents and early introduction; printed pp.52–53 and 66–67; discussion printed pp.83–87 and first reference page p.88.
- Figure 5.3 on PDF p.68 was visually inspected. Although captioned as the Slurm generator, the image shows Score-P profile extraction instructions; the generator's input fields cannot be inferred from this figure.
- The remainder, complete reference list, other figures/tables and any final matter were **not read**. No source-code or supplementary artifacts inspected.
- **Partial only; excluded from full-read and retained-paper counts. Human validation pending; AI-produced record.** The available source is not an access failure. It is retained as an explicit unfinished prior-art follow-up, following parent guidance to prioritize focused evidence rather than fill a numerical target.

## Research question, design, and context

The read introduction frames three problems: inconsistent profiling methodology, laborious application selection, and high-level comparison of multiple application profiles. Proposed components include a Score-P workflow, a database, paradigm-use statistics and k-means grouping. The screened discussion compares functionality against related work. A complete evaluation design, workloads and repetitions cannot be assessed from this partial read. Do not infer there is no evaluation elsewhere.

## Extracted evidence

These are screening observations, not evidence admitted to the full-read synthesis.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind |
| --- | --- | --- | --- | --- |
| A Slurm script generator is described | §4.2.3, printed p.52; §5.2.2, p.66 | Generator is an accompanying component of the preparation/measurement workflow. | Its detailed behavior and validation are not established by the screened passages. | Tool-description screening |
| Profiling aggregation has a known limit | §6.2.1, printed p.87 | The stated Score-P extraction approach loses system-tree distinctions between processes and threads. | Rest of analysis pipeline not fully read. | Author-stated limitation |
| Compilation automation is unfinished | §6.2.1, p.87 | Authors leave compilation to users and suggest future automation. | Earlier generator description broadly mentions compilation; full reconciliation requires further reading. | Author-stated limit |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Relevant generator component exists; wider study primarily concerns application profiling. | Preserve as prior-art candidate. |
| Measurement and comparison | Full evaluation not read. | No accuracy, productivity or performance effect extracted. |
| Dependence and uncertainty | Not assessed. | No independent-study claim. |
| Transparency and reproducibility | Full institutional thesis available; generator figure/caption mismatch observed. | Do not reconstruct generator behavior from the mismatched image. |
| Context and transferability | Uses Slurm and Score-P; exact tested scheduler/site scope not established in screening. | No actionable checker rule admitted. |

## Implication for the Slurm review

- Discovery establishes a candidate generator baseline for later reading, not an evaluated script checker.
- Does not yet establish detectability, defect prevalence, measured benefits or a unique validation method.
- Information requirements and benign alternatives remain unassessed.
- Relevant follow-up: complete remaining thesis and inspect the actual generator implementation/artifacts if pursuing this baseline.
- **Retain as partial, available follow-up; do not count as a full read or completed inclusion.**
