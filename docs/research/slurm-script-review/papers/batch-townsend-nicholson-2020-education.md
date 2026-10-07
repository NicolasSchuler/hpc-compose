# Educating and engaging new communities of practice with high performance computing through the integration of teaching and research

## Identity and relevance

- Andrea Townsend-Nicholson; *Interface Focus* 10(6), article 20200003 (2020); DOI **10.1098/rsfs.2020.0003**.
- Read the **30-page author accepted manuscript** identified as such by [UCL Discovery](https://discovery.ucl.ac.uk/id/eprint/10114243/), although the PDF retains a “SUBMITTED” watermark. [Primary manuscript PDF](https://discovery.ucl.ac.uk/id/eprint/10114243/1/Townsend-Nicholson_Medics%20on%20HPC%20manuscript_revised.pdf); retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/townsend-nicholson-2020-education.pdf`.
- Reader/lane: review_batch_configuration, AI; batch-job configuration.
- **Supporting HPC evidence:** an educational deployment reports concrete batch-script defects, inappropriate resource escalation in response to hangs, and monitoring that distinguishes legitimate exploration from mistakes. Inclusion rests on those observations, not generic education or diversity claims.
- One UCL/CompBioMed program followed across cohorts; cohorts are not independent replications of a script-checking intervention. No related duplicate report identified.

## Full-reading receipt

- All **30 manuscript pages** read consecutively **1–6, 7–12, 13–18, 19–24, 25–30**, untruncated: abstract, introduction, all methods/results/lessons/student feedback, future work, conclusions, acknowledgments, funding and 16 references. No appendices.
- All three tables and three figures visually inspected on pp.15, 17–19 and 21. Figure 1's chart is on p.17 and caption on p.18. Figures 2–3 have degree-level axis labels reversed relative to their captions; their exact demographic values are not used here.
- Beyond-abstract observations: miniconda3 initially disrupted Cirrus accounts whereas the miniconda2 installation worked (p.12); separate workflow stages use one versus 16 cores (p.13); continuation-character misuse was discovered after investigating a slow, sophisticated analysis (p.17); students increased time and core requests while a script bug caused hangs (p.23).
- Training materials are linked at the CompBioMed training portal (p.28) but were not retrieved or independently executed. No separate textual supplement identified. Publisher edition not compared. **Complete main-manuscript read; human validation pending; AI-produced record.**

## Research question, design, and context

The paper describes introducing HPC into medical and molecular-bioscience degrees, integrating microbiome experiments with computational analysis, and adapting teaching through experience. Table 1 reports 347 students using HPC over 2017–2018 through 2019–2020: 80 medical and 267 bioscience students. Earlier cohorts used laptops. The broader abstract/future-work totals use different rounded participation descriptions; Table 1 is the denominator used here.

QIIME1, later QIIME2, runs on Cirrus, Cartesius and MareNostrum. Teaching moves between machines over time: Cirrus initially, a split in 2018–2019, then Cartesius for 2019–2020; MareNostrum serves external courses. Cirrus had 36 physical cores/72 hardware threads and 256 GB per compute node. Three batch scripts specify resources and execute sequential analysis stages. Scheduler versions, erroneous script text and exact effective requests for the failures are not supplied.

Evidence combines program accounting, selected helpdesk/trainer observations, course completion, and student evaluations. There is no sampled job-defect corpus, randomized training comparison or controlled reproduction of failures. Bioscience evaluation response rates change from 48.2% of 85 students to 16% of 100 students; item-specific response counts are unclear. Medical students' assessed reflections achieved a separately reported 100% response. Different coursework, software, machines and preparatory training confound comparisons across years. No per-defect counts, measured lost core-hours, runtime variance or uncertainty intervals are provided.

## Extracted evidence

**Synthesis use.** The educational deployment supplies selected observations of resource escalation during script failures and temporary-directory problems, while stage-specific advice and intent-aware monitoring qualify blanket right-sizing. The continuation-character diagnosis lacks enough execution detail for a defensible family assignment, and neither cohort consumption nor course completion provides a job-defect or waste rate. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Increasing resources can compound an undiagnosed script failure | Lessons Learned, Challenges 3, pp.22–23 | Students encountering hanging jobs increased both wallclock limits and core counts, consuming substantial budget while a batch-script bug remained. | No exact failing snippet, number of users/jobs, or lost-resource total. This does not imply that every request increase is wrong. | Operational observation | Capacity and scaling; Time requests | Support; Qualification — reported escalation during a hang lacks exact requests and a waste denominator |
| Shell continuation mistakes can affect resource use | Results, p.17 | Investigation of a slow analysis led to identifying continuation-character misuse affecting several students and excessive HPC consumption. | Exact syntactic mistake and causal execution path are not shown; do not invent a specific ShellCheck rule or failure mechanism. | Reported diagnosis | Not assigned | Unresolved — a defect is reported, but the missing syntax and execution path prevent a defensible family assignment |
| Scale can expose temporary-directory configuration problems | Lessons Learned, Challenge 4, p.23 | Script bugs involving TMPDIR appeared at a previously untested usage scale. | No detailed collision, capacity, locality or permission mechanism reported. | Operational observation | Storage and staging | Support; Unresolved — temporary-directory problems are reported without an adjudicated failure mechanism |
| Different stages need different resource shapes | Running QIIME, p.13 | First stage is serial on one core; second and third use 16 cores, described as efficient for this dataset and these QIIME1 routines. A full run takes about 78 minutes and within 20 core-hours. | Underlying benchmark data and repetitions not provided; no universal 16-core rule. | Profiling-based prescription | Capacity and scaling; Steps and lifecycle | Advice; Qualification — dataset-specific stage allocation guidance without underlying benchmark repetitions |
| Monitoring requires interpretation of workload intent | pp.14, 16–17 | Accounting checks and helpdesk follow-up led to expanded allocations for genuine exploration as well as identification of mistakes. | Odd job names and high consumption did not by themselves establish misuse. | Deployment observation | Capacity and scaling | Method; Qualification — follow-up distinguishes useful exploration from mistakes |
| Increased total consumption is not a waste estimate | Table 1, p.15; pp.16–17 | Reported consumption/allocation ratios are 1.66 and 4.53 for the first two HPC years, with authors linking increases to richer analyses and familiarity. | No decomposition into productive work and mistakes; third-year data cover only Term 1. | Accounting measurement plus author interpretation | Capacity and scaling | Qualification — accounting totals do not separate useful work from defective execution |
| Completion does not mean error-free execution | p.15; Lessons Learned, pp.21–23 | All students completed required HPC analyses while trainers also report script bugs, assistance and resource overruns. | Person-level course completion differs from first-attempt job success. | Outcome observation and qualification | Not assigned | Qualification — person-level completion cannot establish first-attempt job success |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Novice medical/bioscience students in one evolving program; operational cases are selected retrospectively. | Strong concrete examples for the catalog, weak prevalence/generalization evidence. |
| Measurement and comparison | Accounting measures consumed resources, without defective-job labels or a counterfactual. Multiple course/site changes occur. | Do not interpret cohort consumption changes as script waste or causal training effects. |
| Dependence and uncertainty | Shared scripts, instruction and support; low and changing bioscience questionnaire response rates. | No independent replications or representative satisfaction estimates. |
| Transparency and reproducibility | Hardware, course evolution and portal supplied; actual defective scripts and incident logs absent. Table 1's third-year allocation does not follow directly from its enrollment and the stated initial per-student rates; Figures 2–3 have caption/axis mismatch. | Preserve exact denominators/edition and avoid unsupported reconstruction; incident mechanisms need source artifacts. |
| Context and transferability | Novice workflows and changing facilities, with site-specific account/environment issues. | Transfer conditional diagnosis principles, not generic bans on resource increases, long jobs or TMPDIR usage. |

## Implication for the Slurm review

- Supports catalog entries for continuation/shell mistakes, temporary-directory configuration, and resource escalation without diagnosing a hang. It also supplies a clear benign counterexample: unusually high consumption can represent worthwhile new analysis.
- Does not establish prevalence, a precise aggregate waste effect, detector accuracy, or that every reported issue is statically detectable. No Slurm-specific command rule is demonstrated.
- Information requirements: script text for syntax; resolved paths/environment for temporary directories; workload intent, accounting and runtime evidence for hangs and requested-resource changes.
- Preserve qualifications: a slow script initially reflected ambitious analysis; investigation subsequently uncovered mistakes. Budget allocation overruns, course completion, and job failures have different denominators.
- Follow-up materials: the cited CompBioMed training portal and original supplied QIIME scripts could clarify continuation/TMPDIR mechanisms; they remain unread and unvalidated. Broad education references are not additional domain-paper evidence.
- Include as **Supporting HPC evidence for observed script/configuration problems**. Human validation, publisher-edition comparison and original-script access remain pending.
