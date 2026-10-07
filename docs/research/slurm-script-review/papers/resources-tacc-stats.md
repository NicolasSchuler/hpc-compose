# Comprehensive Resource Use Monitoring for HPC Systems with TACC Stats

## Identity and relevance

- Authors, year, venue/status: Todd Evans, William L. Barth, James C. Browne, Robert L. DeLeon, Thomas R. Furlani, Steven M. Gallo, Matthew D. Jones, Abani K. Patra; HUST 2014, IEEE, pp. 13-21.
- DOI and primary source: [10.1109/HUST.2014.7](https://doi.org/10.1109/HUST.2014.7); [TACC-hosted paper](https://tacc.utexas.edu/media/filer_public/35/b3/35b3a32a-3c48-4d4b-a803-f9aa30c92b52/tacc_stats_hust.pdf).
- Edition/retrieval/path: publisher-formatted conference paper from TACC, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/tacc-stats-2014.pdf`. Locators use printed pp. 13-21; PDF page = printed page minus 12.
- Reader/lane: `/root/review_resource_waste` (AI), Resource use and waste.
- Relevance: **Direct.** Runtime diagnostics uncover actual multiple-node requests for applications running on one node, followed by user corrections. Other application-tuning cases are supporting context rather than script defects.
- Study family: TACC Stats/Lariat/SUPReMM/XDMoD; later or earlier papers may share monitoring deployments and examples. Do not count tool-family papers as independent replications without checking their cases.

## Full-reading receipt

- **9 pages fully read**, consecutive PDF chunks **1-3, 4-6, 7-9**, corresponding to printed pp. 13-21; sections I-VII and all 23 references. No appendix.
- Tables I-III and Figures 1-4 visually inspected on PDF pp. 3, 5, 6, 7. Restored heat-map axes, resource trace alignment, tabulated timings and architecture-specific counter sources.
- No separate supplement identified. Linked software/manuals and confidential application inputs were not obtained; no independent rerun.
- Status: **full read of supplied edition**. Human validation: **pending; AI-produced record**. Parent claim review pending.
- Reading observations: p. 16 accounts for node timestamp misalignment and counter wrap; p. 17 requires confirming user intent and obtaining scripts before diagnosis; pp. 18-19 separate profile-guided code changes from two request mistakes; pp. 19-20 discuss inaccurate instruction counters, validation limitations and portability tested only on two TACC systems.

## Research question, design, and context

This tool/experience paper asks whether continuous job-level monitoring can identify inefficient production workloads and guide support. TACC Stats monitors Lonestar and Stampede, with data collected since September 2013. It captures Linux and processor/device counters through a scheduler prolog, ten-minute samples and an epilog. Prolog collection takes about one second and later samples about half a second; the stated below-0.1% overhead is an estimate. The paper does not identify scheduler versions or provide a controlled overhead experiment.

Daily analysis tests imbalance, high cycles per instruction (CPI), idle nodes and step-function changes. Lariat supplies executable and intended-core information; jobs with unknown intended core use are omitted from applicable analyses. The website stores summary metrics for successful production jobs over one hour. The presented evaluation is five selected case studies triggered by nightly tests, followed by consultant/user investigation and sometimes VTune profiling. There is no sampled set of positives and negatives, precision/recall result, population-wide error denominator, or randomized intervention.

Measured outcomes include code-section timings, application runtime and confirmed request/use mismatches. Repeated-run counts, confidence intervals and controlled workload equality are not consistently reported. Some inputs are anonymized. The paper links open-source code, but that linked artifact was not separately inspected. No model training occurs.

## Extracted evidence

**Synthesis use.** Retain the two investigated multi-node request/single-node execution cases as direct conditional support, with reported user corrections but no quantified savings. Keep the compile-phase prescription site-specific and the output/build intervention bundled. Diagnostic safeguards, counter limits and application-code cases constrain any transfer to a script checker. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Requesting multiple nodes while executing on one | IV.D, p. 19; Fig. 2, p. 17 | Genome_map requested two nodes but only supported shared-memory parallelism; SI_Screening requested seven nodes but ran on one. Authors report both users subsequently stopped submitting multi-node jobs for those applications. | Two investigated cases, not an error rate. No quantified before/after total resource savings or runtime effect. | Confirmed case observations and reported correction | Capacity and scaling; Effective concurrency | Support: two investigated request/execution cases with reported correction, no quantified savings |
| Idle resources can be intentional | III.C, p. 16; IV procedure, p. 17 | Authors explicitly allow users to leave cores idle to obtain more memory per used core and verify intent before intervention. | Intended cores may require Lariat/user knowledge; an idle-core threshold alone is insufficient. | Implemented safeguard / prescription | Capacity and scaling | Qualification; Advice: establish memory needs and user intent before treating idle cores as a problem |
| Compilation inside a compute allocation can create an idle phase | Fig. 4 and caption, p. 18; III.C, p. 16 | A compile-then-execute job exhibits a long low-compute phase before counters rise at about 45 minutes; TACC discourages this workflow on its compute nodes. | Site-specific prescription; compilation can be legitimate elsewhere. No measured benefit from moving this particular compilation is supplied. | Observed trace plus site prescription | Preparation and runtime environment (preparation location and repetition) | Support; Advice: observed compile phase and site-specific guidance, without a measured relocation benefit |
| Legacy output handling and build settings can jointly cost runtime | IV.B, p. 19 | For a general-relativity application called Singularity, enabling compiler optimization/vectorization and removing repeated concatenate/delete operations was followed by a user-reported decrease from 19 to 14 hours for 11,000 iterations. | Bundled changes prevent attributing the reported 26% reduction to output handling alone. This application is unrelated to the similarly named container runtime. | User-reported before/after measurement | Storage and staging; Preparation and runtime environment (runtime policy tuning) | Support; Qualification: bundled output handling and compiler tuning, user-reported runtime change |
| A flagged counter is a starting point for diagnosis | IV.A-C, pp. 18-19 | Turbulence main-loop time falls from 983 to 886 seconds after code changes; MILC examples need application-specific routines and one stochastic case has unquantifiable whole-run improvement. | These are source/build optimizations, not direct resource-request corrections. CPI does not by itself diagnose the cause. | Case measurements / qualification | Not assigned | Method; Qualification: counter-guided application diagnosis does not identify a script defect |
| Hardware counter semantics can invalidate naive thresholds | V.A, pp. 19-20 | Sandy Bridge vector counters count issued instructions and can overcount useful work because instructions are reissued. | The authors use imperfect counters only as rough indicators and describe ongoing validation. | Measurement limitation / author explanation | Capacity and scaling | Method; Qualification: counter semantics restrict utilization thresholds |

## Appraisal

| Domain | Judgment and reason | Consequence |
| --- | --- | --- |
| Sampling and relevance | Directly relevant confirmed user mistakes, but five purposively selected cases and unspecified total investigated population. | Use as existence/mechanism evidence, never prevalence. |
| Measurement/comparison | Triangulates counter traces, profiles, scripts and user intent; some outcomes are user reports or bundled changes. | Preserve outcome provenance and avoid single-factor causal claims. |
| Dependence/uncertainty | Examples share a site/tool and consultation process; no uncertainty estimates. Authors disclose stochastic runtime in MILC. | No general expected speedup or independence assumption. |
| Transparency/reproducibility | Collection/test architecture and thresholds are concrete, software linked; private applications/data and incomplete counter validation limit reruns. | Reuse method concepts with fresh architecture validation. |
| Context/transferability | Low-use signatures depend on planned cores, shared-memory capability, site compilation policy and counters. Portability tested on Lonestar/Stampede CentOS only. | Static detection needs executable capability/launch analysis; runtime alerts need human or workload context. |

## Implication for the Slurm review

- Contribution: strongest catalog entry here is **multiple-node allocation for an execution that uses one node**, supported by two corrected cases. Also supports a staged workflow: detect anomaly, establish intent, inspect configuration, then recommend a repair.
- Does not establish: that all idle cores are wasted, that compile phases are universally bad, detection accuracy, Slurm-specific prevalence, or savings attributable to one script edit.
- Information requirement: **resolved launch/executable capability + runtime per-node use + workload intent/site policy**; potentially script text for the request, but not script text alone.
- Qualifications: memory-driven partial-core use; hardware faults can create similar counter drops; application code can dominate observed inefficiency.
- Follow-up references, not yet read: Browne et al. (SC 2013), *Enabling comprehensive data-driven system management for large computational facilities*; Del Vento et al. (SC 2011), *System-level monitoring of floating-point performance to improve effective system utilization*. Generic manuals/software references are not domain-paper counts.
- Decision: **include as direct evidence, one full-read paper**. Human validation and parent claim check remain pending.
