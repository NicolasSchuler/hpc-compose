# User Environment Tracking and Problem Detection with XALT

## Identity and relevance

- Kapil Agrawal, Mark R. Fahey, Robert McLay and Doug James, 2014; HUST workshop paper, DOI `10.1109/HUST.2014.6`.
- [Primary institutional full text](https://www.osti.gov/servlets/purl/1286770). The read version is the nine-page OSTI-hosted manuscript, retrieved 3 October 2026, `/private/tmp/icpe-slr-corpus/batch/agrawal-2014-xalt.pdf`.
- Reader/lane: review_batch_configuration, AI; batch-job configuration.
- **Direct measurement-method evidence:** links build configuration, runtime libraries, launcher arguments and batch identifiers, informing how configuration problems might be observed.
- XALT builds on ALTD and Lariat. Tables III–VI reuse 2012 predecessor data; these must not be counted as new XALT observations or independent replications.

## Full-reading receipt

- All **9 PDF pages** read in consecutive untruncated ranges **1–3, 4–6, 7–9**: sections I–VII, acknowledgements and all 27 references. No appendices.
- Figures 1–2 and Tables I–VI covered. Rendered pp.5–7 to inspect the database diagram and all tabular results; Figure 1's assembly listing is fully legible in extracted text.
- Specific observations: library-version identification may rely on site path conventions (p.3); module swaps can bypass a PATH-based wrapper (p.5); TotalView workarounds omit those executions from the database (p.6); launcher-free execution tracking remains future work (p.8).
- Linked source and predecessor data were not audited or rerun. No separate supplement is supplied. Main manuscript is fully read; modern XALT behavior is not inferred from this alpha-release description.
- Human validation: **pending; AI-produced record**.

## Research question, design, and context

XALT aims to collect executable/library provenance and runtime context transparently enough for support staff to study software demand and diagnose configuration problems. It wraps the linker and parallel launcher, inserts a build identifier into an ELF section, records linker output and runtime information, and joins these through a database. Shared-library resolution is queried with ldd; job identifiers, launch arguments, timings and environment variables provide operational context (pp.2–5).

The paper combines architecture, deployment experience and illustrative descriptive reports. The alpha prototype was installed on Cray XE/XC, SGI Ultraviolet and Intel clusters at NICS, TACC, LANL and CSCS. Tables I–II summarize a small, unspecified set of alpha users/test cases on Stampede. Tables III–VI instead describe earlier NICS data from Kraken and Jaguar in 2012. Units vary among compilations, executions, users and CPU hours; they are not independent jobs or defects. Selection windows and full denominators for the alpha reports are not reported. There is no controlled diagnostic study, accuracy benchmark, measured overhead comparison or user-support intervention. The authors explicitly discourage drawing conclusions from the preliminary alpha sample (p.6).

## Extracted evidence

**Synthesis use.** XALT supplies provenance and measurement methods for relating declarations to effective runtime dependencies, including a mechanism by which runtime libraries can differ from link-time libraries. Its wrapper gaps, preliminary reports and reused predecessor data limit coverage and do not establish configuration-defect prevalence or diagnostic benefit. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Join build and execution context | §II.D–F, pp.3–5; Figs.1–2 | An embedded build identifier connects a runtime record to linkage, libraries, launcher options and environment information. | Requires interception and successful identifier extraction; architecture does not prove complete coverage. | Mechanism | Preparation and runtime environment (runtime compatibility) | Method — provenance architecture, not evaluated defect detection |
| Track effective dependencies rather than declarations alone | §II.C–D, p.3; §V, p.8 | Listed link libraries may be unused; module loads do not demonstrate that a particular executable used a library. | Filtering and version attribution are site-dependent. | Author explanation/design | Preparation and runtime environment (runtime compatibility) | Method; Qualification — declarations alone do not establish the libraries actually used |
| Runtime libraries can change | §II.F, pp.4–5 | The database records link-time and execution-time library information separately because shared-library resolution may change. | ldd-based collection is described; exhaustive coverage of dynamically loaded dependencies is not evaluated. | Mechanism | Preparation and runtime environment (runtime compatibility) | Support; Qualification — effective dependency resolution can change; collection coverage is not exhaustive |
| Instrumentation has selection gaps | §III.B,D, pp.5–6 | Module ordering affects interception, and debugger integration can require bypassing the wrapper; bypassed TotalView runs are absent. | No missed-execution proportion is measured. | Operational observation | Not assigned | Method; Qualification — interception gaps limit the observed population |
| Sample reports illustrate attribution | §IV, p.6, Tables I–II | Alpha reports associate compilation counts with compiler/user and execution hours with application paths. | Small preliminary sample, without population denominators; no bad-configuration count. | Descriptive measurement | Not assigned | Method; Background — descriptive attribution reports without a configuration-defect denominator |
| Historical usage data are reused | §IV, pp.6–7, Tables III–VI | The paper illustrates application/library/version usage using 2012 Kraken/Jaguar data. | These are predecessor measurements, not evidence that the new prototype detected defects. | Reused descriptive measurement | Not assigned | Background; Qualification — predecessor usage data are not new prototype defect evidence |
| Detection remains partly prospective | §IV future work, p.7; §VI, p.8 | Failed-link clustering, changed-library analyses, richer reports and launcher-free tracking are proposed extensions. | Introductory promises of automatic alerts must not be read as an evaluated checker. | Proposed capability | Preparation and runtime environment (runtime compatibility) | Method — proposed diagnostic extensions remain unevaluated |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Relevant instrumentation, but alpha observations are small and unspecified; historical tables are separately sourced. | Support measurement design, not prevalence estimation. |
| Measurement and comparison | No defect oracle, detection accuracy, alert outcome or measured overhead control. | Lightweight and diagnostic-benefit claims are goals/descriptions rather than demonstrated effect sizes. |
| Dependence and uncertainty | Compilations/executions repeatedly arise from the same users/apps; no uncertainty reported. | Do not treat invocation counts as independent jobs or failures. |
| Transparency and reproducibility | Data model, wrapper steps and installation issues are detailed; source is referenced, but datasets/queries and exact sampling windows are incomplete. | Reimplementable architecture, incomplete reproducibility of tables. |
| Context and transferability | Site module layouts, launcher variants and debugger paths affect observability; alpha implementation is historical. | Revalidate collection coverage for the review's target environment. |

## Implication for the Slurm review

- Supports combining allocation/script evidence with executable provenance, launch arguments and effective runtime libraries. The distinct compile, invocation and batch-job units should guide joins and denominator definitions.
- Does not establish an accurate automatic configuration detector, zero overhead, full execution coverage or reduced debugging time. The title's problem-detection objective is broader than the demonstrated sample reports.
- Information requirement: runtime and build records, environment/module configuration and scheduler identifiers; script text alone cannot provide the described provenance.
- Preserve wrapper bypass and launcher-free gaps. Automatic system-wide collection is an aspiration constrained by these stated exceptions; a missing record is not evidence of an absent application.
- Follow-up references: Fahey et al., *Software Usage on Cray System across Three Centers* (CUG 2012), ALTD and Lariat descriptions, and tacc_stats integration. They are unreviewed discovery candidates here.
- Include as **Direct instrumentation/prior-art evidence**. Human validation and implementation-specific coverage verification remain pending.
