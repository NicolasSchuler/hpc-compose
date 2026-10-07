# Monitoring and characterizing GPU Usage

## Identity and relevance

- Authors, year, venue/publication status: Le Mai Weakley, Scott Michael, Laura Huber, Abhinav Thota, Ben Fulton, Matthew Kusz; Cray User Group 2023 proceedings paper.
- DOI/arXiv and primary source URL: conference DOI not established; [CUG PDF](https://cug.org/proceedings/cug2023_proceedings/includes/files/pap139s2-file1.pdf).
- Exact edition, retrieval date, local source path: eight-page CUG2023 edition retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/iu-gpu-cug2023.pdf`.
- Reader and lane: `/root/review_resource_waste`, AI reader; resource requests/use, transferred from batch lane.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. It compares GPU requests with observed use on Slurm and explains job-attribution errors and interpretive limits.
- Related reports/shared dataset or study family: later journal publication with the same title, [DOI10.1002/cpe.8341](https://doi.org/10.1002/cpe.8341), discovered but not read; count this study once. CSCS GPU reporting supplies an architectural antecedent; XALT is a measurement dependency, not an independent validation.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all eight pages, sequential untruncated chunks 1–3, 4–6 and 7–8; p.1 had also been inspected during screening.
- Main sections, appendices, references, tables and figures covered: introduction, motivation, implementation, job/application analyses, monitoring survey, conclusions, acknowledgments, all 11 references; Figures 1–7, Tables I–II, Listing 1 and Equation 1. No appendix appears.
- Visual inspection performed and extraction gaps resolved: rendered pp.3–7 inspected, covering the complete quantitative/graphical material. Confirmed equally weighted job distributions, GPU-card-hour chart, process aggregation formula and application counts.
- Supplementary material read; unavailable/unread items and their consequence: no standalone supplement read. Logs, attribution-fix history and per-job outcomes were not available in the paper. Later journal edition remains unread and may differ.
- Full/partial status and reason: **Full conference paper read**. Section III pp.3–4 diagnoses record duplication/device mapping; Section IV p.4 defines the populations/weights; Section VI p.8 explicitly limits efficiency interpretation.
- Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

Indiana University describes an NVML/Slurm GPU accounting system and analyzes requested-versus-observed GPU activity. Its epilog obtains per-process GPU records, stores JSON in Slurm's AdminComment and extracts it daily with sacct into a database. Utilization sums process activity multiplied by process duration and divides by allocated GPUs times job walltime. This measures activity time, not occupied GPU cores or useful work. Overlapping processes complicate that aggregation. Memory reporting takes the maximum of recorded high-water marks.

The job analysis covers Carbonate from July 2020 to March 2023 and Big Red 200 from December 2022 to March 2023: 295,470 GPU-requesting jobs overall. Hardware, user populations and workload mix differ; Carbonate includes P100/V100 resources, whereas Big Red 200 has 64 four-A100 nodes. Plots examine monthly distributions, GPU counts and software installation source. XALT provides partial application visibility; experts classify applications using executable paths and project descriptions. Its units are application runs/walltime, distinct from job GPU-hours. No matched intervention tests improvements to scripts or launch settings.

A convenience survey circulated through community channels received 11 responses from an estimated reach exceeding 300 institutions. Eight reported GPU monitoring. This small self-selected sample cannot establish representative adoption. No inferential uncertainty, dependence model for repeated users/projects or public analysis artifact is reported.

## Extracted evidence

**Synthesis use.** Retain request/nonuse observations as diagnostic motivation and accounting implementation as methodological evidence. Preserve job-count versus GPU-card-hour/application-run units, exclusion of zero-use jobs in selected plots, attribution faults and missingness. Low activity can still deliver acceleration; no row establishes defective-script prevalence, safe GPU removal or causal correction savings. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Requested accelerators sometimes receive no observed use | §IV-A p.4 | Authors report 156,785 of 295,470 GPU-requesting jobs, approximately 53%, did not use GPUs. | Job count, not GPU-hours lost; cause and scientific intent not diagnosed; accounting limitations apply. | Observation | Capacity and scaling | Support; Qualification: observed request/nonuse count, not diagnosed script defects or GPU-hours lost |
| Utilization summaries depend on denominator | §III p.3 Eq.1; §IV-A pp.4–5 Figs.2–3 | Monthly utilization plots weight each job equally, excluding jobs with no GPU use; GPU-card-hour totals appear separately in Fig.5. | Numerous short jobs can dominate counts while long jobs dominate resource time. | Measurement definition | Capacity and scaling | Method; Qualification: job-weighted nonzero-use plots differ from GPU-card-hour totals |
| Attribution errors can mimic or obscure misuse | §III pp.3–4 | Duplicate process records required GPU visibility filtering and PID/start-time/serial disambiguation; device ordering required a gres.conf workaround. | Operational fixes, not measured user-caused defects; historical affected counts largely unspecified. | Operational observation | Capacity and scaling; Placement and visibility | Method; Qualification: collection/device attribution faults can mimic misuse, not measured user placement defects |
| Data loss needs explicit handling | §III p.3 | Ring buffers can overwrite old records; the 65,535-character accounting field can truncate large records. | Authors describe few affected jobs but do not give exact missingness by analysis group. | Measurement limitation | Capacity and scaling | Method; Qualification: overwritten/truncated accounting limits coverage |
| Application observations are not job-population estimates | §IV-B p.7, Tables I–II, Fig.7 | Analysis identifies 645 unique applications; staff-installed software has a higher median utilization in the displayed comparison. | XALT captures a subset; differences can reflect workload/user selection, not installation quality causally. | Observation | Capacity and scaling | Method; Qualification: selected application observations do not estimate job-population behavior or causal installation effects |
| Low GPU activity need not mean a bad resource choice | §VI p.8 | Authors explain that low-utilization applications can nevertheless run faster than CPU-only counterparts. | The illustrative 20% utilization/threefold speedup is a hypothetical decision example, not a measured trial. | Author qualification | Capacity and scaling | Qualification: low activity can still be beneficial, the cited speedup example is hypothetical |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Substantial production request/use corpus from two resources at one institution. | Supports a diagnostic motivation, not general defect prevalence. |
| Measurement and comparison | Detailed attribution hazards; equal job weighting and no causal control. Reported overall mean 11%, nonzero mean 26% and zero fraction 53% do not reconcile under one simple unweighted population; detail is insufficient to resolve this. | Use the directly reported request/nonuse count with caveats; do not derive saved GPU-hours or reconcile means by invention. |
| Dependence and uncertainty | Repeated users/jobs and changing populations; no intervals or account-adjusted analysis. | Temporal differences do not prove education or tuning effects. |
| Transparency and reproducibility | Formula and implementation issues described; raw data and precise impact of fixes absent. | Useful methodology evidence, incomplete reproducibility. |
| Context and transferability | NVIDIA-specific historical implementation; two sites' partitions have different caps/workloads. | Do not treat 2023 library/tool limitations as current facts or transport thresholds mechanically. |

## Implication for the Slurm review

- Supported contribution: request/nonuse evidence and a measurement checklist for accelerator diagnostics: allocate/use alignment, process attribution, missingness, denominator and useful-work interpretation.
- What this paper does not establish: the fraction of scripts containing defects, automatically safe GPU removal, or causal savings from a particular correction.
- Tentative information requirement: **resolved GPU requests, site configuration, workload intent and validated runtime evidence**.
- Conflicting or qualifying evidence: low activity can still accelerate a workload; changing workload mix can explain temporal gains. The survey and application-run tables must not be substituted for job prevalence.
- Relevant follow-up references: CSCS2018 *GPU Usage Reporting*; Samuel et al.2012 Keeneland GPU utilization (DOI10.1145/2335755.2335793). Discovery only; XALT is assigned elsewhere.
- Final inclusion decision and remaining checks: include as supporting empirical/measurement evidence; later journal version and human validation pending.
