# Open XDMoD: A Tool for the Comprehensive Management of High-Performance Computing Resources

## Identity and relevance

- Authors, year, venue/publication status: Jeffrey T. Palmer, Steven M. Gallo, Thomas R. Furlani, Matthew D. Jones, Robert L. DeLeon, Joseph P. White, Nikolay Simakov, Abani K. Patra, Jeanette Sperhac, Thomas Yearke, Ryan Rathsam, Martins Innus, Cynthia D. Cornelius, James C. Browne, William L. Barth, Richard T. Evans; Computing in Science & Engineering 17(4), 2015, pp. 52–62.
- DOI/arXiv and primary source URL: [10.1109/MCSE.2015.68](https://doi.org/10.1109/MCSE.2015.68); [NSF repository PDF](https://par.nsf.gov/servlets/purl/10403090). DOI independently matched to the project's own citation instructions.
- Exact edition, retrieval date, local source path: eleven-page published IEEE edition, printed pp. 52–62, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/open-xdmod-2015.pdf`.
- Reader and lane: `/root/review_resource_waste` (AI), resource use and waste.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. Job-level diagnostics relate allocated cores to actual activity, support user intervention and distinguish user/application problems from facility problems. No specific script correction is disclosed.
- Related reports/shared dataset or study family: XDMoD/SUPReMM/TACC_Stats; CCR Rush and related XSEDE monitoring deployments. XALT 2014 belongs to the batch lane. Earlier/later family reports may reuse examples and are not independent trials.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all eleven PDF pages, sequential 1–3, 4–6, 7–9, 10–11 (printed 52–62), untruncated. Author biographies and the final publisher panel were included.
- Main sections, appendices, references, tables and figures covered: background; installation/customization; interface; application kernels; SUPReMM performance data; concluding future work; acknowledgment; all 12 references, biographies, Table 1 and Figures 1–7. No appendix.
- Visual inspection performed and extraction gaps resolved: original PDF pp. 3–9, printed 54–60, including architecture, query table, UI, time series and intervention example. Figure 7's two runs have different node sets/time spans; they are not a matched speedup graph. Figure 6 separates unclassified applications from absent launch information.
- Supplementary material read; unavailable/unread items and their consequence: linked software, user manual and video not separately audited; no raw cohort or executable reproduction package supplied with the article.
- Full/partial status and reason: **full**, complete article and visual content read.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

This is a system/tool description with selected operational examples, not a prevalence study or controlled trial. Open XDMoD ingests job-accounting records from Slurm, PBS, Grid Engine and LSF, links organizational information and provides role-based charts/reports. SUPReMM adds job-boundary and periodic telemetry (typically ten minutes), plus application/library identity through tools such as XALT. Repeated application kernels run the same inputs through normal queues to detect facility performance regressions.

Examples concern CCR Rush in 2013–2014, with additional XSEDE observations. A database illustration reports aggregation on 33 million historical jobs; that is a query-performance context, not the population used for the job-efficiency example. The paper gives no total number of diagnosed jobs, selection method, correction specification, comparison repetitions or uncertainty intervals. The illustrated user intervention compares an initially inefficient job with a similar later job after staff consultation. Future work includes a single-job viewer and accelerator metrics; these must not be retrospectively labeled evaluated capabilities of this edition.

## Extracted evidence

**Synthesis use.** Retain as monitoring/support prior art with an observed consultation-associated change in CPU activity, whose exact repair and comparable work are unspecified. Facility-side I/O faults and missing launch identity are alternative explanations to user defects. Accounting checks, weighting and mean-memory observations support diagnosis design without establishing causal speedup or recovered capacity. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Accounting records need validation | Installation/customization, printed p. 55 (PDF4) | Ingestion checks missing data, inconsistent core/node counts and disagreements between elapsed time and timestamps. | These are record-consistency checks, not evidence that every discrepancy was caused by a user's script. | Implemented method description | Not assigned | Method: accounting consistency checks do not identify user-script causation |
| Job counts and consumed capacity differ | Printed pp. 56–57, Figure 3 | Single-core jobs dominate counts in the CCR example, while larger parallel jobs dominate CPU hours. | Historical workload illustration; denominator changes alter conclusions about the importance of inefficient jobs. | Measurement | Capacity and scaling | Method; Qualification: job counts and consumed-capacity weighting differ |
| Low activity can follow an incorrectly executed job | SUPReMM, printed pp. 59–60, Figure 7 | The selected job used less than 35% CPU user time across its nodes; after consultation a similar job reached nearly full CPU user-time use. | No exact edit, algorithm, input equivalence or walltime speedup is reported. Different displayed runs cannot establish causal throughput gain or a script-error prevalence. | Operational case observation | Capacity and scaling; Effective concurrency | Support; Qualification: selected consultation-associated activity change with undisclosed correction and unmatched runs |
| Facility faults also cause poor job performance | Printed p. 58, Figure 4 | Repeated IOR kernels detected a filesystem slowdown coincident with a network-switch firmware upgrade; performance was later restored. | Diagnosis took several maintenance windows. This example is not a user misconfiguration. | Operational case observation | Storage and staging | Qualification: facility/network changes provide a non-user cause of filesystem slowdown |
| Low average memory use motivates investigation | Printed pp. 58–59, Figure 5 | Mean memory use per core is well below installed per-core capacity in the illustrated Rush period. | Means omit individual peaks; capacity is not requested memory. Text/caption shorthand about node memory should be read in the explicit per-core context. | Measurement | Capacity and scaling | Support; Qualification: low mean installed-capacity use does not measure peak demand or requested memory |
| Job identity can be missing because of launch method | Printed p. 59, Figure 6 | The chart distinguishes unrecognized user code, restricted names and unavailable job-level information, the latter attributed as likely launch-related. | Missing identity is not evidence of bad code or zero resource use. CPI and idle time are separate proxies, not scientific-output metrics. | Measurement explanation | Not assigned | Method; Qualification: launch instrumentation can explain missing application identity |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Relevant production support examples, selected by tool developers without a sampling frame. | Supports feasibility and information needs, not population error rates. |
| Measurement and comparison | Accounting, activity, application identity and controlled system probes are distinguished; selected user rerun lacks matched inputs and explicit correction. | Do not turn the utilization change into a runtime speedup or a validated script rule. |
| Dependence and uncertainty | Shared site/tool family and repeated user jobs; no sample-size/interval reporting for intervention success. | Avoid treating related publications as independent efficacy evidence. |
| Transparency and reproducibility | Architecture and collector integration documented; open software available. Exact diagnosed job data and edits absent. | Reproduce framework behavior separately from claimed operational impact. |
| Context and transferability | Slurm ingestion and Linux monitoring are relevant; examples predate modern GPU deployments. | Transfer metric distinctions and support workflow, not historical numerical expectations. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: allocation telemetry can trigger useful user support, but diagnostics should combine launch identity, actual activity and facility health rather than infer a script fault from one low metric.
- What this paper does not establish: a reproducible offending script/fix pair, prevalence of errors, or a controlled estimate of capacity recovered.
- Tentative information requirement: site configuration, resolved launch metadata and runtime evidence; workload intent for correction.
- Conflicting or qualifying evidence to preserve: the system-regression example demonstrates a non-user cause; absent application metadata depends on launch instrumentation. A similar rerun is not a matched benchmark.
- Relevant follow-up references (discovery candidates, not already-read evidence): Browne et al., SC2013 data-driven system management; Barry, CUG2013 resource utilization reporting. XALT is separately owned by the batch lane.
- Final inclusion decision and remaining checks: include as supporting operational/measurement evidence; human validation pending; preserve XDMoD family dependence.
