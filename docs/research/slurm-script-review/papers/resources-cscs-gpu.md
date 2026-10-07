# GPU Usage Reporting

## Identity and relevance

- Authors, year, venue/publication status: Nicholas P. Cardo, Miguel Gila, Mark Klein; Cray User Group2018 proceedings paper.
- DOI/arXiv and primary source URL: DOI not established; [CUG paper](https://cug.org/proceedings/cug2018_proceedings/includes/files/pap152s2-file1.pdf).
- Exact edition, retrieval date, local source path: four-page CUG2018 paper, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/cscs-gpu-2018.pdf`. Companion presentation not substituted for the paper.
- Reader and lane: `/root/review_resource_waste`, AI reader; resource requests/use.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. Makes GPU nonuse within a Slurm batch allocation visible to users and records concrete collection failures that could corrupt such diagnoses.
- Related reports/shared dataset or study family: CSCS Piz Daint/RUR accounting implementation; cited as an antecedent by the separately read IU2023 paper. No shared job dataset established.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all four PDF pages sequentially in one untruncated extraction.
- Main sections, appendices, references, tables and figures covered: all eight sections, acknowledgment and all ten references; unnumbered JSON/code examples and job-summary table. No numbered figures/tables or appendix.
- Visual inspection performed and extraction gaps resolved: rendered pp.2–3 inspected, including JSON, plugin modifications and report output; source formatting confirmed rather than treating broken example punctuation as extraction damage.
- Supplementary material read; unavailable/unread items and their consequence: companion slides, deployment code and production logs not read. No controlled validation artifact supplied.
- Full/partial status and reason: **Full paper read**. Design objectives (§II p.1), accounting integration (§IV–V pp.2–3), and production timeout fix (§VI pp.3–4) distinguish this from an abstract-only tool description.
- Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

This operational engineering report asks how to capture GPU usage, link it to Slurm jobs, and expose it in ordinary job reporting. CSCS adapts Cray Resource Utilization Reporting plugins for native Slurm on Piz Daint, an NVIDIA P100 system with more than5,300 GPUs. Prolog/epilog integration and aggregation across the allocated node list produce GPU seconds and memory high-water summaries. JSON is stored in the existing AdminComment accounting field and retrieved with sacct/JQ or the Jansson library. A batch-output report includes allocated nodes, requested/elapsed time, energy, GPU data and scratch inode usage.

The solution is tested on the Dom development system and then deployed on Piz Daint; the paper reports continuous production operation since February21,2018. There is one sample job report and one favorable unsolicited user response. Dataset sizes, measured overhead, error rates before/after, missing-record counts, independent measurement baselines and survey/user-study methods are not supplied. System-level reporting remains future work. The report's purpose is deployment feasibility and useful visibility, not estimating the prevalence of bad requests.

## Extracted evidence

**Synthesis use.** Retain as deployed GPU-accounting prior art and evidence that resource association, duplicate records and missing data must be checked before diagnosing nonuse. Integration and open-file-limit corrections concern the monitoring system. The sample report and qualitative operational fixes establish neither user-script error frequency nor measured GPU-hour savings. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| GPU allocation is distinguishable from observed GPU use | §§I–II p.1; §V-C p.3 | Per-job GPU accounting lets a user see whether an available accelerator was used; elapsed time and maximum GPU seconds provide an approximate activity comparison. | No validated harmful-nonuse threshold or diagnosed error count is reported. | Implemented capability | Capacity and scaling | Method: implemented allocation/use reporting without a validated harmful-nonuse threshold |
| Job/resource association needs scheduler context | §V-B p.3 | Native Slurm lacks the ALPS node list expected by RUR; implementation switches to SLURM_JOB_NODELIST. | Site integration correction, not a user-script mistake. | Operational observation | Preparation and runtime environment (runtime compatibility) | Method; Qualification: scheduler/runtime integration correction in the collector, not a user-script mistake |
| Counter records can double count | §V-B p.3 | Authors report fixing doubled GPU seconds by skipping zero-memory records in a plugin. | No general validation against independent GPU traces; historical affected count absent. | Operational observation | Capacity and scaling | Method; Qualification: reported counter correction without independently measured attribution accuracy |
| Reporting does not cover all job modes equally | §V-C p.3 | Summary is appended directly to the batch stdout file; interactive jobs not launched with sbatch lack this output path. | Accounting access may still exist; do not claim every user receives the same report. | Capability limitation | Not assigned | Method; Qualification: report delivery differs by job mode |
| Small-system success did not guarantee production completeness | §VI pp.3–4 | RUR timeouts/missing data on7,134 compute nodes were traced to rsyslogd open-file limits; raising8,192 to16,384 reportedly removed both symptoms. | Qualitative before/after result without observed counts/duration. | Operational observation | Preparation and runtime environment (runtime policy tuning) | Method; Qualification: reported monitoring-service limit correction, without quantified completeness or application benefit |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concrete Slurm GPU-accounting deployment; no defined scientific workload sample. | Include as measurement-tool evidence, not prevalence evidence. |
| Measurement and comparison | Explicit double-count and loss issues; approximate GPU-time interpretation. | Validate attribution/completeness before interpreting nonuse. |
| Dependence and uncertainty | Sample report and single unsolicited compliment; no repetitions or intervals. | Cannot infer measured user benefit or average savings. |
| Transparency and reproducibility | Integration snippets detailed but no full reproducible artifact; JSON example has missing punctuation, and report invocation is called epilog earlier but slurmctld prolog later. | Architectural recipe, not copy-ready validated implementation. |
| Context and transferability | Cray RUR/native Slurm, P100 and site-specific reports. | Generalize the accounting principle; do not assume current compatibility or universal fields. |

## Implication for the Slurm review

- Supported contribution: runtime feedback is prior art for identifying allocated-but-unused accelerators; collection errors are alternative explanations to exclude.
- What this paper does not establish: an automatic static checker, quantified configuration errors, or GPU-hour savings after changing submissions.
- Tentative information requirement: **resolved allocation, scheduler accounting and runtime evidence**, plus workload intent before calling nonuse an error.
- Conflicting or qualifying evidence: reporting availability differs for interactive jobs; prototype success on a small system missed production-scale data loss.
- Relevant follow-up references: original RUR/Slurm documentation are technical context, not independent scholarly studies; IU2023 provides a later related implementation already read.
- Final inclusion decision and remaining checks: include as supporting operational evidence; no effect-size aggregation warranted; human validation pending.
