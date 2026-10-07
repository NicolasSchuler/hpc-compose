# Container solutions for HPC Systems: A Case Study of Using Shifter on Blue Waters

## Identity and relevance

- Maxim Belkin, Roland Haas, Galen Wesley Arnold, Hon Wai Leong, Eliu A. Huerta, David Lesny and Mark Neubauer; PEARC 2018, eight-page conference paper.
- DOI **10.1145/3219104.3219145**; read [arXiv:1808.00556v1](https://arxiv.org/pdf/1808.00556v1), dated 1 August 2018. Retrieved 3 October 2026; local source `/private/tmp/icpe-slr-corpus/batch/shifter-2018-blue-waters.pdf`.
- Reader/lane: review_batch_configuration, AI; batch-job configuration.
- **Supporting HPC evidence:** PBS/ALPS container-launch configuration, measured startup consequences, and operational failure conditions relevant to conditional batch-script analysis. These are not current Slurm semantics.
- Same Shifter tool family as Canon and Jacobsen (2016), but a separate Blue Waters deployment and experiments. LIGO workflow description reuses the BOSS-LDG project and Figure 7 from that report.

## Full-reading receipt

- All **eight pages** read consecutively **1–3, 4–6, 7–8**, untruncated, including every section, acknowledgments and 19 reference entries; no appendices.
- All seven figures and Table 1 visually inspected on pp.2, 4–6. Visual inspection resolved process-count curves, figure legends, and accounting-table columns. An earlier truncated attempt was discarded and pp.1–3 reread in full.
- Specific observations: `gres=shifter16` activates necessary site prologue/epilogue behavior (p.2); LDAP lookup overload requires a site cache fix (p.3); startup tests distinguish image selection at submission from selection at launch (pp.4–5); Blue Waters lacks the FUSE support required for CVMFS, motivating a Lustre copy (p.6).
- No separate supplement identified. Cited demo slides, repositories, raw benchmark data and referenced studies were not independently read or reproduced. Complete main-paper read; **human validation pending; AI-produced record**.

## Research question, design, and context

This deployment study asks how Shifter supports nontraditional workloads on Blue Waters and what overheads and operational problems occur. It describes Shifter 16.08.3 with PBS, ALPS, Cray Linux Environment, Lustre and the Gemini network. Selected experiments compare MPI collectives, I/O, and startup behavior. OSU 5.3.2 uses a CentOS 7 image with MPICH 3.2; container MPI benefits from the Cray host libraries through ABI compatibility. Native and container collective tests run within the same batch allocation, at 64 and 1,024 ranks (four and 64 nodes). Compilers come from different environments; exact equality of all toolchain components is not established.

IOR uses commit aa604c1 on 16 nodes and seven participating cores per node, comparing container tests against regularly executed Jenkins native tests with matching input and node layout. Figure 3 plots approximately 12 container and 30 native benchmark values; temporal pairing, order and cache controls are not stated. Startup experiments compare 36 MB and 1.7 GB images: 2–4,096 nodes at one process per node, and 1–16 processes per node on 80 nodes. Repetition counts and uncertainty estimates for these curves are not reported. Accounting analysis describes September 2016–March 2017 jobs lasting at least one hour; a five-minute threshold reportedly changes the application distribution little. Figure 6 separately extends the usage timeline to March 2018. Production incidents are selected experience reports with no denominator or systematic incident-sampling method.

## Extracted evidence

**Synthesis use.** This historical PBS/ALPS deployment contributes site-setup, image-preparation and storage/integration evidence, including measured repeated-launch costs and selected service failures. Multi-image jobs remain legitimate, startup timings do not establish total turnaround, and successful MPI comparisons and site-specific flags cannot become universal Slurm prescriptions. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Container execution requires a site resource flag | Shifter on Blue Waters, p.2; Figure 1 | `-l gres=shifter16` requests prologue and epilogue operations that establish and remove the container environment. | Mandatory for this Blue Waters deployment; not a generic Slurm GRES rule. | Implemented site mechanism | Preparation and runtime environment (runtime compatibility); Steps and lifecycle; Effective submission semantics (valid resolution context) | Support; Qualification — a deployment-specific flag activates required setup/cleanup |
| More than one image per allocation is legitimate | p.2 | Supplying `--image` to Shifter at each ALPS launch permits different images within one job. Submission-time `UDI` prepares the image on all allocated nodes. | Authors favor launch selection for single-task work and submission selection for MPI; flexibility can justify the former. | Mechanism and prescription | Steps and lifecycle; Preparation and runtime environment (preparation location and repetition) | Advice; Qualification — image-selection guidance retains deliberate multi-image flexibility |
| Image-selection stage affects repeated launch cost | Startup section, pp.4–5; Figure 4b | On 80 nodes, submission-selected images keep reported launch time nearly constant as processes per node rise; launch-selected images incur increasing time. | Two image sizes, tested stack only; no repetitions/intervals, precise timing boundary or cold-download breakdown. Moving work into a prologue is not proof of reduced total turnaround. | Controlled configuration comparison | Preparation and runtime environment (preparation location and repetition) | Support; Qualification — measured launch-time differences exclude a complete turnaround comparison |
| Node scale increases startup cost | pp.4–5; Figure 4a | Launch time rises with node count; authors describe faster-than-linear growth above 2,048 nodes. | Sparse points, no fitted scaling model or uncertainty. Image-size differences are smaller than node/process-count effects, not literally zero. | Measurement and author interpretation | Preparation and runtime environment (preparation location and repetition) | Support; Qualification — selected startup scaling measurements lack a fitted model and uncertainty |
| Failures can arise below the script layer | p.3, five incidents | Reports include aborted-download stale state, incomplete images marked ready, repeated downloads exhausting gateway memory, absent Munge, and concurrent LDAP lookup failures at scale. | No incidence rates. Recovery requires service/database/cache administration in several cases. | Operational observations | Preparation and runtime environment (preparation location and repetition); Preparation and runtime environment (runtime compatibility); Steps and lifecycle; Storage and staging | Support; Qualification — selected preparation/readiness/service failures often require administrative repair |
| Compatible host MPI can preserve performance | pp.3–4; Figure 2 | Collective curves for native and container execution closely overlap in the shown 1,024-rank tests. | Same allocation helps control placement; production traffic remains uncontrolled. No statistical test supports the phrase “statistically the same.” | Microbenchmark comparison | Preparation and runtime environment (runtime compatibility) | Qualification — overlapping conditional microbenchmark curves do not establish statistical equivalence |
| External filesystem/protocol choices constrain portability | ATLAS, NANOGrav and LIGO, p.6 | Missing FUSE support required copying relevant CVMFS contents to Lustre; GridFTP transfers could burden the data server. | Workflow/site-specific integration, not proof of a universally defective filesystem or transfer command. | Experience and mechanism explanation | Storage and staging; Preparation and runtime environment (runtime compatibility) | Support; Qualification — site-specific filesystem and transfer constraints require contextual interpretation |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Selected production science teams, incident accounts and microbenchmarks at one center. | Good concrete configuration examples; no general user-error prevalence. |
| Measurement and comparison | Same-allocation MPI comparison is helpful; IOR uses a scheduled native reference, and startup timing boundaries are incompletely specified. | Preserve workload and comparison conditions; avoid universal overhead or end-to-end savings claims. |
| Dependence and uncertainty | Repetitions/intervals absent for startup and MPI; shared nodes, libraries and development family. | Close curves do not establish statistical equivalence or independent replication. |
| Transparency and reproducibility | Versions, benchmark commit, workloads and accounting threshold supplied, but raw data, full scripts and incident logs absent. | Figures support qualitative effects; exact reanalysis requires additional artifacts. |
| Context and transferability | Historical PBS/ALPS deployment and site service dependencies. | Translate the principle of launch/setup consistency; do not copy its flags into Slurm checks. |

## Implication for the Slurm review

- Supports conditional checks for required site setup, image availability and repeated container initialization; supports runtime/site diagnostics for authentication and metadata-service bottlenecks.
- Does not establish the frequency of script mistakes, universal benefit from one image per allocation, or that large container images alone cause slow startup. Application node-hour totals are usage, not failure or inefficiency denominators.
- Information requirements: resolved launch commands and image identity, site prologues, workload intent, process/node counts, and runtime/service evidence.
- Preserve benign alternatives: different images can intentionally coexist in a job; many small pilots can allow resource release as HTC backlog changes. Accounting thresholds and the longer Figure 6 timeline must remain attached to any usage summary.
- Follow-up references: BOSS-LDG (2017), DOI 10.1109/eScience.2017.47; pilot-job model (2012), DOI 10.1145/2287076.2287094. Discovery pointers only, with workflow ownership to be reconciled.
- Include as **Supporting HPC evidence**. Human validation and exact startup timing-boundary verification remain pending.
