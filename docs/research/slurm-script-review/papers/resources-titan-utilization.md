# Learning from Five-year Resource-Utilization Data of Titan System

## Identity and relevance

- Authors/year/venue: Feiyi Wang, Sarp Oral, Satyabrata Sen, Neena Imam; IEEE CLUSTER 2019.
- DOI/primary source: [10.1109/CLUSTER.2019.8891001](https://ieeexplore.ieee.org/document/8891001/); [OSTI manuscript](https://www.osti.gov/servlets/purl/1606979).
- Exact edition/retrieval/path: six-page author manuscript deposited at OSTI, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/titan-utilization-2019.pdf`. PDF pages 1-6 used below; publisher text equivalence not verified.
- Reader/lane: `/root/review_resource_waste` (AI), Resource use and waste.
- Relevance: **Supporting HPC evidence.** Connects job allocations, memory/GPU use and user-chosen smaller jobs/spare-node retry configurations to production observations. It helps distinguish poor request choices from reliability-driven choices.
- Study family: Titan RUR/OLCF operational data; related Titan reliability and GPU-monitoring papers may use the same system/events and are not independent replications.

## Full-reading receipt

- **Six pages read completely**, sequential chunks **1-3, 4-6** including ten references and acknowledgment; no appendix. An initial 4-6 output was truncated by excessive extracted chart whitespace; all 4-6 were reread untruncated after collapsing repeated spaces, without removing words.
- Sections I-IV, Tables I-V, Figures 1-6 covered. All tables/charts visually inspected on pages 2-5, resolving the 2018 memory exception and job-size bins.
- No supplement identified; raw RUR records/analysis scripts unavailable in the read edition. Referenced documentation not read as part of this receipt.
- Status: **full read of supplied manuscript**; human validation **pending, AI-produced record**. Parent claim check pending.
- Specific observations: pp. 1-2 explain pre/post-job snapshots and nonzero ALPS exit status; pp. 2-3 explicitly warn `max_rss` can miss a previous peak; p. 3 excludes the GPU mode with inflated accounting; p. 4 displays a large 2018 exception hidden by a simple low-memory headline; p. 5 refuses to infer bandwidth from whole-run byte totals and labels the checkpoint/failure connection as a hypothesis.

## Research question, design, and context

The study characterizes CPU, host memory, GPU and I/O use from every Titan job recorded in RUR between April 2015 and July 2019. Titan is a Cray XK7 with 18,688 nodes; each has a 16-core AMD Interlagos CPU, 32 GiB host memory, one NVIDIA K20X GPU with 6 GiB memory, and Gemini interconnect. The launch records contain ALPS parameters; batch-scheduler/version details are not supplied.

RUR collects state through site-selected pre- and post-job plugins, including failed runs. A zero ALPS exit status defines successful completion. The analysis aggregates by calendar year and job-size bin and identifies applications using binary names/working directories. It is observational, with no resource-request intervention, randomized baseline, independent repeated-run experiment or confidence intervals. The authors describe the analysis as preliminary rather than exhaustive.

Memory is an estimated maximum resident size, not explicit requested memory and not necessarily the true within-run peak. GPU use is accounting time, complicated by multiple-rank contexts and MPS. The authors focus on exclusive mode because only 0.36% of GPU-enabled jobs use the special default-mode flags; this filtering matters to interpretation. Raw trace artifacts and analysis code are not linked in this edition. There is no learned model or training budget.

## Extracted evidence

**Synthesis use.** Retain as historical resource-use context and diagnostic safeguards, especially the 2018 memory exception, imperfect peaks, GPU accounting modes and resilience-driven spare nodes. Job counts, resource-time and exit failures are different units. These observations establish neither wasteful requests nor savings from changing them. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Locator | Source-supported finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Job counts and resource-weighted activity answer different questions | III.A, p. 2, Fig. 1 | About 60% of recorded jobs use one node, while jobs of at least 2,048 nodes account for more than 54% of CPU hours across the observed period. | Leadership-computing policy shapes the workload; small jobs include development/testing. Not an inefficiency measure. | Measurement | Capacity and scaling | Method; Qualification: job-count and resource-weighted activity have distinct denominators |
| Low memory readings require exceptions and metric checks | III.A, pp. 2-4, Fig. 3 | Annual 95th-percentile `max_rss` values are 3,559, 4,114, 2,014, 13,081 and 3,266 MiB for 2015-2019. | 2018 is a material exception. The metric can miss the true peak; denominator is jobs, not memory-time or user requests. | Measurement with stated limitation | Capacity and scaling | Support; Qualification: observed memory distribution retains the annual exception and uncertain peaks |
| Hardware reliability changes user resource choices | II, p. 2; III.B, p. 4 | During GPU reliability problems, users ran smaller jobs; some allocated one or two spare nodes and enabled launcher retry. Authors also cite user discussions/help tickets. | Qualitative behavior evidence without participant counts or controlled causal estimate. Spare capacity can be intentional resilience. | Operational observation / author explanation | Capacity and scaling; Steps and lifecycle | Qualification: spare resources and launcher retry can deliberately support resilience |
| Exit failures are not a script-misconfiguration label | II, p. 2, Table I | Annual nonzero-exit fractions are reported as decreasing from 19% to 6%; manufacturing-related GPU faults are discussed as a major contextual event. | End years cover partial years. Exit codes alone do not identify user errors or their causes. | Measurement / diagnostic qualification | Steps and lifecycle | Method; Qualification: nonzero exits do not label script misconfiguration or identify failure cause |
| GPU participation varies strongly with job size | III.B, pp. 3-4, Table IV | The paper reports roughly one fifth of all jobs GPU-enabled, but much higher fractions among large jobs. | GPU accounting modes and system migration affect comparisons; a global participation percentage cannot classify a particular allocation as wasteful. | Measurement | Capacity and scaling | Support; Qualification: size-dependent GPU participation does not classify individual allocations as wasteful |
| Whole-run I/O totals cannot diagnose transient bottlenecks | III.C, p. 5 | Byte totals hide bursty behavior, so the authors decline to derive bandwidth from them. | Read totals include executable/shared-library loading; observed changes are not proof of inefficient user I/O. | Author limitation | Storage and staging | Method; Qualification: whole-run byte totals cannot identify transient I/O bottlenecks |

## Appraisal

| Domain | Judgment and supporting reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Broad operational coverage at one distinctive leadership facility; partial first/last years and an evolving machine/user population. | Strong site history, limited cross-site prevalence transfer. |
| Measurement/comparison | Metrics and key accounting defects are disclosed; true memory peaks may be missed and GPU modes complicate use-time. | Never recommend shrinking memory directly from these aggregate measurements. |
| Dependence/uncertainty | Many repeated runs from few applications; hardware-failure episodes and migration co-occur with changes. No inferential uncertainty. | Retain observations and explanations separately. |
| Transparency/reproducibility | Five annual count tables and metric definitions are useful; no released trace/code. The claim “44 months out of 61” on p. 5 is inconsistent with the stated April 2015-July 2019 coverage. | Do not reuse that monthly denominator without correction; avoid the abstract's uniform low-memory shorthand. |
| Context/transferability | Spare nodes and smaller jobs can be responses to faulty hardware, not mistaken specifications. | A Slurm study needs failure provenance, site context and intended retry behavior. |

## Implication for the Slurm review

- Contribution: measurement design and false-positive conditions for resource-use diagnostics, particularly true-peak validation, job-count versus resource-time denominators, and resilience-driven spare resources.
- Does not establish: explicit memory over-request rates, avoidable idle capacity, script-error rates, or savings after changing a request.
- Required information: **runtime accounting + metric semantics + site reliability/policy + workload intent**.
- Qualifications to preserve: 2018 memory exception; estimated peaks; GPU accounting mode; repeated applications; first/last partial years.
- Follow-up references, not read here: Rogers (CUG 2014), GPU usage measurement; Tiwari et al. (SC 2015), Titan GPU reliability; Zivanovic et al. (TACO 2017), *Main memory in HPC: Do we need more or could we live with less?*
- Decision: **include as supporting evidence, one full-read paper**. Human validation and parent claim review remain pending.
