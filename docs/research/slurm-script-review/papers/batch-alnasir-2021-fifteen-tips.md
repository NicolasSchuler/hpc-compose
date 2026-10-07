# Fifteen quick tips for success with HPC, i.e., responsibly BASHing that Linux cluster

## Identity and relevance

- Jamie J. Alnasir, 2021; *PLOS Computational Biology* 17(8), e1009207, Education article, published 5 August 2021.
- [DOI 10.1371/journal.pcbi.1009207](https://doi.org/10.1371/journal.pcbi.1009207); [publisher PDF](https://journals.plos.org/ploscompbiol/article/file?id=10.1371/journal.pcbi.1009207&type=printable).
- Publisher edition retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/alnasir-2021-fifteen-tips.pdf`.
- Reader: review_batch_configuration (AI), batch-job configuration lane.
- **Direct prescription evidence:** resource requests, application parallelism, queue selection, environment setup and script-level monitoring. This is educational guidance, not a measured configuration study.
- The earlier arXiv `2101.06737` titled *Ten Simple Rules for Success with HPC* belongs to the same work; the expanded published article is counted once.

## Full-reading receipt

- Read all **9 pages** consecutively as **1–3, 4–6, 7–9**, without truncated output: introduction, all fifteen tips, both figures and all eighteen references. No appendix or separate supplement is specified.
- Rendered pp.3–4 to inspect the system diagram and parallelism schematic. Extraction contains hidden editorial query strings; these are not substantive article claims. The visible figures/text resolve their context.
- Specific observations: Tip 1's email incident concerns an LSF default, not Slurm (p.1); Tip 11 distinguishes user-selected from automatically chosen queues and discusses parent-job duration (p.6); Tip 12 warns that packaged MPI libraries may conflict with the site environment (p.7).
- External manuals, linked workflow/container papers and software were not separately read or tested for this record. Main-paper coverage is complete; current correctness of every historical recommendation is not verified.
- Human validation: **pending; this record was produced by an AI reader**.

## Research question, design, and context

The article organizes practical advice for researchers moving from a workstation to a shared HPC system. It spans LSF, Slurm, PBS/Torque, SGE, LoadLeveler and YARN, using computational-biology examples. Its evidence consists of author experience, explanatory examples and references to tools/documentation. There is no systematic user sample, script corpus, intervention, comparator or measured outcome dataset. The opening incident reports roughly 14,000 completion emails reaching a support lead because the author's LSF job submissions retained a site-specific email default; this is one retrospective anecdote, without an observation protocol or exposed logs.

Advice extends from shell literacy and login-node etiquette through storage, transfers, allocation charging, parallelism, resource diagnostics, queue selection, dependencies and environment management. Slurm version, site-specific policy values, representative workload sizes, repetitions and uncertainty are not reported. No runnable research artifact accompanies the article. Its value is a scholarly source of **candidate practices and explanations**, requiring corroboration before operationalizing general detectors.

## Extracted evidence

**Synthesis use.** This educational article contributes conditional advice about parallelism, node roles, time/queue choices, compatible environments and storage, plus methods for locating bottlenecks. Its single default-handling anecdote and broad cross-scheduler wording do not establish prevalence, measured gains or portable Slurm rules. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Submission defaults matter | Tip 1, p.1 | An LSF email default produced an unexpectedly large notification volume; overriding output handling avoided that behavior in the described setting. | One anecdote; the author explicitly says this default is not common. Do not translate the LSF option into a Slurm rule. | Anecdote/prescription | Effective submission semantics (valid resolution context) | Support; Advice; Qualification — an unexpected effect of a valid site default is a single non-Slurm anecdote |
| Respect node roles | Tip 3, p.2; Fig.1, p.3 | Intensive work should use scheduled compute resources rather than login nodes; interactive allocations are offered as an alternative. | Exact permitted login-node tasks depend on local policy. | Prescription | Preparation and runtime environment (preparation location and repetition) | Advice; Qualification — intensive work placement depends on local access-node policy |
| Match application parallelism to resources | Tip 9, pp.4–5; Fig.2 | The article recommends setting application parallelism according to the allocation and machine architecture. | Application/version examples are illustrative; no universal thread count or observed mismatch rate is supplied. | Prescription | Effective concurrency | Advice; Qualification — allocation-aware parallelism guidance without a universal count or measured mismatch rate |
| Measure the appropriate unit | Tip 10, pp.5–6 | Scheduler reports describe the whole job; command timing/profiling and workflow-step reporting can help localize bottlenecks. | perf access may require privileges. Low CPU use alone does not identify a cause or prove a bad script. | Prescription and explanation | Capacity and scaling | Method; Advice; Qualification — diagnostic granularity helps localize bottlenecks without proving waste from low use |
| Queue and parent-job duration are configuration concerns | Tip 11, p.6 | Site queues differ in resources/limits; a workflow's parent may need longer duration than individual child jobs. | Some systems choose the queue automatically. The article's categorical termination wording is too broad to serve as a universal Slurm behavior claim. | Prescription | Time requests; Steps and lifecycle; Effective submission semantics (valid resolution context) | Advice; Qualification — workflow duration and queue rules are conditional, with automatic routing possible |
| Pin environments with site compatibility | Tip 12, pp.6–7 | Versioned Conda environments can support reproducibility, but bundled libraries, particularly MPI, can conflict with site software. | Site documentation and supported module setup are explicitly recommended. Benefits are not measured. | Prescription/qualification | Preparation and runtime environment (runtime compatibility) | Advice; Qualification — versioned environments still require site-compatible libraries |
| Storage and container choice interact | Tips 5 and 13, pp.3, 7–8 | The article proposes single-file container images for workloads involving many small files and discusses scheduler integration. | No performance benchmark is supplied; historical Docker/Singularity descriptions require version-specific verification. | Explanation/prescription | Storage and staging | Advice; Qualification — a packaging recommendation without measured performance or current-version validation |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Relevant advice, no systematic empirical sampling. | Catalogue candidate practices; cannot estimate frequencies or effects. |
| Measurement and comparison | No evaluated checker, measured intervention or controlled comparison. | No claims of accuracy, speedup or waste reduction. |
| Dependence and uncertainty | The lone numerical incident is an author anecdote; uncertainty is unreported. | Do not aggregate it as a defect count. |
| Transparency and reproducibility | Recommendations have references, but no logs/corpus or executable evaluation. | Traceable recommendations, not reproducible outcome evidence. |
| Context and transferability | Multiple schedulers are grouped; site policies and historical software behavior differ. | Verify individual claims against contemporary site/scheduler sources before designing rules. |

## Implication for the Slurm review

- Supports catalog entries about request/parallelism consistency, queue limits, parent/child duration, environment compatibility, default handling and choosing the right diagnostic granularity.
- Does not establish measured prevalence or prove the article's blanket claims about charging, termination, filenames or container performance. In particular, avoiding Unicode is advice here, not evidence that Unicode paths are intrinsically defective.
- Information requirements: script text for candidate indicators, resolved data flow for parent/child behavior, site policy for queue/charging/node roles, and runtime/workload evidence for bottlenecks and adequacy.
- Preserve alternatives: queue choice may be automatic; application behavior is version-specific; container or package-manager use may require site approval/configuration. Figures are conceptual, not measurements.
- Follow-up references: Singularity (Kurtzer et al., 2017) and original Nextflow paper for environment/runtime mechanisms; linked scheduler manuals for concrete semantics. They are discovery pointers only here.
- Include as **Direct prescription evidence**, separated from empirical studies. Human validation and rule-level corroboration remain pending.
