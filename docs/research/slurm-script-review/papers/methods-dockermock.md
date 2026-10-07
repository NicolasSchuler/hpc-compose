# DockerMock: Pre-Build Detection of Dockerfile Faults through Mocking Instruction Execution

## Identity and relevance

- Authors, year, venue/publication status: Mingjie Li, Xiaoying Bai, Minghua Ma, and Dan Pei; 2021 preprint. This record does not assume a subsequently published edition.
- DOI/arXiv and primary source URL: [arXiv:2104.05490v1](https://arxiv.org/abs/2104.05490v1).
- Exact edition, retrieval date, local source path: v1, 12 April 2021, 12 pages; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/dockermock.pdf`.
- Reader and lane: `/root/review_configuration_methods`, AI reader; transferable configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Approximate execution, explicit unknown state, external context, and execution-backed fault oracles inform pre-submission Slurm checking.
- Related reports/shared dataset or study family: uses the collection approach of Cito et al., but constructs separate GitHub and student datasets. DockerMock's two populations have different selection and evaluation procedures.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 12 PDF pages, sequentially 1–4, 5–8, 9–12, untruncated.
- Main sections, appendices, references, tables and figures covered: introduction, taxonomy/data collection, approach, implementation, experiment including discussion/threats, related work, conclusion, all 28 references, Tables I–VI and Figures 1–10. No appendix appears.
- Visual inspection performed and extraction gaps resolved: rendered pp. 9–10 checked, including Table IV's distinct timing denominators, Tables V–VI's ablation counts, and Figure 10's timed regions.
- Supplementary material read; unavailable/unread items and their consequence: Figshare dataset/code links in references 13–14 identified but not inspected or executed. Main text complete; reproduced correctness and timings remain unverified.
- Full/partial status and reason: **full_read**, including references and relevant visuals.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The paper asks which Dockerfile faults block builds and whether mocked execution can expose them before a real build. The GitHub pipeline queries 73,709 repositories in February 2020, filters by repository update activity, samples 500, and ultimately labels 106 faults in the selected recently changed Dockerfiles; 53 are Dockerfile faults from 41 projects (§II-B, pp. 3–4). The narrower evaluation population is not the same as all 488 attempted repositories or the 294 repositories with recent commits. A 2019 software-engineering course contributes 130 Dockerfile faults across 105 commits from 26 repositories. Repeated historical faults can occur. Researchers repeatedly build, repair, and manually classify faults; repairs depend partly on inferred developer intent.

DockerMock parses embedded POSIX shell using Morbig and maintains variables, filesystem trees, and executable availability. Each mock checks a command's prerequisites and updates state. Unknown commands, unsupported shell constructs, and uncertain base-image contents make parts of the state “fuzzy”; diagnostics derived from uncertain execution are suppressed (§III–IV, pp. 4–7). A heuristic assumes uncertain context is real to avoid losing all later information. Prior context supplies environment variables and executable names extracted from base images. The modeled shell is limited mainly to simple commands and subshells; ownership, general functions, compound commands, and asynchronous semantics are incomplete.

Baselines are Hadolint and BuildKit, with instruction execution omitted when treating BuildKit as a pre-build detector. Prospective repair experiments cover 34 fully repairable GitHub Dockerfiles, three repetitions each with and without layer cache. Timing excludes repair effort and presumes identical fixes. Student evaluation is retrospective: saved time is inferred from recorded failed builds whose first fault the tool detects. Linux x86-64 builds are reported; exact benchmark hardware and tool versions are not adequately specified. Warning precision, fault recall, build count, and time saved use different units (§V, pp. 7–10).

## Extracted evidence

**Synthesis use.** Retain cross-command state, explicit unknowns, execution-backed fault oracles and the distinction between measured and counterfactual savings as transferable methods. These Docker build faults do not directly instantiate a Slurm performance family or demonstrate correct simulation of general shell behavior. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Model context across commands | §III-A, p. 4; Figure 7, p. 6 | Copying a file to a path then treating that path as a directory is invalid although the two instructions separately look permissible. | Requires workspace/filesystem state, not only lexical matching. | Worked method example | Not assigned | Method: track filesystem state across commands |
| Report unknown analysis state | §III-C–IV-B, pp. 5–7 | Fuzzy state suppresses warnings; the heuristic preserves some relative-path relationships but can mis-handle absolute versus relative references. | This is an approximation with acknowledged false-positive cases, not sound execution semantics. | Method and author limitation | Not assigned | Method; Qualification: unknown-state approximation has acknowledged errors |
| Evaluate actual fault detection separately from smells | Tables IV–VI, pp. 9–10 | DockerMock detects 37/53 GitHub and 86/130 student faults, with precision 92.5% and 98.9%, respectively. | Reasonable Hadolint suggestions unrelated to a build-blocking fault count as false positives; these figures cannot rank general smell-detector quality. | Measurement | Not assigned | Method; Qualification: evaluate against the declared build-fault oracle |
| Context has uneven benefit | Tables V–VI, p. 10 | Removing the heuristic reduces student detections from 86 to 70; removing prior context reduces them to 81. GitHub detections fall from 37 to 36 for either ablation. | Dependence on command coverage and fault mix is substantial; no Slurm ablation. | Measurement | Not assigned | Method; Qualification: context benefit depends on coverage and fault mix |
| Distinguish measured from modeled savings | §V-D, p. 9, Table IV | GitHub experiments report 47 builds versus 74 for BuildKit, and 8.7%/10.1% time saved with/without cache. Student analysis estimates 63.6% of recorded failed-build time avoidable. | GitHub uses 34 repairable files and known fixes; student result is counterfactual, not an intervention or developer-time measurement. | Measurement and modeled estimate | Not assigned | Method; Qualification: separate measured repair experiments from modeled savings |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concern: root Dockerfiles, activity filters, repairability, and one student course limit representativeness (§V-F, p. 10). | Use the fault mechanisms and study design, not prevalence estimates for HPC. |
| Measurement and comparison | Supported distinction between observed build failure and textual smell; concern that baseline precision penalizes useful non-fault advice and timing assumes known fixes. | Match the oracle to each tool's declared task; avoid equating fewer warnings with better configuration analysis. |
| Dependence and uncertainty | Concern: multiple versions per student repository and repeated faults; three GitHub timing repetitions but no main-result intervals. | Preserve population-specific results and separate retrospective estimates. |
| Transparency and reproducibility | Concrete mock inventory, taxonomy, workflows, and artifact links; manual annotation agreement and exact evaluation versions not reported. | Reimplementation is plausible; independent reproduction and oracle audit remain needed. |
| Context and transferability | Strong method analogy: Slurm scripts also depend on files, variables, commands, and execution order. Docker image initialization differs from cluster/site environments. | Track unknown information explicitly and obtain site/workload context before declaring a fault. |

## Implication for the Slurm review

- Supported contribution: classify findings by required state; pair static checks with an execution-backed oracle; separate definite contradictions, uncertain findings, and coverage gaps. Include filesystem and command-state dependencies in detectability analysis.
- What this paper does not establish: Slurm fault frequencies, batch-job runtime savings, developer productivity, or correctness of arbitrary shell simulation.
- Tentative information requirement: **script text, resolved data flow, workspace/site configuration, and runtime evidence**; intended repairs additionally require workload intent.
- Conflicting or qualifying evidence: highly different GitHub measured and student estimated savings are not interchangeable. The paper's headline average recall averages population percentages; retain the two denominators instead. Build counts include the build process as reported, so do not relabel all avoided builds as failed builds without further accounting.
- Relevant follow-up references: *Rehearsal: A Configuration Verification Tool for Puppet*; *Morbig: A Static Parser for POSIX Shell*; *RUDSEA*; *An Empirical Study of Build Failures in the Docker Context*. Discovery only.
- Final inclusion decision and remaining checks: include for context modeling and validation design. Artifacts, independent fault labeling, and human validation remain pending.
