# Shipwright: A Human-in-the-Loop System for Dockerfile Repair

## Identity and relevance

- Authors, year, venue/publication status: Jordan Henkel, Denini Silva, Leopoldo Teixeira, Marcelo d’Amorim, Thomas Reps; ICSE 2021.
- DOI/arXiv and primary source URL: [10.1109/ICSE43902.2021.00106](https://doi.org/10.1109/ICSE43902.2021.00106); [author manuscript](https://pages.cs.wisc.edu/~jjhenkel/papers/icse21-shipwright.pdf); arXiv:2103.02591 is an alternate report location.
- Exact edition, retrieval date, local source path: 13-page Wisconsin author PDF, retrieved 2026-10-03, `/private/tmp/icpe-slr-corpus/methods/shipwright.pdf`. This receipt applies to that file, not an assumed arXiv version.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Executed configuration failures, repair confirmation, and developer feedback inform validation of job-script warnings. Learned log embeddings are not the reason for inclusion.
- Related reports/shared dataset or study family: extends Binnacle collection tools with June 2020 repositories; not an independent replication of the Binnacle corpus.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 13 pages, sequentially 1–4, 5–8, 9–10, 11–13. An oversized 9–13 output was not counted; those pages were reread in the stated untruncated chunks.
- Main sections, appendices, references, tables and figures covered: motivation, system, study setup, all four research questions, threats, related work, conclusion, acknowledgments, all 45 references; Figures 1–5 and Tables I–III. No appendix.
- Visual inspection performed and extraction gaps resolved: pp. 9–10 rendered and checked, including repair/suggestion/unknown legend, Table III coverage, and repair-confirmation/PR denominators. No exact value inferred solely from an uninspected plot.
- Supplementary material read; unavailable/unread items and their consequence: [code/data and PR tracker](https://github.com/STAR-RG/shipwright) identified but not inspected or executed. Current PR outcomes are not substituted for the paper’s observation date.
- Full/partial status and reason: **full_read** of complete author paper.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

Shipwright asks whether build logs and existing community knowledge can support repairs of broken Dockerfiles. Collection refreshes Binnacle’s GitHub search in June 2020, keeps repositories with at least ten stars, and restricts to one Dockerfile at the repository root. This yields 32,466 candidates; a reported random subset of 20,526 is built within cloned repository contexts because the multiweek execution budget prevents completing the set (§IV–V, pp. 5–8). A 32-core CentOS machine runs Docker builds with a 30-minute timeout. Of these attempts, 5,405 explicitly fail, 393 time out, and 3,514 have undetermined status associated with daemon/contention problems. Counting unresolved outcomes as nonfailures makes 26.3% a lower bound within attempted builds, not an estimate for all container deployments.

Failed logs are embedded and clustered. Humans inspect representative clusters and search results, then write 13 repair patterns and 50 suggestion patterns (§III–IV, pp. 3–7). A repair pairs a precondition on file/log contents with a transformation; successful rebuilding establishes plausibility. Suggestions can be broad guidance rather than an edit. The selected 144 clusters contain 1,814 files. The same corpus helps develop and evaluate patterns, so within-cluster coverage is not a held-out generalization estimate. Additional evaluations compare later developer fixes and solicit PR responses. Baselines Hadolint and Binnacle count potentially build-breaking warning categories generously, without proving that each warning caused the observed failure. No application-equivalence or performance benchmark validates repairs, and repeat-build variability/confidence intervals are not reported.

## Extracted evidence

**Synthesis use.** Use executed-failure cohorts, unresolved outcomes, repair-versus-suggestion distinctions and maintainer feedback as validation methods. External dependency and version failures provide a runtime-compatibility analogy, with intent-dependent repairs; they establish no Slurm failure rate, resource saving or application equivalence. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Classify unresolved executions separately | §V-A, p. 8 | Explicit build failure affects 5,405/20,526 attempts; timeout and undetermined outcomes are separate. | Infrastructure errors and bounded timeouts prevent a complete success/failure oracle. | Execution measurement | Not assigned | Method; Qualification: retain timeout and infrastructure-uncertain outcomes separately |
| Separate repairs from suggestions | §V-C, p. 9, Fig. 5 | In 1,814 clustered failures, repairs cover 20.34%; suggestions apply to an additional 69.63%. | Suggestions do not establish successful repair; cluster selection and pattern development use the same source population. | Tool-output measurement | Not assigned | Method; Qualification: suggestions and development-set coverage are not verified repairs |
| Preserve history-based validation denominators | §V-D1, p. 10 | Of 161 changed files among the 1,814, only 102 now build; 23 generated repairs are identical to developer patches and 77 suggestions match their direction. | The 98.04% combined coverage is 100/102 selected repaired cases, not exact-repair success on all failures. | Retrospective observation | Not assigned | Method; Qualification: historical validation uses a selected repaired-case denominator |
| Maintainers can reject a plausible alternative | §V-D2, p. 10 | Of 45 PRs, 19 are accepted, four rejected, and 22 unreviewed. Three rejections share an organization/problem; a maintainer prefers a newer Ruby image, prompting an additional pattern. | Acceptance is a usefulness proxy; pending outcomes and organizational dependence matter. | Developer feedback | Not assigned | Method; Qualification: acceptance is selective, clustered and intent-dependent |
| External context creates failures beyond syntax | §III, pp. 2–4, Table I | Repairs include base-image changes, unavailable packages, version alignment and locale configuration. | A syntactically valid file may become broken without its own source changing; the preferred correction depends on intent. | Observed mechanisms | Preparation and runtime environment (runtime compatibility) | Method; Qualification: external Docker dependencies and versions can invalidate unchanged source |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concern: popular public repositories, root-only Dockerfiles, incomplete build campaign and locally reconstructed context (§VI, p. 10). | Do not generalize the observed failure fraction to production or Slurm. |
| Measurement and comparison | Rebuilding is a concrete oracle for build completion, but not behavioral correctness. Baseline warning-category coverage is a weak proxy for identifying actual causes. | Distinguish detection, repair, intent preservation and performance improvement. |
| Dependence and uncertainty | Pattern-development/evaluation overlap; related clusters and organization-level PR dependence; no uncertainty intervals reported. | Do not treat files, suggestions or PRs as independent replications. |
| Transparency and reproducibility | Pipeline, exclusions, patterns and artifact URL are given. Main text alternates 5,405 and 5,400 failures (p. 9 uses 3,586 + 1,814). | Preserve cohort inconsistency; artifact reconciliation is needed before recomputing totals. |
| Context and transferability | Strong analog for missing modules/packages, changed environment and execution-backed validation. Container build completion differs from a successful scientific job. | Slurm validation must include site state, application outcomes and allocated resources. |

## Implication for the Slurm review

- Supported contribution: retain unresolved executions; distinguish static warnings, concrete failures, plausible repairs and accepted changes; validate historical fixes without calling generic advice an automated repair.
- What this paper does not establish: Slurm prevalence, scheduler resource waste, application equivalence, or performance savings from configuration repairs.
- Tentative information requirement: **script text, external environment/site configuration, workload intent and runtime logs**.
- Conflicting or qualifying evidence: 23/102 identical repairs is about 22.55%, whereas the abstract states 22.77%; use the explicit counts. The 5,400/5,405 discrepancy remains unresolved. Here Binnacle is explicitly a static checker (§VII, p. 11), reinforcing the need to qualify DRIVE’s statement about absent Binnacle detection.
- Relevant follow-up references: *An Empirical Study of Build Failures in the Docker Context*; *RUDSEA: Recommending Updates of Dockerfiles via Software Environment Analysis*. Discovery candidates only.
- Final inclusion decision and remaining checks: include for failure/repair validation methods; artifact reconciliation, application-intent validation and human review remain pending.
