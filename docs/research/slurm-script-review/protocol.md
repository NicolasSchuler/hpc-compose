# Slurm job-script evidence review: execution protocol

Prepared 2026-10-03 from the [SLR game plan](../../plans/icpe-2027-slr-game-plan.md). Status: AI reading and synthesis, including the later [remaining-candidate continuation](continuation/README.md), with the five-paper pilot documented in [pilot-checks.md](pilot-checks.md). The user authorized a review by multiple AI subagents and requested an attempt to fully read at least 100 relevant papers, then asked to continue the ICPE SLR. This document records the procedure actually used; it is not a preregistration. Human validation remains pending; [the handoff](human-validation.md) specifies the checks needed next.

## Questions and evidence boundaries

1. Which user-controlled batch-job practices are documented as performance, efficiency, resource-use, or execution problems, and in which conditions?
2. Which existing research catalogs or detects such practices, and what has actually been evaluated?
3. What measured consequences or context-specific mechanisms support the proposed catalog?
4. Which findings can transfer to a later Slurm detector and empirical study, with what limitations?

The center-documentation synthesis and scholarly synthesis are linked but counted separately. A document's warning is not a measured effect; public scripts are not executed-job prevalence. No corpus mining, cluster experiments, or third-party contact is part of this run.

## Eligibility and relevance

Include scholarly articles, conference/workshop papers, substantive technical reports and preprints that contribute concrete evidence or methods to at least one question. Record publication status and exact edition. No lower year limit is imposed. Search cutoff is the execution date of each logged search. Full reading is in English; other-language-only material is logged as an access/language limitation.

Every retained paper receives exactly one primary relevance class:

- **Direct:** batch-job scripts, submission/resource specification, Slurm or other batch-runtime configuration, or detection/measurement of their problems.
- **Supporting HPC evidence:** resource request versus use, execution failures, placement/binding/threading, or workflow/pilot execution where findings inform user-controlled job configuration. State the exact connection.
- **Transferable analysis method:** empirical analysis or detection of shell, workflow, container-build, or infrastructure-configuration problems with an explicit methodological transfer to script analysis. This is not evidence that the same problem occurs in Slurm.

Exclude generic scheduler-policy optimization, application algorithms, AI methodology, or broad performance work with no defensible job-configuration or method-transfer connection. Do not broaden these criteria merely to meet a numerical target. The methodology references used to write the game plan do not count toward the 100 domain-paper target. Count one paper once across versions and lanes; record common underlying studies/data separately.

Apply relevance independently of the order in which candidates were queued. A distinct companion report can qualify through a substantive methodological contribution even when it reuses an experiment or dataset; label that dependence instead of requiring another independent empirical study. Conversely, a new title or tool demonstration alone does not establish substantive relevance. Separate an ineligible report, another version of the same report, and an eligible candidate deferred for effort or access. Deferred eligible work stays candidate/partial/unavailable as appropriate, rather than becoming an exclusion for lack of novelty relative to the queue. Preserve the original screening reason when reassessing a disposition.

Official center guidance belongs in a separate document register. Include relevant performance prescriptions as well as explicit warnings, retaining their original strength. Pure administrative instructions and generic examples are not automatically performance claims. Runtime-dependent problems remain eligible and must not be forced into static rules.

The complementary center frame and bounded search are defined in [centers/method.md](centers/method.md). Inaccessible relevant papers retain their exact identity and access attempts for a separate list the user can obtain; they are not silently excluded or counted as read. A full author manuscript with an inaccessible publisher edition is distinguished from an unavailable main text.

## Search design

Use logged web searches of primary publisher, proceedings, institutional, author and preprint sources; follow references and citations of eligible sources. Search families combine:

- Slurm identifiers: Slurm, sbatch, srun.
- Environment: HPC, high performance computing, supercomputing, batch computing.
- Artifact: job script, batch script, submission script, job configuration, launch configuration, job step, resource request, resource specification.
- Practice/consequence: misconfiguration, misuse, anti-pattern, smell, inefficiency, performance, utilization/utilisation, overhead, resource waste, failure.
- Method: catalog/catalogue, taxonomy, static analysis, validation, checker, diagnosis, measurement, profiling, monitoring.

Run broad queries without an adverse-practice term as well as targeted probes. Each lane records exact queries, engine/interface, execution date, results actually inspected, candidate identifiers, citation seeds and access attempts. Do not report searches of subscription databases as executed merely because a web search discovered their pages. Search-engine hit estimates are not screened-record counts.

The initial target was at least 100 distinct, relevant, completely read papers, with relevance-class totals reported. It was an effort target, not a claim of saturation. The executed discovery pass used the logged lane queries and selected citation follow-ups, followed by recovery and completion of registered candidates. No finite source/query list, inspected-result depth or citation-round stopping boundary was fixed and completed. Outstanding citations, truncated discovery output, access failures and unsearched sources limit coverage. Finding 100 or completing the register does not establish exhaustiveness.

The current package therefore remains a **bounded evidence review**. The category-coding corrections do not convert its earlier search into a reproducible systematic search. Before presenting a later search update as systematic, define its sources and query syntax, inspected-result depth, seed-selection and citation-follow-up rules, eligibility procedure and stopping boundary; retain all inspected results and dispositions, and check completion independently of the number included. Such a confirmatory update has not been executed here. Human checking of retained sources cannot resolve omissions from discovery.

## Reading and templates

Read the complete supplied paper in sequential, untruncated chunks, including appendices and reference entries. Inspect figures and tables visually whenever extraction omits them or loses necessary structure. Downloading/extracting text or consulting an abstract does not count as reading. Record exact coverage, meaningful section/page observations, unresolved supplements, and access substitutions.

One Markdown record per paper uses `paper-template.md`. One line per search event uses the schema below; each lane owns its own files. Store downloaded sources in `/private/tmp/icpe-slr-corpus/<lane>/`, preserving URLs and exact editions in durable records. These temporary copies are not claimed to be an archival deposit.

```json
{"date":"YYYY-MM-DD","query":"exact executed query or citation action","source":"engine/interface or seed","inspected":["candidate identifiers/URLs"],"new_candidates":["identifiers"],"notes":"bounds, failures, amendments"}
```

Each lane also maintains a JSON index with one object per candidate. Required fields: `id`, `title`, `authors`, `year`, `doi_or_arxiv`, `url`, `status` (candidate/excluded/unavailable/partial/full_read/transferred), `relevance_class`, `relevance_reason`, `record_path`, `page_count`, `reader`, `key_finding`, `limitation`, `exclusion_or_access_reason`. The transferred status is an ownership alias, not a second paper or an eligibility exclusion; only its receiving record enters scientific counts. Unknown values are null or explicitly unknown, never fabricated.

Execution deviation: some lanes use different but readable JSONL fields for query, retrieval and screening events. The package preserves these original event logs; JSON validity does not imply strict conformity to the illustrative search schema above. The aggregate corpus normalizes extraction paths, while lane registers retain their original path conventions.

## People, AI roles, and amendment from the game plan

This run uses AI readers and a parent AI synthesis/checking role. **No independent human reviewer has been assigned or has completed validation.** The user's explicit request authorizes AI execution, but does not turn AI agreement into human agreement. The game plan's human eligibility, claim-verification, and completeness checks remain pending. Every record must say so.

Readers extract source-linked evidence, not just bibliographic summaries. The parent checks the pilot records, reconciles identities and overlapping evidence, reviews key passages and consequential interpretations, and synthesizes a conditional catalog. These are AI quality checks, not replacements for the unperformed human-validation requirement. No general AI accuracy or time-saving claim will be made.

## Work allocation and pilot

| Lane | Ownership | Initial paper target |
| --- | --- | ---: |
| Batch-job configuration | Direct Slurm/batch scripts, resource specification, job errors, script tools | 20 |
| Resource use and waste | Empirical job utilization, resource-request accuracy, job failure and diagnostic evidence | 20 |
| Placement and threading | Process/thread/GPU affinity, oversubscription, locality, launch topology | 20 |
| Workflow execution | Pilot jobs, multi-step execution and workflow runtimes with measured configuration/resource consequences | 20 |
| Configuration analysis | Shell/workflow/IaC/container-configuration smells and transferable detection/evaluation methods | 20 |
| Parent walltime supplement | User time requests, estimation consequences and runtime evidence; avoids generic scheduling-only papers | Up to 10 additional |

Each lane first reads one eligible pilot paper and fills the full template. The parent checks coverage, evidence locators, eligibility, and missing fields before releasing the main batch. If a lane cannot identify enough genuinely relevant papers, report the shortfall; redistribute effort within the declared scope rather than padding the corpus. A record may be reassigned to one owner to prevent duplicate counting.

## Synthesis and closeout

Separate measured results, author explanations, source recommendations, and our inference. Keep workload, hardware, scheduler/version, site defaults, effect denominators, uncertainty and exceptions attached to claims. Source appraisal uses reasoned domain concerns, not a numeric quality score.

Group evidence by practices and information needed to detect them. Retain conflicting results, safe cases, and findings that require runtime or site information. Report paper, report-family, center, document and warning counts separately. Reconcile full reads, partial reads, exclusions, access failures and duplicates from indexes. Produce a corpus overview, individual completed records, search logs, evidence catalog, and review report with limitations and next empirical questions.

Record family assignments and synthesis roles for every extracted proposition using the [coding guide](catalog.md#passage-assignments-and-synthesis-roles). Each included source has a synthesis-use statement, including method-only and background contributions. The center matrix is derived from document-specific Advice assignments; a background or qualification label alone cannot generate a positive cell. Structural coverage of these rows is distinct from the human full-source omission check.

## Amendment log

| Date/stage | Decision | Reason and consequence |
| --- | --- | --- |
| 2026-10-03, before pilot | Execute with AI subagents; human validation pending | Explicit user request. Results are an AI-executed evidence review, not a human-validated publication-ready SLR. |
| 2026-10-03, before pilot | Separate direct, supporting HPC, and transferable-method relevance | Allows the requested broad paper review while keeping direct Slurm evidence distinguishable and preventing inflated claims. |
| 2026-10-03, pilot | Use 14 named center-documentation producers | A bounded complementary stream prioritizes the explicit 100-paper request. The earlier 30–50 suggestion was not a methodological threshold; selection exposure and geographic limits are disclosed in the center method. |
| 2026-10-03, pilot check | Release each scholarly lane after its complete pilot record and parent source check | All five examples preserve source conditions and reporting inconsistencies. This checks record usability and selected claims, not extraction recall; independent human checks and an omission challenge remain unperformed. |
| 2026-10-03, main extraction | Preserve an access-request list | The user offered to obtain special/inaccessible papers and requested URLs/DOIs afterward. Main-text gaps and optional edition/artifact checks are separate. |
| 2026-10-03, main extraction | Parent takes a supplementary walltime batch after completing center reading | Independent capacity within the existing resource-request scope. Five unread candidates transfer from the resource lane; transfer is an ownership change, not an eligibility exclusion. |
| 2026-10-03, synthesis | Calibrate contribution assessment to software engineering and ICPE empirical work | The user clarified that radical novelty is unnecessary. Existing tools inform comparison and replication; credible new empirical insight, systematic evidence or an evaluated improvement can justify the contribution. No first-ever mechanism or absence-of-prior-art gate is imposed. |
| 2026-10-03, closeout | Finish with 106 full papers: 19 batch, 20 each in four other lanes, seven parent walltime papers | The batch thesis remains explicitly partial rather than being counted to reach a lane quota; unavailable papers remain access requests. The overall target was exceeded without counting partial readings, exclusions, aliases or center documents. |
| 2026-10-03, user-supplied Zotero recovery | Read and classify all 16 previously unavailable candidates using five fresh specialist readers and the parent | Adds 7 Direct, 4 Supporting HPC evidence and 5 Transferable analysis method reports, totaling 137 pages. All named main-text access requests are resolved. At that closeout the canonical inventory has 122 full reports/1,496 pages; no new candidate discovery or extra independent-study claim follows. Reconcile repeated Blue Horizon and temporary-file experiments, update the synthesis, and keep human validation pending. |
| 2026-10-03, recovery check | One recovery reader checks selected original-source claims in five other new records | A bounded independent AI check of consequential claims and family overlap, not a second reading of all additions or human validation. The parent corrected one formula ambiguity and checked the integrated inventory; exact scope is in the recovery audit. |
| 2026-10-03, remaining-candidate continuation | Assess the 17 existing unread candidates and complete the one partial thesis, using five fresh specialist readers | User requested continuation. Apply the existing eligibility and reading procedure without a new numerical target or scope expansion. Preserve original dispositions as history, distinguish completely read exclusions from eligible full readings, and reconcile shared experiments. Unread follow-up leads do not establish saturation or enter synthesis. |
| 2026-10-03, continuation check | Use one fresh independent AI reviewer for selected original-source checks and integrated synthesis review | The parent handles record/count/link checks. The reviewer checks consequential interpretations in other readers' records; [the audit](continuation/audit.md) gives actual source boundaries and corrections. Neither this check nor the prepared human handoff is completed human validation. |
| 2026-10-03, adversarial category review | Retain nine overlapping domains, add explicit passage roles and boundary subcodes, and derive center cells from document-specific Advice | User requested adversarial personas followed by a meta-review, then authorized applying the corrections. AI coding of existing extractions does not establish source completeness or human agreement. Preserve legitimate context, general methods and unresolved interpretations. |
| 2026-10-03, eligibility reassessment | Reopen two method exclusions and include both after complete primary-text reading | Eligibility cannot depend on which methods were queued first or require independent data from every substantive companion report. Preserve original exclusions, shared-study dependence and appraisal concerns. The registered inventory remains 146 records: 141 eligible full reads and five exclusions, totaling 1,971 included pages. |
| 2026-10-03, search-claim correction | Retain bounded evidence-review framing and require a defined confirmatory search before systematic-coverage claims | Earlier discovery had no finite source/query/depth and citation-stopping boundary. Neither recoding nor retained-source human checking repairs that search gap; no new systematic search was performed in this correction pass. |
| 2026-10-06, protocol v2 | Re-execute as a multivocal review under [protocol v2](v2/protocol.md); reassess every run-1 record there | Run-1 discovery was not a reproducible systematic search, the catalog lacked concrete anti-patterns and a consequence dimension, and grey literature was thin. Run-1 records are kept unchanged as the input to v2 reconciliation. |
