# ICPE systematic review game plan

**Prepared:** 2026-10-03. **Status:** methodological reference. The [Slurm evidence review](../research/slurm-script-review/report.md) now records the AI-executed readings, synthesis and remaining human-validation boundary; its [protocol](../research/slurm-script-review/protocol.md) records the actual procedure and amendments.

This document turns the review-methods literature into a working procedure for the catalog in the [ICPE publication plan](icpe-2027-job-script-antipatterns.md). It provides templates for evaluating methodological resources, appraising the eventual evidence, recording full-document readings, using AI assistance, and presenting the review. The publication plan remains the research direction; this companion supplies the review method.

The recommended approach is a systematic review of HPC-center guidance, with a separate scholarly prior-art search. Read each source used for appraisal or synthesis in full, retain the conditions attached to every warning, and keep humans responsible for final decisions. AI can help locate passages, propose records, and find inconsistencies. Its output must be checked against the original document.

**How to use this plan:** complete the protocol in Section 3, pilot the forms in Sections 4–7, resolve the pilot's ambiguities, and freeze the procedure before the main review. Section 8 describes the paper and supporting artifact. Section 10 records the precise methodological resources read for this document. Empty fields and bracketed text below are templates, not observations.

## 1. Define what the review can establish

### Evidence streams and permitted conclusions

| Evidence stream | Question and product | Boundary of the conclusion |
| --- | --- | --- |
| HPC-center documentation | Which script practices do eligible centers warn about, under which conditions, and in how many searched centers? Produce a conditional warning catalog. | A documented recommendation establishes that advice was published in that setting. It does not establish frequency in submitted jobs or a measured performance penalty. |
| Scholarly literature and relevant tools | What catalogs, detection methods, and measurements already exist? Produce a comparison of claims, methods, and coverage. | A bounded search can establish what it found. A claim of novelty needs comparison with the closest work and a current search, rather than an assertion that nothing exists. |
| Later script corpus and detector evaluation | How often are operationally defined patterns detected, with what error and undetermined rates? | Requires its own sampling, labeling, and detector validation. The documentation review does not supply these results. |
| Later performance experiments | What changes when a practice is introduced or corrected in specified workloads and environments? | Requires controlled comparisons and uncertainty. Neither warning counts nor static detections are cost measurements. |

Under Garousi et al.'s terminology, a review whose evidence is center documentation is a **grey-literature review**. It becomes a **multivocal review** if formal publications and grey sources are both systematically included in the same synthesis. Searching academic papers for related work does not by itself make the center catalog multivocal. Use the label matching the executed design. [Garousi et al., Section 2.2](https://doi.org/10.1016/j.infsof.2018.09.006)

The catalog involves qualitative coding and interpretation, even if its tables also count sources. If we explain mechanisms or develop practice recommendations, we must report how those interpretations were produced and checked. We should not claim exemptions for a purely descriptive mapping study while making stronger synthesis claims. [SEGRESS, Tables 2–9](https://doi.org/10.1109/TSE.2022.3174092)

### Keep the units distinct

| Unit | Working definition | Counting rule |
| --- | --- | --- |
| Discovery record | A result from a database, website search, navigation step, or citation search | Preserve its discovery route; several records may identify one document. |
| Document/report | A particular paper, webpage, manual, or version actually read | Link mirrors, revisions, and publication variants instead of counting each as new evidence. |
| Center/producer | The institution or operational organization responsible for guidance | Several documents from one center do not create several center endorsements. Define how federated centers are treated. |
| Underlying study or evidence family | The experiment, dataset, or originating guidance shared by reports | Copied guidance can show dissemination across centers, but not independent empirical corroboration. |
| Warning instance | One passage-level claim, with its context and qualifications | A document may contain several instances; retain them before grouping. |
| Catalog pattern | A normalized conditional practice derived from instances | Similar wording is insufficient for merging if conditions or mechanisms differ. |

Use “centers publishing this warning” for a dissemination count. Reserve “independent support” for evidence whose independence has been assessed. Keep denominators explicit, including searched centers with no eligible warning found and centers whose material was unavailable.

### Corrections to carry forward from the publication plan

The existing 30–50-center target, preliminary candidate list, and target of at least 15 catalog items are planning hypotheses. They are not methodological quality thresholds. Do not manufacture categories to satisfy a quota or treat a fixed center count as representative coverage. Establish the sampling frame, search effort, and adequacy of evidence before deciding whether the catalog supports a useful paper.

The proposed “prevalence × cost” calculation also needs a later justification: public scripts may not represent executed jobs, script counts are not resource-time weights, patterns can co-occur, and costs depend on workloads and sites. This review supplies conditional claims for testing; it cannot validate that extrapolation. Keep the preliminary detectability tiers open to revision and test construction guarantees against accepted counterexamples.

## 2. Use each methodological resource for the right purpose

| Resource | Role in this project | Important qualification |
| --- | --- | --- |
| Kitchenham–Charters | Overall planning, search, selection, appraisal, extraction, synthesis, and reporting process | Foundational SE technical guidance; adapt question framing and appraisal to operational documentation. |
| Garousi et al. | Grey-source eligibility, search routes, source appraisal, and synthesis | Its scoring examples and stopping examples are not validated universal cutoffs. |
| Wohlin | Scholarly backward/forward citation searching | Snowballing needs an eligible, diverse start set and cannot discover every disconnected literature cluster. |
| Cruzes–Dybå | Passage extraction, coding, theme development, interpretation, and trustworthiness | Preserve context and contrary findings; illustrated code/theme counts are not quotas. |
| ACM SIGSOFT General and Systematic Reviews standards | Review the appropriateness and transparency of the study | Distinguish essential, desirable, and extraordinary attributes; avoid mechanical checklist scoring. |
| SEGRESS | Primary SE reporting framework, including qualitative synthesis | Apply items according to the actual review type and explain inapplicability. |
| PRISMA 2020 and PRISMA-S | Selection flow, reporting completeness, and exact search documentation | Reporting guidance does not establish the quality of the conduct or certify a complete search. |
| Empirical AI papers | Identify demonstrated capabilities, failure modes, and evaluation designs | Results are tied to historical models, tasks, corpora, and denominators. |
| GUEST and the LLM guidelines | AI role definition, validation, contingencies, and disclosure | GUEST is preliminary; distinguish assisting one review from publishing a tool benchmark. |

The [SIGSOFT standards](https://www2.sigsoft.org/EmpiricalStandards/docs/standards) explicitly favor methodology-appropriate evaluation. We will therefore maintain three separate judgments: **eligibility**, **trustworthiness for a particular claim**, and **reporting completeness**. A reporting omission can make trustworthiness uncertain; it does not prove that the unreported procedure was never performed. Publication venue, popularity, and agreement with our expectations are not substitutes for appraisal.

### Template: evaluate a methodological resource

Complete this card for a new guideline, reporting standard, review, or AI-method paper before adopting its recommendations. Read its full text first.

```text
Resource title, authors, year, DOI/URL:
Exact edition read; publication status; date checked:
Full-reading record and any inaccessible supplementary material:
Resource kind: conduct guidance / reporting guidance / appraisal instrument /
               empirical evaluation / commentary
Intended review types, users, tasks, and evidence sources:
How the guidance or result was produced:
  consensus, search/synthesis, experiment, replication, expert experience, etc.
Main claims with page/section/table locators:
Development sample or evaluation corpus; selection and independence:
Validation performed; limitations; conflicts or interests:
Internal inconsistencies or unsupported extrapolations:
What transfers to our review, and why:
What does not transfer, and why:
Decision: adopt / adapt / contextual reference / do not use
Exact project rule or field affected; adaptation rationale:
Assessor, checker, date, and unresolved issue:
```

For an empirical AI paper, also record the task's input and output, reference-label construction, model/date/prompt, tuning/test separation, missing cases, class balance, metric denominator, repeated runs, baseline, and human effort. Distinguish agreement with historical labels from correctness established by fresh source assessment.

## 3. Plan the review before collecting the main evidence

Kitchenham–Charters connects the research questions to the protocol, extraction, and synthesis; its appraisal guidance distinguishes reporting from methodological quality. Our implementation is a dated protocol, a varied pilot, and a short amendment log. [Kitchenham–Charters, Sections 5–7](https://www.cin.ufpe.br/~in1037/leitura/kitchenham2007guidelines.pdf)

### Stages and completion conditions

| Stage | Work | Completion condition |
| --- | --- | --- |
| Frame | Define questions, populations, source types, units, roles, and claim boundaries | The protocol can explain why a source would be eligible before its findings are known. |
| Pilot | Try search, full reading, appraisal, extraction, and coding on deliberately varied material | Ambiguities are resolved or explicitly retained; forms and reviewer responsibilities are usable. |
| Freeze | Save the protocol, search procedures, codebook, and any AI configuration | Pilot-driven changes are documented; development examples are separated from untouched validation. |
| Search and select | Execute the declared routes, deduplicate, retrieve documents, and apply eligibility | Every planned source/center has a recorded outcome; exclusions and access failures are distinguishable. |
| Read and extract | Read complete documents; appraise, extract, and check against the complete source for omissions | Every included document has a human completeness check; every retained claim has a locator, context, appraisal, and checking decision. |
| Synthesize | Compare meanings, conditions, conflicts, and support across sources | Every catalog statement can be traced back; robustness checks and unresolved contradictions are recorded. |
| Report | Reconcile counts, write findings, complete applicable reporting items, prepare artifacts | The paper and supporting records agree; remaining limitations are attached to the claims they limit. |

### Template: protocol

```text
Review title and dated protocol location:
Purpose and intended audience:
Research questions; expected product for each:
Review type and rationale:

Target population and units of selection, extraction, and analysis:
Center sampling frame, construction method, and coverage rationale:
Geographic, language, date, document-type, and access boundaries:
Treatment of official center guidance, vendor manuals, community wikis,
  tutorials, archived pages, scholarly papers, and non-Slurm material:
Definition of a performance-relevant job-script practice:
Treatment of correctness-only warnings, queue delay, and policy prohibitions:
Inclusion criteria; exclusion criteria; treatment of missing information:

Databases/platforms, websites, venue browsing, and discovery routes:
Queries/navigation procedure; known relevant search-check examples:
Citation/link-following method; stopping and update rules:
Deduplication and multiple-report rules:
Retrieval/access-failure procedure:

Named human reviewers and their responsibilities:
Independence, checking, disagreement resolution, and escalation procedure:
Full-document reading procedure:
Appraisal domains and how concerns affect use of evidence:
Extraction fields mapped to questions:
Coding approach, revision procedure, and synthesis method:
Treatment of copied evidence, contradictions, missingness, and uncertainty:
Planned sensitivity checks:

Permitted AI tasks, configuration, validation, and fallback:
Artifact contents, storage, sharing restrictions, and anonymization:
Registration status: location/identifier, or explicitly not registered:
Completion criteria, responsible people, and realistic effort allocation:
```

**Recommended staffing:** two human reviewers for independent pilot judgments and final eligibility/claim checking, followed by recorded resolution. Fill in real names and the exact independent-versus-checked arrangement before execution. If only one human is available, document the actual design and its limitation. Multiple AI agents or models do not constitute two independent human reviewers.

### Template: protocol amendment

| Date and review stage | Previous rule | New rule and reason | Evidence already seen | Records needing reassessment | Decision owner and completed action |
| --- | --- | --- | --- | --- | --- |
| [date/stage] | [rule] | [change] | [exposure] | [scope] | [person/action] |

A local dated protocol is useful but is not automatically a preregistration or registered report. Record the actual status. Publishing a protocol or contacting researchers is a separate action; this document does not perform either.

## 4. Search, select, and read sources systematically

### Search design

Use two coordinated searches. For the **center catalog**, establish the center frame first, then search each center using declared navigation paths, site queries, relevant manuals, and links. Complete that frame even if new pattern names stop appearing. Supplemental open-web discovery can have a pilot-informed effort limit, but report the inspected boundary and its rationale. Search-engine hit estimates are not counts of retrieved, screened documents.

For **scholarly prior art**, use appropriate bibliographic databases/platforms, targeted venue browsing, and citation searching. Candidate routes include ACM Digital Library, IEEE Xplore, a broad citation index where accessible, and the PEARC/HUST/SC workshop families identified in the publication plan. Finalize access, coverage, synonyms, and platform-specific syntax in the pilot. These are proposed routes, not a claim that they have already been searched for this review.

Wohlin's procedure expands eligible seed papers through references and citations until neither direction adds eligible papers; additional discoveries may restart the loop. Record seeds, directions, rounds, and yield. Following links among center pages is our adaptation, and it needs the independent center frame to cover disconnected sites. [Wohlin, Sections 3–5](https://doi.org/10.1145/2601248.2601268)

Before the main search, have another reviewer inspect the strategy and test whether it retrieves deliberately selected known relevant examples. A successful known-item check is a diagnostic, not an estimate of total recall. Log actual query strings, database interfaces, dates, filters, per-source counts, and deduplication. Retain original searches when updates change syntax. These records implement the reporting intent of [PRISMA-S, items 1–16](https://doi.org/10.1186/s13643-020-01542-z).

### Template: search log

Use one row per executed query, navigation sequence, citation-search round, or update. Preserve raw result lists locally where feasible.

| Field | Record |
| --- | --- |
| Search identity and scope | Descriptive identifier; question; center or literature stream; initial search or update |
| Source and interface | Database plus platform; website URL; search engine; proceedings and years |
| Execution | Date/time; exact query as run or ordered navigation actions; searcher/tool |
| Restrictions | Fields, filters, languages, years, inspected result depth, and rationale |
| Citation/link discovery | Seed document; direction; index/site; round; newly eligible yield |
| Results | Raw retrieved count; inspected count where different; saved result location; new and duplicate records |
| Limits and failures | Inaccessible results; truncation; indexing limitations; actual personalization controls |
| Review and changes | Search-check outcome; peer review; update changes; protocol deviation |

### Template: selection and full-reading record

```text
Document identifier, title, center/producer, canonical URL/DOI:
Discovery record(s); document family; underlying study/origin family:
Exact version/revision and retrieval date; saved source location:
Initial relevance decision and criterion:
Full-text retrieval: complete / partial / unavailable; reason and attempts:

Full reading:
  Reader identity and kind: human / AI agent
  Date and exact extent: all PDF pages, or complete named web document
  Main text, tables, figures/captions, footnotes, appendices: checked/not checked
  Reference list and decision-relevant supplement coverage:
  Visual/OCR checks needed and completed:
  Missing, hidden, truncated, or unreadable material:

Full-document eligibility: include / exclude / unresolved
Criterion and specific reason, with source location:
Independent reviewer/checker decision; disagreement and resolution:
Human completeness check against the entire included document:
  Checker/date; omitted warnings, qualifications, or contrary passages found;
  corrections and unresolved omissions
Included as primary evidence / contextual material / linked secondary report:
Final human decision owner and date:
```

**Full-reading rule:** downloading a file, extracting its text, searching keywords, or reading an AI summary does not count as a full reading. Read every section and inspect every figure and table; resolve extraction gaps using the rendered original. Read appendices and relevant supplements. For websites, define the document boundary and inspect substantive expandable content. Do not label a chapter excerpt as a full manual. Reading reference entries does not mean that their cited works have been read; those are separate candidates.

Preliminary metadata screening can identify plainly out-of-scope search results. Every resource we appraise, cite substantively, or synthesize needs the full-reading record above. A partially retrieved source stays unresolved for those uses. A source not retrieved is different from an eligible-looking document excluded after reading, and both differ from “no warning found.” Keep these states distinct in the selection flow.

## 5. Appraise sources and extract claims

### Appraise for the intended claim

For center documentation, use domain judgments with evidence and consequences, rather than adding points into a credibility total. This is our adaptation of Garousi's appraisal guidance. Its numerical examples do not establish a universal acceptance score. An attributable institutional author can be sufficient even without a named individual; an undated page creates uncertainty rather than automatically invalidating its advice. [Garousi et al., Sections 5.3–5.4](https://doi.org/10.1016/j.infsof.2018.09.006)

| Domain | Questions to answer | Effect on use |
| --- | --- | --- |
| Responsibility and expertise | Who owns the guidance? What establishes its official or relevant status? | Determines whether it supports a claim about that center's advice. |
| Context and currency | Which cluster, hardware, workload, software, policy, and time period apply? Is the date a content revision or merely a footer? | Restricts applicability; missing context must remain visible. |
| Basis of the assertion | Is support a policy rationale, operator experience, mechanism explanation, citation, measurement, or unstated? | Separates a published warning from evidence of a causal or quantitative effect. |
| Completeness | Are conditions, exceptions, alternatives, and tradeoffs recoverable? | Determines whether the warning can be normalized without changing its meaning. |
| Dependence and interests | Is text copied or adapted? Are several reports based on one study? What interests are relevant? | Controls duplicate support and informs interpretation. |
| Empirical credibility, when applicable | Are design, baseline, sampling, measurements, confounders, uncertainty, and artifacts adequate for the claimed result? | Governs whether a reported measurement can support our empirical inference. |

For each domain record **supported / concern / unclear / not applicable**, a locator, a reason, and the consequence for synthesis. Do not interpret these as ordinal scores. Keep relevant contrary sources; disagreement is a reason to inspect context, not an automatic exclusion. For scholarly evidence, select design-specific appraisal criteria and report them before applying them. For another SLR, inspect its search, selection, appraisal, synthesis, and evidence chain separately from its reporting coverage.

### Template: source appraisal

```text
Source identifier and intended use:
Eligible under which protocol rule:
Domain | judgment | supporting location | reason | consequence
Unresolved concerns and missing information:
Appraisal outcome: include / include with concerns / context only /
                   exclude under stated criterion / unresolved
Claims this source can support:
Claims requiring additional evidence:
Sensitivity analysis or follow-up needed:
Assessor, independent checker, adjudication, and date:
```

### Template: passage-level warning extraction

Use one record per distinct claim. Keep the source's statement separate from our interpretation.

```text
Warning identifier; source identifier; center; evidence family:
Page/section/anchor and precise passage or script-line boundaries:
Short supporting quotation; location of complete surrounding context:
Source's proposition in its own scope and strength:
Practice and alternative/mitigation:
Conditions: workload, topology, scale, software, site defaults, timing, etc.
Exceptions, prerequisites, tradeoffs, and contrary cases:
Stated mechanism: [text] / not stated
Claimed consequence; outcome, unit, magnitude, and uncertainty if supplied:
Support kind: policy / experience / explanation / citation / measurement /
              illustrative example / unstated
Underlying cited evidence; whether it has itself been retrieved and read:
Analyst interpretation, clearly labeled:
Proposed descriptive codes; unresolved ambiguity:
Required information for later detection; tentative observability limits:
AI proposal and configuration, if used:
Human extraction/check, corrections, disagreement, and final decision:
```

Use `not stated`, `unclear`, and `not applicable` distinctly. Do not infer a missing slowdown, mechanism, or workload from general Slurm knowledge. An example script is not necessarily advice, and a reported problem is not necessarily a causal demonstration. Verify numbers, units, commands, negation, and applicability directly in the source.

### Template: empirical result extraction

Use this additional form when a paper or document reports an actual measurement relevant to our claims.

```text
Underlying study and linked reports; question; study design:
Population, sampling/recruitment, exclusions, and effective sample size:
Workload, hardware, software, scheduler/site settings, and dates:
Treatment/practice; comparator; experimental unit and dependence:
Repetitions, randomization/order, controls, and potential confounders:
Metric definition and units; estimate; uncertainty; missing data:
Reported result versus our transformation/calculation, with formula:
Raw data/code availability and verification actually performed:
Design-specific appraisal; limitations; relevance to our target conditions:
Extractor, checker, and unresolved discrepancies:
```

Elapsed runtime, allocated core/GPU-hours, utilization, and energy are different outcomes. Do not convert between them without the necessary measurements and assumptions. For AI studies, API runtime or batched-call savings are different from total human effort saved.

## 6. Build and challenge the catalog

Start with neutral extraction facets—practice, context, claimed consequence, support, remedy, and exception—and allow substantive pattern categories to emerge. The publication plan's candidate patterns are sensitizing examples, not a fixed answer. Compare passages across the included set, develop and revise codes, group them into themes where useful, and check the interpretation against the original documents. Cruzes–Dybå's process also calls for assessing trustworthiness and considering alternative explanations. [Cruzes–Dybå, Sections II–VI](https://doi.org/10.1109/ESEM.2011.36)

### Template: codebook entry

```text
Descriptive code name and operational definition:
Include when; required contextual qualifiers:
Exclude when; nearest competing code; borderline/negative example:
Supporting warning identifiers and source passages:
Allowed multiple codes; parent theme; synonyms and relations:
What the code establishes, and what it does not establish:
Change, rationale, affected earlier records, and recoding check:
```

Independently code the pilot before discussing disagreements. Preserve the initial decisions and resolution. If reporting agreement, specify the unit, coding type, missing/uncertain cases, and statistic; do not import an arbitrary agreement threshold. A codebook change requires rechecking affected earlier records. An operational detector rule is a later construct and needs its own validation.

### Template: final catalog entry

| Field | Required content |
| --- | --- |
| Pattern and conditional statement | What practice is warned about, in which setting |
| Evidence | Supporting and challenging warning identifiers, documents, centers, and evidence families |
| Applicability | Conditions, exceptions, safe cases, and unresolved scope |
| Explanation | Mechanism stated by sources; our interpretation separately labeled |
| Consequences and remedy | Reported effects and recommended actions, with support type and tradeoffs |
| Descriptive frequency | Documents and centers publishing the warning, explicit denominators, copied-source dependence |
| Confidence in this finding | Narrative judgment tied to source concerns, relevance, consistency, and evidence sufficiency |
| Robustness | Outcome of the declared sensitivity checks |
| Later evaluation | Information needed for detection; empirical comparison needed to test harm |

Do not settle a conflict by counting votes. Distinguish different-context advice from incompatible advice under the same conditions. Retain unresolved conflicts and single-source warnings with appropriate qualifications. A center-by-pattern matrix should distinguish **documented warning**, **none found under the completed search**, **not searched**, and **material unavailable**; each positive cell should link to evidence.

Run focused sensitivity checks: collapse copied evidence families; separate current from uncertain/older guidance; separate policy-only assertions from measured evidence; reconsider disputed interpretations; and compare planned center strata. Report changes to conclusions, not just that a check was performed. Statistical pooling of heterogeneous performance effects is not the default; it would require a separately justified synthesis design.

## 7. Use AI with task-specific checks

### What the empirical papers actually support

| Full-read study | Finding relevant to our procedure | Limit on transfer |
| --- | --- | --- |
| [Thode et al., Information and Software Technology 2025](https://doi.org/10.1016/j.infsof.2025.107757) | Llama 2 7B averaged 98% recall and 27% precision across two review datasets and three prompts. Original inclusion proportions were already about 25–29%. | High recall alone does not establish useful filtering. Their two-model combination retains a record if either model includes it; net effort savings were not measured. |
| [Huotala et al., SESR-Eval](https://arxiv.org/abs/2507.19027v2) | Across 24 reviews and 34,528 records, results varied substantially by review. GPT-4o's review-averaged precision/recall was .53/.66; perfect recall from Ministral accompanied near-base-rate pooled precision. | Historical labels, missing-abstract exclusions, and criteria/prompt choices matter. The authors' usefulness targets are not universal acceptance thresholds. |
| [Felizardo et al., ESEM 2024](https://doi.org/10.1145/3674805.3690743) | In a 25-paper extraction experiment, substantive research-question fields had 65.11% reported accuracy, much lower than bibliographic fields. | The author copy has inconsistent overall totals. Its reported runtime reduction compares batched with individual API calls, not AI with human reviewing. Do not reuse the overall headline as a clean estimate. |
| [van de Schoot et al., ASReview](https://doi.org/10.1038/s42256-020-00287-7) | Retrospective active-learning simulations showed substantial reductions in records screened at a specified recall target. | This is evidence for queue prioritization, not hours saved, complete search coverage, or a validated live stopping rule. Reliable error-rate estimation remained an open problem in that paper. |

These studies do not validate automatic exclusion or extraction for heterogeneous HPC webpages. GUEST permits retaining two human reviewers with AI assistance when a small corpus cannot support realistic replacement validation. Its guidance for extraction and appraisal remains preliminary. [GUEST, Section 3.3 and Appendix C.1](https://arxiv.org/abs/2607.24991v1)

### Recommended operating mode

Use AI to suggest search vocabulary, prioritize the reading queue, draft passage-linked extractions, propose codes, and challenge a synthesis. Verify proposed citations by retrieving the actual source. Complete human screening of the retrieved candidate set and human verification of every retained claim. In addition, a human must read each included document in full and compare it with the extraction records to find omitted eligible warnings, conditions, exceptions, and contrary passages. Record that completeness check even when it finds no omissions. Checking only the claims suggested by AI cannot establish that the extraction is complete. Do not stop screening because of a run of negative predictions or model confidence.

For a small corpus, the pilot should establish fitness and reveal errors, rather than make an underpowered claim that human review can be removed. Automatic final exclusions or unverified substantive extraction are outside this default procedure. A proposed change requires a documented risk target, adequately designed validation, and an explicit protocol amendment.

### Template: AI configuration and role

```text
Task and reason for assistance; final human decision owner:
Tool/provider; exact exposed model identifier/snapshot; execution date:
System/user prompts, examples, output schema, and configuration location:
Inference parameters, repetitions/seeds where supported:
Inputs: complete source or specified segments; extraction/OCR method:
Chunking, overlap, context limits, ordering, retrieval, and recombination:
Agent steps/tools; accessible sources; relevant retained context:
Handling of missing pages, tables, figures, abstentions, and malformed output:
Development data and changes; untouched validation data:
Raw outputs and source/decision links retained:
Human checks, permitted actions, acceptance rule, and fallback:
Unavailable provider details and reproducibility limits:
```

Record human judgments before exposing validation reviewers to AI suggestions. Keep related pages from the same center or originating document family together when separating development and evaluation data. A random holdout can estimate performance in the declared corpus; a deliberately difficult challenge set diagnoses errors. Report them separately. Once failures are used for tuning, those examples no longer provide untouched validation.

The [LLM guidelines](https://llm-guidelines.org/) distinguish study roles and recommend human validation; high agreement among models is insufficient. Disclose the actual model, prompts, data handling, configuration, traces needed to explain decisions, and limitations. A review-assistance task does not automatically require a new multi-model benchmark or open-model baseline.

### Template: screening and extraction validation

Define a screening positive as **retain for the next assessment stage**. In the deployed workflow, abstention, inaccessible input, or ambiguity means retain for human assessment; preserve the raw failure/abstention separately.

| Adjudicated human reference | AI retains or flags | AI rejects |
| --- | --- | --- |
| Retain | True positive | False negative |
| Exclude | False positive | True negative |

Report the four counts, candidate prevalence, recall `TP / (TP + FN)`, precision `TP / (TP + FP)`, and the denominator for every rate. Report undefined rates as undefined. Include uncertainty appropriate to the sample design and results by relevant source type. Preserve unresolved human cases and explain their treatment; never silently drop hard or malformed cases. Compare with a retain-all baseline and record the human workload remaining.

For **extraction**, report results separately for bibliographic fields, warning identification, conditions/exceptions, remedies, numerical values, and evidential support. Count correctly supported fields, omitted source information, unsupported additions, and changed qualifiers. Define how a predicted warning matches a human warning before measuring warning-level precision/recall. Page-level recall cannot establish that all warnings within those pages were recovered.

Test the pilot's completeness procedure by deliberately withholding an eligible warning from an otherwise accurate draft extraction and checking whether the human pass recovers it. Record this as a procedural challenge, separately from unmodified AI outputs and representative performance estimates. If the team later substitutes sampled completeness checking, document the amendment, actual coverage, and resulting limitation; do not report it as the full checking specified here.

Choose validation size from the number of relevant cases, dependence, and desired uncertainty. No cited paper supplies a universal sample percentage, recall threshold, or acceptable error budget for this review. Zero observed misses in a small sample is weak evidence. If the sample is too small, retain full human checking and report descriptive pilot results without a replacement claim. Validation of screening also says nothing about relevant documents never retrieved by the search.

### Template: error and response log

| Source/field and batch | Error | Consequence | How found | Correction and affected scope | Recheck and decision owner |
| --- | --- | --- | --- | --- | --- |
| [locator] | [missed warning / invented value / lost condition / wrong citation / duplicate / erased conflict] | [effect on evidence] | [check] | [record and possibly whole batch] | [action/person] |

Block an unsupported record until corrected. A recurring failure calls for reassessing the affected document type or batch, not only repairing the examples that exposed it. Preserve failed configurations and their results when prompts change. Repeated calls do not prove independence; fresh contexts reduce some leakage paths but cannot prove absence from model training.

Measure human search/reading, setup, validation, verification, adjudication, and repair time separately, alongside AI calls, tokens, cost, and runtime. Claim net savings only against a credible comparison including those costs. Do not turn API latency into human effort or estimate energy without a justified measurement method.

## 8. Present the review as an evidence-based result

The manuscript should lead with what was learned about Slurm practices. Methods explain how the evidence was obtained and interpreted; results answer the questions; discussion addresses meaning, transferability, and limits. Avoid a paper-by-paper list or a list of AI tools. SEGRESS supplies the SE reporting structure; PRISMA and PRISMA-S help make the selection and search auditable. [SEGRESS](https://doi.org/10.1109/TSE.2022.3174092), [PRISMA 2020](https://doi.org/10.1371/journal.pmed.1003583)

### Minimum reporting package

| Element | Main paper | Supporting artifact |
| --- | --- | --- |
| Purpose and scope | Questions, review type, evidence boundaries | Dated protocol and amendments; registration status |
| Search and selection | Source families, dates, eligibility, reviewer procedure, concise flow | Exact strategies, center frame, result lists, duplicates, access failures, exclusions |
| Full reading and appraisal | Actual procedure and material limitations | Reading records, domain judgments, evidence locators, reviewer decisions |
| Extraction and synthesis | Fields, coding approach, conflict handling, synthesis rationale | Blank forms, checked records, codebook, coding examples, revision history |
| Findings | Conditional catalog, context, support, and uncertainty | Complete pattern-to-source matrix and all contributing evidence |
| AI assistance | Tasks, model/configuration summary, representative prompt/input/output, human responsibility, local validation | Full prompts, relevant outputs/traces, evaluation records, failures, costs, deviations |
| Credibility and openness | Evidence limitations, review limitations, support, interests, availability | Count-generating scripts and permitted reusable data; reasons for unavailable material |

A compact conference paper can refer to a durable artifact for detail. Keep the central methods and findings understandable without it. Prepare an anonymized package where venue rules require one, and verify the current submission rules when preparing the manuscript.

### Template: selection flow

Use the official [PRISMA flow templates](https://www.prisma-statement.org/prisma-2020-flow-diagram) as the reporting basis, adapting labels explicitly. Keep scholarly reports/studies and center documents/producers distinguishable. The following is a planning sketch, not a completed PRISMA diagram:

```text
Records from databases          Records from sites, browsing, citations
          \                                  /
           +---- deduplicate; preserve discovery routes ----+
                                |
                      Unique records screened
                       /                  \
         Excluded by stated criteria     Documents sought
                                           /          \
                                  Not retrieved    Retrieved and read
                                                        /        \
                                      Full-text exclusions      Included documents
                                       with primary reasons          |
                                                       Underlying studies/centers
                                                                     |
                                                        Checked warning instances
                                                                     |
                                                        Conditional catalog patterns
```

Populate counts from the records, not manually maintained competing totals. At each selection step, reconcile inputs, exclusions, unresolved cases, and retained outputs. Declare the deduplication stage and preserve the mapping if records and documents are not one-to-one. Record-to-document-to-study transitions can change units, so explain them. Warning and pattern totals are synthesis outputs and should not be presented as if they were counts of studies. Identify any automation-based exclusions separately; the recommended workflow has none.

### Template: reporting coverage table

```text
Guideline and exact edition:
Item number plus plain-language requirement:
Applicable / not applicable, with rationale:
Main-paper location:
Artifact location:
Missing information and action owner:
Final check and date:
```

Use SEGRESS as the primary checklist and add the relevant search and AI details. Explain why intervention-specific effect measures, meta-analysis, funnel plots, or formal certainty frameworks do not apply where that is the case. Do not omit source appraisal or uncertainty merely because the synthesis is qualitative. A narrative, finding-specific evidence profile can state the actual grounds and limits of confidence without claiming to have applied an unperformed formal framework.

### Writing templates

**Methods paragraph — fill only after execution:**

> We conducted a [review type] to identify [bounded question]. We searched [sources/center frame] on [dates] using [routes] and applied [eligibility]. [Actual reviewer arrangement] assessed documents and resolved disagreements by [procedure]. Included sources were read in full, appraised for [domains], and coded using [approach]. We retained conditions, exceptions, and links from each catalog entry to its source passages. [AI tool/model] assisted with [tasks]; [actual human checks and validation] governed its use. The protocol, amendments, searches, and evidence records are available at [location].

**Finding paragraph:**

> [Conditional finding] is supported by [evidence identifiers and appropriate count/denominator]. The sources agree on [common meaning] but differ on [context or exception]. Support consists of [operator advice/measurements/etc.], so the result establishes [bounded conclusion]. [Specific missing evidence or contradiction] limits [stronger inference].

**Abstract scaffold:** motivation and question → executed review method and scope → principal finding with essential denominator/context → important limitation → implication. Include search currency and AI assistance where material. Do not write “first,” “comprehensive,” or “performance improvement” before the corresponding evidence supports it.

## 9. Working artifacts and readiness check

Keep the implementation simple: a dated Markdown protocol, a workbook or CSV tables for records, a readable codebook, and small analysis scripts where needed. Suggested future artifact names are `searches.csv`, `sources.csv`, `warnings.csv`, `appraisals.csv`, `decisions.csv`, `codebook.md`, and `ai-use.md`. Link them with stable descriptive identifiers. This plan does not create an evidence dataset or populate it with unverified examples.

Store source copies and complete AI outputs locally when permitted; share metadata, locators, original extraction, and allowed excerpts/artifacts. Record unavailable material and redistribution limits. Avoid unnecessary provenance systems or hashing machinery. Record exact source editions and tool configurations because they affect interpretation and reproducibility.

The next concrete step is a **protocol-and-pilot package** containing:

1. The completed protocol, including center frame, eligibility, human roles, and search boundaries.
2. A deliberately varied set of full-read examples covering guidance, empirical evidence, conditional or conflicting advice, and an exclusion.
3. Completed source, warning, appraisal, and adjudication records for that set.
4. A revised codebook and, if used, a source-grounded AI prompt with a documented error check.
5. A brief decision about whether the procedure is feasible and what remains unresolved before the main search.

Before declaring the review ready to report, check that every synthesized claim has a full-read source and verified locator; every included document has a recorded human completeness check; every planned search has an outcome; flow totals reconcile; copied evidence and source units are explicit; unexpected patterns and counterexamples survived coding; AI failures and actual human roles are visible; and statements about prevalence, cost, or novelty have the evidence they require.

## 10. Full-reading bibliography and coverage

These are the methodological resources used for this game plan. Full reading means all main-text pages, reference entries, tables, figures, and appendices in the specified edition. Supporting documents are listed explicitly. Reading was performed by Codex and delegated AI readers, with rendered-page inspection where extraction lost visual content; it is **not** a claim that the future study has already received independent human review. Source-linked repositories and works cited within these references were not recursively read or audited.

| Resource and publication identity | Exact full text and supporting material read | Use and status |
| --- | --- | --- |
| Kitchenham & Charters (2007), *Guidelines for performing Systematic Literature Reviews in Software Engineering*, EBSE-2007-01 | [University-hosted report](https://www.cin.ufpe.br/~in1037/leitura/kitchenham2007guidelines.pdf), edition 2.3: all 65 PDF pages, including front matter and three appendices | Foundational SE conduct guidance; a technical report |
| Garousi, Felderer & Mäntylä (2019), *Guidelines for including grey literature and conducting multivocal literature reviews in software engineering*, Information and Software Technology 106:101–121 | [Accepted manuscript, arXiv:1707.02553v4](https://arxiv.org/abs/1707.02553v4), all 34 pages; [publication DOI](https://doi.org/10.1016/j.infsof.2018.09.006) | Peer-reviewed guidance; locators here use manuscript pages. Linked example spreadsheets were not separately audited. |
| Wohlin (2014), *Guidelines for Snowballing in Systematic Literature Studies and a Replication in Software Engineering*, EASE | [Author PDF](https://www.wohlin.eu/ease14.pdf), all 10 pages; [publication DOI](https://doi.org/10.1145/2601248.2601268) | Search procedure and a replication, with limits on generalization |
| Cruzes & Dybå (2011), *Recommended Steps for Thematic Synthesis in Software Engineering*, ESEM:275–284 | [Camera-ready author PDF](https://www.cin.ufpe.br/~ssj/Synthesis/Recommended%20Steps%20for%20Thematic%20Synthesis%20in%20Software%20Engineering.pdf), all 10 pages; [publication DOI](https://doi.org/10.1109/ESEM.2011.36) | Qualitative synthesis guidance. An extraction artifact on the reference page was resolved against the rendered original. |
| Kitchenham, Madeyski & Budgen (2023; online 2022), *SEGRESS: Software Engineering Guidelines for Reporting Secondary Studies*, IEEE TSE 49(3):1273–1298 | [Author-hosted paper](https://madeyski.e-informatyka.pl/download/KitchenhamMadeyskiBudgen22TSE-SEGRESS.pdf), all 26 pages; [4-page checklist](https://ebse.webspace.durham.ac.uk/wp-content/uploads/sites/49/2023/05/about-segress-guidelines.pdf) and [37-page author-hosted supplement](https://madeyski.e-informatyka.pl/download/SEGRESS22supplement.pdf), whose header retains publication placeholders | Peer-reviewed SE reporting guidance; [publication DOI](https://doi.org/10.1109/TSE.2022.3174092) |
| ACM SIGSOFT *Empirical Standards for Software Engineering Research* | Entire [General Standard and Systematic Reviews standard](https://www2.sigsoft.org/EmpiricalStandards/docs/standards), as available 2026-10-03 | These two named standards were read, not every other method-specific standard on the combined site. |
| Page et al. (2021), *The PRISMA 2020 statement: an updated guideline for reporting systematic reviews* | [PLOS Medicine co-publication](https://doi.org/10.1371/journal.pmed.1003583), all 15 pages; [standard and expanded checklists](https://www.prisma-statement.org/prisma-2020-checklist), 2 and 10 pages; paper's flow figure and official flow-template page | Reporting guidance; the PLOS text was used because the BMJ endpoint was inaccessible. The separate explanation-and-elaboration article was not used as a full-read source. |
| Rethlefsen et al. (2021), *PRISMA-S: an extension to the PRISMA Statement for Reporting Literature Searches in Systematic Reviews*, Systematic Reviews 10:39 | [Article](https://doi.org/10.1186/s13643-020-01542-z), all 19 pages, including checklist/explanation; linked 8-page Additional file 1, including searches, source list, and flow | Search reporting guidance; not an appraisal instrument |
| Thode, Iftikhar & Mendez (2025), *Exploring the use of LLMs for the selection phase in systematic literature studies*, Information and Software Technology 184:107757 | [Publisher-formatted DiVA copy](https://diva-portal.org/smash/get/diva2%3A1960537/FULLTEXT01.pdf), all 10 pages | Retrospective SE screening experiment; use table-specific results and retain limitations |
| Huotala, Kuutila & Mäntylä, *SESR-Eval*, ESEM 2025 | [arXiv:2507.19027v2](https://arxiv.org/abs/2507.19027v2), dated 2025-12-24, all 12 pages; [publication DOI](https://doi.org/10.1109/ESEM64174.2025.00053) | Evaluation across historical review datasets; the exact revised preprint was read |
| Felizardo et al. (2024), *Data Extraction for Systematic Mapping Study using a Large Language Model: A Proof-of-Concept Study in Software Engineering*, ESEM | [UFES author copy](https://www.inf.ufes.br/~monalessa/wp-content/papercite-data/pdf/data_extraction_for_systematic_mapping_study_using_a_large_language_model__a_proof_of_concept_study_in_software_engineering_2024.pdf), all 7 pages; [publication DOI](https://doi.org/10.1145/3674805.3690743) | Author copy retains publication placeholders and inconsistent aggregate totals; the final ACM PDF was inaccessible. |
| van de Schoot et al. (2021), *An open source machine learning framework for efficient and transparent systematic reviews*, Nature Machine Intelligence 3:125–133 | [Publisher article](https://doi.org/10.1038/s42256-020-00287-7), all 9 PDF pages and all 9 pages of its supplementary information | Historical ASReview evaluation; does not establish current product behavior |
| Kitchenham et al. (2026), *Preliminary Guidelines for Using and Evaluating GenAI Tools to Support Systematic Literature Reviews* (GUEST) | [arXiv:2607.24991v1](https://arxiv.org/abs/2607.24991v1), dated 2026-07-27, all 58 pages including Appendices A–C | Preliminary guidance; no claim of a settled standard or validated HPC workflow |
| Baltes et al., *Guidelines for Empirical Studies in Software Engineering Involving Large Language Models* | [arXiv:2508.15503v8](https://arxiv.org/abs/2508.15503v8), dated 2026-09-18, all 86 pages including appendices; all 24 substantive pages of the [living guidelines](https://llm-guidelines.org/), release 2026.09, including the full [checklist](https://llm-guidelines.org/checklist/) | Accepted for Empirical Software Engineering according to the author resource; website history and agent skill were outside the reading scope |
| Official PRISMA status and Moher et al. (2026), *PRISMA-trAIce: A Name Without Endorsement* | Entire [extensions page](https://www.prisma-statement.org/extensions) and [published letter](https://doi.org/10.2196/104210), including references/declarations, checked 2026-10-03 | The official AI-process update remains listed as under development. The Executive does not endorse PRISMA-trAIce as a PRISMA checklist; the letter is explicitly not peer reviewed. |

Use the versions recorded here when tracing recommendations. Recheck living guidance and publication status before submission. The official AI-process update is distinct from an extension about reviews **of AI interventions**. Do not label our use of emerging guidance as compliance with a finalized “PRISMA-AI” standard.
