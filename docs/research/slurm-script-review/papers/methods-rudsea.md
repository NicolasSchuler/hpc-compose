# RUDSEA: Recommending Updates of Dockerfiles via Software Environment Analysis

## Identity and relevance

- Authors, year, venue/publication status: Foyzul Hassan, Rodney Rodriguez, Xiaoyin Wang; ASE 2018, pp. 796–801.
- DOI/arXiv and primary source URL: [10.1145/3238147.3240470](https://doi.org/10.1145/3238147.3240470); [author-hosted proceedings PDF](https://foyzulhassan.github.io/files/ASE_2018.pdf).
- Exact edition, retrieval date, local source path: six-page proceedings copy; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/rudsea.pdf`.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Tracking application/build changes into environment configuration suggests how a job script can become stale despite valid syntax.
- Related reports/shared dataset or study family: same research group as HireBuild; this paper studies Dockerfile/source co-evolution, distinct from Shipwright’s external-environment failure repair. No independent replication claimed.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all six pages; initial extraction fully exposed pp. 1–2 but truncated the middle; pp. 3–4 and then 5–6 were read untruncated to complete coverage.
- Main sections, appendices, references, tables and figures covered: introduction, Dockerfile background, string/dependency and update analyses, implementation, all three evaluation questions, threats, related work, conclusion, acknowledgments and all 24 references; Figure 1 and Tables 1–2. No appendix.
- Visual inspection performed and extraction gaps resolved: pp. 3 and 5 inspected for formulas, pipeline and both result tables. The unfinished transfer-function sentence on p. 3 is present in the PDF itself, not an extraction loss.
- Supplementary material read; unavailable/unread items and their consequence: [dataset link](https://sites.google.com/site/rudseaproject/) identified but not audited. No tool execution or build reproduction conducted.
- Full/partial status and reason: **full_read**, specified six-page copy.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

RUDSEA recommends Dockerfile changes when application source or build settings change. It assumes the old Dockerfile is correct, extracts its argument values, and finds corresponding string constants in source/build/property files (§3, pp. 2–4). Concatenation and assignment analysis tracks possible strings and the program points forming them. A substring condition bounds the value domain; a diff maps old/new variables. New values, removed variables and similar statements in alternative blocks trigger insertions, changes or deletions. This is heuristic environmental correspondence, not a proof of program equivalence. Implementation covers Java, PHP and Gradle; Maven and property/XML definitions become string assignments.

The evaluation selects popular GitHub projects until reaching 20 Java and 20 PHP projects (§4.1, p. 5). Their 197 Dockerfiles average 28 nonblank/noncomment lines. Histories or release copies yield 375 external Dockerfile updates, containing 1,199 instruction edits, after excluding internal edits such as comments/refactorings. Source/build changes are inputs and historical Dockerfile changes the reference. A predicted location is correct if the instruction was revised/deleted or has an adjacent insertion. A predicted edit must match action, instruction and arguments, allowing a semantically equivalent insertion position (§4.2). No independent detector baseline, held-out tuning procedure, runtime/build validation, hardware/timing experiment, confidence intervals or measured developer effort is reported.

## Extracted evidence

**Synthesis use.** Retain cross-artifact value/history analysis as a method for finding potentially stale runtime-environment assumptions. Ordering and incomplete-command errors qualify repair generation; historical agreement alone establishes neither successful Slurm execution nor a safe automated change. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Cross-artifact values identify candidate stale configuration | §3.1–3.2, pp. 2–4; Fig. 1 | String provenance links Dockerfile arguments to source/build values and their revisions. | Requires an initially correct file and supported string operations; resemblance is not confirmed environmental dependence. | Analysis design | Preparation and runtime environment (runtime compatibility) | Method; Qualification: string correspondence proposes, rather than proves, environmental dependence |
| Localization exceeds exact update prediction | §4.3, p. 5, Tables 1–2 | Location precision/recall are 49.8%/78.5%; edit precision/recall are 28.0%/44.1%. Correct location and edit counts are 941 and 529 of 1,199 historical edits. | These are separate tasks; the high recall headline alone hides many incorrect recommendations. | Retrospective comparison | Not assigned | Method; Qualification: localization and exact edits are different prediction tasks |
| Operation order matters | §4.3, p. 5 | The authors attribute 207 failed edit recommendations to insertion ordering, including long `&&` instructions. | Counts concern the analyzed errors; no experiment validates a proposed richer insertion rule. | Error inspection | Steps and lifecycle | Method; Qualification: insertion order requires command-level dependency reasoning |
| A value change does not specify a complete command | §4.3, p. 5 | Ninety inspected errors lack needed arguments; 65 involve failed variable correspondence and inappropriate deletion. | Requires command semantics and intent beyond string matching. The three listed categories total 362, not the stated 412 inspected errors. | Error inspection | Not assigned | Method; Qualification: values alone omit command arguments and intent |
| Historical change is a fallible reference | §4.4, p. 6 | Authors acknowledge developers can make erroneous updates or omit necessary ones. | Agreement with history does not establish successful execution or completeness. | Author limitation | Not assigned | Method; Qualification: historical developer edits are a fallible oracle |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concern: 40 popular Java/PHP projects and selected environment-related changes, not arbitrary configuration histories. | Transfer the analysis mechanism, not the reported coverage to Slurm. |
| Measurement and comparison | History supplies concrete edits but no executable correctness oracle; equivalence adjudication procedure and annotator agreement are not detailed. | Require semantic and runtime confirmation before recommending automatic job-script repair. |
| Dependence and uncertainty | Multiple edits per update/file/project; no clustered uncertainty or comparison baseline. | Do not treat 1,199 edits as independent workloads or demonstrate advantage over alternatives. |
| Transparency and reproducibility | Algorithm equations and dataset link help; incomplete transfer-function prose, inconsistent file/update terminology and unreconciled error subtotals remain. | Check artifact and implementation before reusing exact semantics or totals. |
| Context and transferability | Paths, dependency versions and environment values also link applications to launch scripts. | Slurm options, modules and site defaults need their own semantic models. |

## Implication for the Slurm review

- Supported contribution: use cross-file data flow/history to flag possible stale launch assumptions; evaluate warning localization separately from suggested edits; preserve command ordering and extra arguments.
- What this paper does not establish: deployment correctness, saved developer time, faster workloads, Slurm defects, or safe automatic repairs.
- Tentative information requirement: **script text, resolved values, application/build history and workload intent**; site/runtime evidence for confirmation.
- Conflicting or qualifying evidence: introduction calls 375 items Dockerfiles whereas §4.1 identifies 375 updates across 197 files; retain latter detailed distinction. Background descriptions of LABEL/ENV are not authoritative Docker semantics and are not imported into this review.
- Relevant follow-up references: *SYMake: A Build Code Analysis and Refactoring Tool for Makefiles*; *Extracting Configuration Knowledge from Build Files with Symbolic Analysis*; discovery only.
- Final inclusion decision and remaining checks: include for cross-artifact consistency checking; artifact, semantic correctness and human validation pending.
