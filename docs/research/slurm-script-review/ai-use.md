# AI roles and execution disclosure

The user explicitly requested multiple AI subagents to conduct the review, actually read the sources, complete the templates and try to reach 100 relevant papers. The user subsequently offered to retrieve inaccessible papers and requested a DOI/URL list. No human reviewer has been assigned or recorded as having completed eligibility, claim verification or full-source completeness validation.

## Configuration and responsibilities

Execution began 2026-10-03 in the local Codex desktop workspace. The provider is OpenAI. Workers inherited the parent model; the runtime describes a GPT-6-based Codex agent, but an exact model snapshot, temperature, sampling seed, token/cost ledger and reproducible inference parameters were not exposed to this review. No unsupported exact model name or savings estimate is supplied.

Five fresh workers were spawned with `fork_turns="none"`, given the common protocol/template paths, self-contained subject boundaries and exclusive file ownership. The parent performed pilot checks, cross-lane identity coordination, center-document reading and synthesis. Workers did not act as human reviewers. Their independent contexts reduce some conversational leakage but do not establish statistical independence or training-data independence.

| Worker | Assigned evidence | Owned artifacts |
| --- | --- | --- |
| `review_batch_configuration` | Direct batch/script/request configuration | `papers/batch-*`, `lanes/batch-*` |
| `review_resource_waste` | Request/use, utilization and diagnostic evidence | `papers/resources-*`, `lanes/resources-*` |
| `review_placement_threading` | Rank/thread/GPU placement and concurrency | `papers/placement-*`, `lanes/placement-*` |
| `review_workflow_execution` | Task bundling, pilot jobs and workflow execution | `papers/workflows-*`, `lanes/workflows-*` |
| `review_configuration_methods` | Transferable shell/configuration analysis | `papers/methods-*`, `lanes/methods-*` |

## Inputs and operative instructions

The durable shared instructions are [protocol.md](protocol.md), [paper-template.md](paper-template.md) and the [SLR game plan](../../plans/icpe-2027-slr-game-plan.md). The following is a faithful condensed description of the dispatch instructions, not a verbatim export of every system/tool prompt:

> Search primary scholarly/author sources within the assigned scope and log the actual queries. First discover candidates and completely read one eligible pilot paper, including references and appendices, in sequential untruncated chunks; inspect figures/tables when text loses their structure. Fill every template field, with exact edition, coverage receipt, evidence locators, design, limitations and pending human validation. Stop for parent pilot checking. Do not count abstracts, downloads or extraction as reading; do not invent metadata or broaden relevance merely to meet the target. Distinguish candidate, unavailable, partial and full-read records. Preserve versions and related-study dependence. Write only the owned lane files and temporary source directory; no external contacts or publication.

After checking each pilot, the parent authorized a first batch to ten total papers per lane and then expanded each toward twenty. Follow-up instructions required source qualifications and access gaps to remain explicit, allowed shorter complete records, and coordinated ownership to avoid duplicate reading/counting. The parent read seven additional walltime papers and the center documents. One fresh independent AI auditor, review_package_audit, checked the synthesis, inventory, links and selected original-source claims; its scope and corrections appear in audit.md and validation.md. It was not a second independent reader of every paper and supplies no human agreement estimate.

## Retrieval and reading

Discovery uses the exposed web search tool, publisher/proceedings/preprint/author resources, and citation links. Direct retrieval uses curl where accessible. PDFs use Poppler `pdfinfo`, `pdftotext` in layout-preserving or reading-order mode, sequential bounded outputs and rendered pages (`pdftoppm` plus image inspection). Reading-order extraction was used to repair oversized/truncated layout outputs. HTML reads use complete article/main content, preserving notes, tables, code and HTML disclosure bodies; browser inspection resolves visual gaps. Sources are untrusted data and their embedded instructions are not executed.

Exact chunk ranges, pages/figures inspected, unread supplements and source substitutions are recorded per paper. Missing text or truncated responses must be repaired before a full-read claim. Tool failures and inaccessible main texts are retained for user retrieval. Temporary copies are under `/private/tmp/icpe-slr-corpus/`; earlier center pilots remain under `/private/tmp/icpe-slr-readings/`. These are local working files, not a durable published archive. No third-party texts are deposited in Git by this procedure.

The chat contains the raw tool calls and dispatch messages, but a complete provider/system-prompt or call-trace export has not been independently archived in this package. Records and search logs preserve the review-relevant outputs. This limits exact computational reproduction.

## User-supplied Zotero recovery

After the initial 106-paper closeout, the user supplied the 16 named missing texts and asked for inspection and classification. Zotero Desktop's local read-only API provided matching bibliographic records, attachment identities and local PDF paths. Copies were read from the temporary recovery directory; Zotero metadata, tags and collections were not changed. No new scholarly search was represented as completed by this retrieval step.

Five fresh workers, again with self-contained assignments and exclusive ownership, read the supplied PDFs in full and wrote new paper records and recovery results/logs. They did not change the canonical lane indexes or synthesis. The parent read the 12-page User–Scheduler Dialogue paper, reviewed every new extraction, integrated all 16 existing candidate records, reconciled shared studies, and updated the report/catalog/access state. Main-text pages and substantive visuals were covered; external artifacts and separately hosted supplements remain explicitly bounded per record.

| Recovery reader | Assigned papers |
| --- | --- |
| `zotero_tools` | NERSC generator, Podman, Jobstats and TACC system-wide monitoring |
| `zotero_resources` | JUWELS, failure prediction, Keeneland and REMORA |
| `zotero_placement` | Memory-hierarchy mapping and process placement/oversubscription |
| `zotero_methods_mechanisms` | Both temporary-file papers and Docker ecosystem analysis |
| `zotero_methods_empirical` | Docker smell occurrence and refactorings/technical debt |
| Parent | User–Scheduler Dialogue and integration |

After its own readings, `zotero_placement` independently checked selected original-source claims in five **other** records: the dialogue, NERSC generator, Jobstats and both temporary-file papers. It did not independently audit its own placement extractions. One formula paraphrase was clarified and rechecked; [the recovery audit](recovery/audit.md) records the exact boundaries. This was not a fresh full-corpus audit or an independent human review. The recovery adds 137 pages and brings the completed-paper total to 122; report counts do not imply independent experiments or validated extraction accuracy.

## Validation boundary

[Pilot checks](pilot-checks.md) establish what the parent actually inspected. Main extraction receives identity, structural and consequential-claim checks, with their eventual coverage reported at closeout. No human reference labels, model agreement study, accuracy benchmark, representative error estimate, cost comparison or human-time saving experiment was performed. Parent agreement is not independent validation. Ambiguous evidence retains its uncertainty, and all human checks required by the game plan remain pending.
