# An Empirical Study of Complexity, Heterogeneity, and Compliance of GitHub Actions Workflows

## Identity and relevance

- Authors, year, venue/publication status: Edward Abrokwah and Taher A. Ghaleb; 2026 preprint, with no publisher acceptance established here.
- DOI/arXiv and primary source URL: [arXiv:2507.18062v2](https://arxiv.org/abs/2507.18062v2); [PDF](https://arxiv.org/pdf/2507.18062v2). The primary arXiv metadata and PDF front matter agree on the v2 date, 3 August 2026; v1 was submitted 24 July 2025.
- Exact edition, retrieval date, local source path: 41-page v2 preprint; retrieved and read 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/gha-compliance.pdf`.
- Reader and lane: `/root/remaining_methods`, AI reader; configuration-analysis methods continuation.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Context-aware compliance classification, separate structural and semantic units, and applicable-rule denominators inform job-script corpus analysis (questions 2 and 4).
- Related reports/shared dataset or study family: v1 and v2 are one report. RQ1-RQ3 reuse the same repository frame, and RQ2-RQ3 reuse the same 382 workflows. Exact repository/blob overlap with other GitHub Actions reports in this review is not established. Citation or shared hosting establishes neither independence nor duplication.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 41 actual PDF pages: 1-9, then corrected per-page reading of 10-18, 19-26, 27-34, 35-41. Consecutive prose and tables were read without output truncation.
- Main sections, appendices, references, tables and figures covered: introduction and background; collection and 18 complexity metrics; all three RQs, semantic labeling, sequence analysis and ten compliance rules; implications; construct/internal/external threats; conclusion, declarations and all 52 references; Tables 1-16, Figures 1-7. No appendix.
- Visual inspection performed and extraction gaps resolved: rendered PDF pp. 10, 11, 12 and 14 for Figures 2-7. Embedded figure fonts generate NUL/control characters, including false form feeds, so naïve text-page splitting gives 64 segments although pdfinfo and rendered pagination show 41 pages. Per-page extraction preserved all readable content; images supplied the unreadable figure labels and structure. No exact unverified plotted estimate is used.
- Supplementary material read; unavailable/unread items and their consequence: replication package `https://github.com/Taher-Ghaleb/GHAStudy-EMSE2026` identified, not inspected or executed. Classifier details, unresolved table inconsistencies and effective platform settings are therefore not artifact-verified.
- Full/partial status and reason: **full_read** of the complete v2 preprint, with visual resolution of extraction gaps.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The study analyzes structural complexity, recurring semantic workflow patterns and compliance with recommended practices. GitHub REST selection retains public Java/Python/C++ repositories created by 31 December 2024, not archived or forks, with at least ten stars/watchers and 50 Actions runs. Table 1 (p. 4) lists 7,668 repositories and 27,863 YAML files (1,576/5,749 Java; 4,428/15,394 Python; 1,664/6,720 C++). Collection date and API sampling completeness are not clearly specified. Unparsable files and files without a jobs block are excluded from structural metrics (p. 6), so these metrics do not characterize malformed workflows.

RQ1 uses the full frame; RQ2 and RQ3 use 382 stratified workflows: 222 Python, 84 C++, 76 Java. Two authors independently open-code the sample, reporting 85% agreement and kappa 0.82, then adjudicate and encode labels as regex/action-slug rules (p. 16). A held-out validation is mentioned without its size or accuracy. Ten rules use author-defined severity weights and a separate justifiability annotation (pp. 26-27). Tests include Kruskal-Wallis/Mann-Whitney, chi-square/Fisher, Cliff's delta and Cohen's h; no multiple-comparison correction is used (pp. 35-36). Files from one repository and common templates are not established as independent units.

The design is entirely static. It does not measure runner duration, utilization, hangs, failures, actual tests executed, or consequences of a repair. Environment/hardware and repeated execution trials are not reported because no workflow execution experiment is presented.

## Extracted evidence

**Synthesis use.** Retain semantic sampling, justifiability and applicable-rule denominators as methods. Cache declarations illustrate the need to know preparation intent; timeout omissions illustrate time-limit and effective-default qualifications. These static GitHub Actions findings do not establish Slurm defects or runtime waste. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Compare intent categories as well as full sequences | RQ2, pp. 17-19, Tables 4-5 | In the 382-workflow sample, checkout/setup is a prefix in 151 files (39.5%); only one full sequence crosses the authors' 5% threshold. | Semantic labels and threshold define the result; full-corpus prevalence must not use this sample denominator. | Static corpus observation | Not assigned | Method; Qualification: preserve sample and semantic-unit denominators |
| Resolve delegated and implicit behavior | RQ2, pp. 20-24; Section 6.1, p. 35 | Build tools can embed tests, and reusable workflows hide stages from a caller-only analysis. Administrative workflows may legitimately omit checkout. | Missing an explicit stage is not proof the function is missing or the workflow is defective. | Method limitation / contextual analysis | Not assigned | Method; Qualification: caller-only declarations can omit delegated behavior |
| Preserve applicable-rule denominators | RQ3, p. 28 | The no-cache rule triggers on recognizable install commands; Python violations are 44.6% of 222 files but 77.3% of 128 install-bearing files. | Static command recognition misses delegated installation; fresh-install audits may intentionally omit caching. | Static detector measurement | Preparation and runtime environment (preparation location and repetition) | Method; Qualification: caching applicability depends on installation visibility and fresh-install intent |
| Record defaults alongside explicit timeouts | RQ3, pp. 30-31, Tables 15-16 | The authors classify 96.3% of sampled workflows as missing a job timeout declaration. | The text itself states a 360-minute platform default. This is declaration omission, not an unbounded run or measured six-hour waste. | Static detector measurement | Time requests; Effective submission semantics (valid resolution context) | Method; Qualification: declaration absence differs from an effective platform limit |
| Compliance is an operationalization | RQ3, pp. 26-29, Tables 12-14 | The ten-rule weighted score averages 0.720 (SD 0.101); one of 382 files passes all rules. | Author weights, rule applicability and platform/site policy govern the score; it is not measured quality or security. | Constructed metric | Not assigned | Method; Qualification: compliance weights define a construct, not measured quality |
| Statistical detectability can exceed practical differences | RQ1, p. 15, Table 3; threats, pp. 35-36 | Most pairwise metric effects are negligible; seven selected comparisons have small effects despite very small p-values. | Correlated tests and files; multiple-comparison correction is absent. | Statistical comparison | Not assigned | Method; Qualification: effect size and dependence limit statistical interpretation |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Active/popular public repositories in three languages; syntax failures are removed, and RQ2-RQ3 use only a sample. | Keep frame, sample and malformed-file exclusions distinct; no general workflow or Slurm census. |
| Measurement and comparison | Useful semantic/context distinctions, but static declaration checks cannot support causal claims about defaults, runtime waste or developers' awareness. Rule detection details and held-out accuracy are incomplete. | Treat consequences and explanations as hypotheses; use runtime/site evidence for their evaluation. |
| Dependence and uncertainty | Repository/template dependence and multiple testing are unresolved. Language changes toolchain, workflow role and ecosystem simultaneously. | Do not interpret language contrasts as causal effects or individual files as independent executions. |
| Transparency and reproducibility | Replication link exists, but material internal inconsistencies remain: Table 4 Build Project is 169/382 (44.2%), while Table 6 reports global build presence 57.59%; Table 9's build-without-test and test-without-build counts are not reconciled with those marginals. Java median compliance is 0.795 in Table 12 versus 0.769 in Table 13. Table 16's displayed risk scores do not match its stated normalization. | Avoid reusing disputed counts, exact risk values or quality rankings without artifact reconciliation; differing semantic aggregation may explain some differences but is not documented clearly. |
| Context and transferability | Justifiability and delegated-stage awareness transfer well. GitHub-specific token and runner policies differ from batch sites. | Use effective defaults and workload intent; transfer no warning rates. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: keep static structure separate from executed behavior; stratify by script purpose/toolchain/site; analyze both semantic steps and exact sequences; retain justifiability and applicable-rule denominators.
- What this paper does not establish: wasted runner time, causal effects of documentation/defaults, exploitation, developer intent, or Slurm prevalence/performance effects.
- Tentative information requirement: **script text, resolved data flow, site configuration and workload intent**; measured harm also requires runtime evidence.
- Conflicting or qualifying evidence to preserve: the discussion sometimes calls timeout omission “no timeout limit” despite the stated default. Missing permissions does not identify effective token privilege without repository/organization policy; [official GitHub syntax documentation](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#permissions), checked 2026-10-03, explicitly permits organization restrictions. Rule SEC-03 alternates between branch/tag and branch descriptions, while Table 11 reports much more tag use than its 5.8% warning rate; do not equate those measures.
- Relevant follow-up references (discovery candidates, not already-read evidence): the replication package; *Catching Smells in the Act*; *The Hidden Costs of Automation*; *Resource Usage and Optimization Opportunities in Workflows of GitHub Actions*. Existing records, where present, retain their identity.
- Final inclusion decision and remaining checks: include for transferable sampling, context and measurement lessons; quantitative compliance reuse requires rule/artifact reconciliation. Human validation remains pending.
