# Polyglot Code Smell Detection for Infrastructure as Code with GLITCH

## Identity and relevance

- Authors, year, venue/publication status: Nuno Saavedra, João Gonçalves, Miguel Henriques, João F. Ferreira and Alexandra Mendes; ASE 2023 tool report, proceedings pp. 2042-2045. The [University of Lisbon record](https://researchportal.ulisboa.pt/en/publications/polyglot-code-smell-detection-for-infrastructure-as-code-with-gli/) confirms the proceedings identity.
- DOI/arXiv and primary source URL: [10.1109/ASE56229.2023.00162](https://doi.org/10.1109/ASE56229.2023.00162); [arXiv:2308.09458v1](https://arxiv.org/abs/2308.09458v1), [primary PDF](https://arxiv.org/pdf/2308.09458v1).
- Exact edition, retrieval date, local source path: four-page arXiv author edition, submitted 18 August 2023; retrieved and read 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/glitch-demo-companion.pdf`. The publisher edition was not compared. A DOI-resolver browser attempt failed; this did not prevent the complete author-edition reading.
- Reader and lane: `/root/reassess_eligibility`, AI reader; configuration-analysis methods eligibility reassessment.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Adapter/rule separation, explicit technology exceptions, and analysis of detector disagreements inform review questions 2 and 4. No Slurm or performance occurrence is established.
- Related reports/shared dataset or study family: extends [GLITCH 2022](methods-glitch.md), retaining its intermediate-representation lineage and explicitly reusing its three corpora. The new design/implementation-smell comparison is incremental evidence in that family, not an independent replication of the security-smell experiment. The demo reports 196,756 scripts and 12,281,383 LOC where the existing 2022 extraction reports 196,755 and 12,281,251; this small unexplained difference does not establish a new independent corpus.
- Screening history and reassessment: initially excluded after abstract/tool-page screening because no distinct independent empirical study was established. Full-text reassessment replaces that decision: substantive method extensions qualify under the protocol without requiring an independent study. The earlier exclusion remains screening history, not a full-text decision.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all four PDF pages, sequentially 1-4 in one untruncated text extraction; `pdfinfo` confirms four pages.
- Main sections, appendices, references, tables and figures covered: introduction; intermediate language, rule visitors, implementation/usage and adapter extension; evaluation; related work; conclusion/future work; acknowledgments; all ten reference entries; Figures 1-4 and Table I. No appendix is present.
- Visual inspection performed and extraction gaps resolved: all four pages rendered and inspected. Figures 2-3 confirm the hierarchy and language-specific names; Figure 4 shows the technology-specific rule hook; Table I's directional comparison headings and non-applicable cells were checked visually.
- Supplementary material read; unavailable/unread items and their consequence: the linked [replication container/package](https://doi.org/10.6084/m9.figshare.21407058.v1), implementation, wiki and demonstration video were identified but not downloaded, audited or executed. Coverage is of the complete paper, not the artifacts or claimed current tool behavior.
- Full/partial status and reason: **full_read** of the stated edition; no missing main-text pages.
- Human validation: pending; this record and its passage coding were produced by an AI reader.

The method on pp. 1-2 extends the representation for nested attributes/variables and adds Docker/Terraform parsers. The experiment on pp. 3-4 matches warnings by path, category and location, manually reconciling differing line numbers. Page 4 explicitly leaves a design-smell oracle and control/data-flow extensions for future work, restricting the abstract's broad accuracy language.

## Research question, design, and context

The report presents an extensible detector across Ansible, Chef, Docker, Puppet and Terraform. Language adapters produce a shared hierarchy; visitor methods inspect its components, with configurable keywords and technology-specific checks where a uniform rule is insufficient. The extension adds nine design/implementation-smell detectors to the earlier security-smell implementation. Support for Docker/Terraform is described, but this paper does not evaluate their detection accuracy.

The preliminary comparison uses detector-positive sampling from the earlier corpora: 20 files per considered smell, yielding 80 Puppet and 160 Chef files. It compares GLITCH with Puppeteer and Schwarz et al.'s tool. A warning match uses file path, category and location, with manual inspection where line numbers differ. Table I reports, for each direction, the percentage of one tool's warnings also identified by the other; it is not an independently labeled accuracy oracle. There is no Ansible comparator for these categories, no negative-file population, no reported confidence intervals and no performance timing or Slurm environment. Files may contribute several smells; the paper does not establish independent observations across files or repositories.

## Extracted evidence

**Synthesis use.** Retain this distinct report for detector architecture and evaluation qualifications. All propositions are **Not assigned** to a Slurm practice family because their support is for general analysis design, not a demonstrated instance of any cataloged batch-job practice. The shared GLITCH corpus and repeated security-accuracy statements must not supply a second independent study count.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Preserve common structure while exposing language exceptions | §II-A-C, pp. 1-3, Figures 2-4 | Parsers map languages into a common representation; configurable visitors can select technology-specific checks. This edition adds nested constructs and Docker/Terraform adapters. | Architecture is described; language coverage is not proof of semantic equivalence or accuracy for every adapter. | Method description | Not assigned | Method |
| Make rule boundaries explicit | §I, pp. 1-2, Figure 1 | Two existing long-statement checks differ at exactly 140 characters: one includes the boundary and the other excludes it. | A concrete inconsistency in one style rule, without a measured operational consequence. | Illustrative comparison | Not assigned | Method |
| Compare warnings with a defined identity | §III, pp. 3-4 | The comparison matches path, category and location, then manually reconciles equivalent detections with different line numbers. | Selected detector-positive files; matching rules and reconciliation can affect apparent overlap. | Evaluation method | Not assigned | Method |
| Tool overlap is not precision or recall | Table I, p. 3; §V, p. 4 | Table I measures directional warning overlap; the conclusion says a design-smell oracle remains future work. | Agreement can include shared errors; novel warnings can be correct or incorrect. The earlier security-accuracy study is separately cited. | Measurement definition and author limitation | Not assigned | Qualification |
| Representation omissions and policy choices explain disagreements | §III, p. 4; Table I, p. 3 | Hash values represented as strings lose alignment detail; conditional blocks cause some GLITCH false positives; different variable and multiline-string handling changes matches. | Authors inspect selected discrepancies; this is not a complete false-positive or false-negative census. | Author explanation of inspected cases | Not assigned | Qualification |
| New report, dependent empirical frame | §I, p. 1; §III, p. 3 | The design-smell experiment draws on the same three corpora as the 2022 study, while the new comparison uses 80 Puppet and 160 Chef files. | New analysis questions and results do not make the underlying corpus independent. No new Docker/Terraform experiment is reported. | Study-design description | Not assigned | Qualification |
| Control and data flow remain outside this evaluated extension | §V, p. 4 | Adding control/data-flow information and constructing design-smell oracles are future work. | Shell expansion, submission overrides and site semantics therefore require additional Slurm-specific work. | Author-stated boundary; transfer inference | Not assigned | Qualification |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concrete detector-extension method; the experimental subset is enriched for reported smells and reuses prior data. | Eligible method report; no population prevalence or independent security-study replication. |
| Measurement and comparison | Directional overlap is explicit and differs from correctness. Some discrepancy explanations identify true/false positives, but there is no complete independent oracle. | Retain matching and boundary-design lessons; do not label Table I as precision/recall. |
| Dependence and uncertainty | Same framework/corpora as 2022; repeated security-evaluation claims and unresolved corpus-count difference. No uncertainty intervals. | Keep one GLITCH empirical family and distinguish this extension's new comparison from repeated claims. |
| Transparency and reproducibility | Adapter/visitor interfaces, dependency packages and replication links are supplied; artifacts were not audited. | Design is inspectable, but runnable coverage, reconciliation scripts and exact dependency behavior remain unverified. |
| Context and transferability | IaC style/security checks are different from batch-resource and execution checks; control/data flow is future work. | Transfer architecture and evaluation design only. Style-rule consistency alone establishes no performance benefit. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: explicit rule boundaries, shared parsing/representation interfaces, technology exceptions and reconciled warning identities are relevant detector-design practices.
- What this paper does not establish: Slurm smell occurrence, runtime or resource savings, representative warning prevalence, validated design-smell precision/recall, or independent replication of GLITCH 2022.
- Tentative information requirement: **script text and a structured representation** for the described checks; resolved data flow, site configuration, workload intent and runtime evidence would be additional requirements for many Slurm rules.
- Conflicting or qualifying evidence to preserve: data-flow extension and oracle construction remain future work; representation losses can create misses or false positives; metadata corpus totals differ slightly from the earlier report.
- Relevant follow-up references: the cited GASEL, Rehearsal and Puppet fault-detection studies already have their own review records; no new candidate discovery or artifact execution was performed here.
- Final inclusion decision and remaining checks: **include as a distinct full-read transferable-method report in the GLITCH family**. Preserve the abstract-screening exclusion as history. Human eligibility/claim validation, artifact audit and optional publisher-edition comparison remain pending.
