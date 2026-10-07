# Smelly Variables in Ansible Infrastructure Code: Detection, Prevalence, and Lifetime

## Identity and relevance

- Authors, year, venue/publication status: Ruben Opdebeeck, Ahmed Zerouali, Coen De Roover; MSR 2022.
- DOI/arXiv and primary source URL: [10.1145/3524842.3527964](https://doi.org/10.1145/3524842.3527964); [author laboratory PDF](https://soft.vub.ac.be/Publications/2022/vub-tr-soft-22-09.pdf).
- Exact edition, retrieval date, local source path: 12-page accepted author preprint with placeholder DOI; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/smelly-variables.pdf`. Repository download returned 403; laboratory copy supplies the complete main text.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Models resolved variable definitions and values separately, relevant to tracing resource and environment settings through configuration layers into job scripts.
- Related reports/shared dataset or study family: uses the Andromeda Ansible Galaxy dataset and the authors’ evolving Ansible program-dependence representation; related to GASEL. Corpus reuse is not independent replication.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 12 PDF pages, 1–4, 5–8, then 8–12; the repeated p. 8 repairs output truncation in the combined display.
- Main sections, appendices, references, tables and figures covered: introduction; Ansible variables/expressions; dependence-graph construction and Algorithm 1; six rules; empirical design/results; discussion; validity; technical limitations; related work; conclusion; acknowledgments; all 43 references; Tables 1–5 and Figures 1–13. No bound appendix.
- Visual inspection performed and extraction gaps resolved: PDF pp. 7–9 inspected for validation counts, prevalence denominators, co-occurrence diagram and survival curves/confidence bands.
- Supplementary material read; unavailable/unread items and their consequence: [replication package](https://doi.org/10.6084/m9.figshare.18819074) not inspected; graphs, implementation and historical matching not independently reproduced.
- Full/partial status and reason: **full_read** of the author preprint; external artifact unread.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The paper asks whether semantic analysis can detect six variable smells and characterize their precision, prevalence, co-occurrence and lifetime. Ansible combines precedence across scopes with lazy expression evaluation: one lexical definition can yield different values at different uses. The program dependence graph therefore distinguishes lexical-definition versions from abstract-value versions, represents task ordering and conditional definitions, and tracks expressions’ data dependencies (§2–4, pp. 2–6). A documented allowlist classifies expression purity; unknown filters are treated as impure. Rules flag unsafe reuse, unconditional or ineffectual overrides, and unnecessarily high-precedence definitions. Some conditional definitions and dynamic file inclusions are approximated or ignored.

After excluding 231 multi-role repositories and 3,438 forks, the study analyzes 21,931 roles and constructs 629,073 snapshot graphs (§5.1, p. 6). Repeated detections count as one smell when type and lexical definition match across commits. Twenty detections per smell are manually checked against the rule, explicitly excluding developer intent from this oracle. Historical disappearance supplies a removal event; surviving detections are censored in Kaplan–Meier analysis. No developer survey, execution-based correctness test, recall estimate, comparative detector benchmark or runtime-performance improvement is reported.

## Extracted evidence

**Synthesis use.** Use separate lexical definitions and effective values, diagnostic-contract checks and censored histories as methods. Ansible precedence supplies an effective-resolution analogy, with intentional overrides retained as valid-context qualifications. Rule-match precision and historical counts provide no Slurm defect or allocation-waste evidence. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Resolve values under the actual language semantics | §2–3, pp. 2–5, Figs. 1–3, Algorithm 1 | Lazy impure expressions or changed upstream definitions can change a value without changing its lexical definition. High-precedence assignments can defeat apparently local overrides. | These are Ansible semantics; Bash and Slurm require their own models. | Semantic model and examples | Effective submission semantics (resolution mechanism) | Method; Qualification: language-specific evaluation time and precedence determine effective values |
| Validate the declared diagnostic contract | §5.2, p. 7, Table 3 | Correct rule matches are 17, 20, 16, 17, 20 and 20 out of 20 for the six rules. | Intentional overrides still count as true positives; this is rule precision, not confirmed-bug precision. Small stratified samples do not estimate recall. | Manual validation | Not assigned | Method; Qualification: intent-blind rule matching is not confirmed-bug precision |
| Keep units and populations explicit | §5.2, p. 7, Table 4 | 31,334 unique historical instances affect 4,260/21,931 roles (19.4%); 21,934 remain in latest snapshots. | Table 4 percentages use the 4,260 affected roles, not all roles. Detector limitations propagate into prevalence. | Corpus measurement | Not assigned | Method; Qualification: historical instances, latest instances and affected roles differ |
| Co-occurrence does not identify causation | §5.2, pp. 7–8, Figs. 7–8 | 43,255/109,719 smelly snapshots (39.4%) contain multiple categories, across 1,334 projects. | The p. 8 findings box incorrectly calls 39.4% a role percentage; use the explicit snapshot denominator. Proposed causal linkage is not experimentally established. | Association and reviewer qualification | Not assigned | Method; Qualification: preserve snapshot denominator and noncausal co-occurrence |
| Handle incomplete histories and removal carefully | §5.2, pp. 8–9, Fig. 10; §7, p. 10 | Estimated median survival is 26.7 months overall; high-precedence smells persist longer than the other categories. | Removal can mean deleted code, so authors describe survival as a lower bound. Log-rank comparisons use a multiple-comparison correction. | Censored historical analysis | Not assigned | Method; Qualification: censor survivors and distinguish deletion from repair |
| A syntactic workaround can still be intentional | §6, pp. 9–10, Figs. 11–13 | Some high-precedence inclusions modularize definitions; some overrides support dependency injection. Historical fixes illustrate real defects in particular cases. | Examples of fixes do not validate every rule as a bug or prove net maintenance benefit. | Qualitative interpretation | Effective submission semantics (valid resolution context) | Method; Qualification: intentional precedence and overrides can implement modularization or dependency injection |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Large Galaxy-role corpus, filtered forks; excludes other distribution channels and other Ansible components. | No transfer of percentages to Slurm, playbooks or all IaC. |
| Measurement and comparison | Explicit semantic rule oracle is useful, but only 120 detections checked and no recall or matched baseline. | Keep rule correctness, intent and operational consequence as separate labels. |
| Dependence and uncertainty | Many snapshots per role; lexical-definition matching deduplicates occurrences. Survival accounts for censoring but not all interpretive ambiguities. | Do not count commits as independent projects or interpret disappearance as a verified repair. |
| Transparency and reproducibility | Rules, algorithm, limitations and artifact link are supplied. Reviewer found a snapshot/role denominator mismatch. | Cite explicit counts and locations; artifact execution remains pending. |
| Context and transferability | Precedence/dataflow modeling is directly relevant to layered job configuration. Handlers, dynamic includes and conditional resolution remain incomplete (§8). | Preserve unsupported/unknown states and document which configuration sources were resolved. |

## Implication for the Slurm review

- Supported contribution: track configuration provenance and effective values; validate diagnostics against both rule semantics and user intent; deduplicate histories and censor surviving warnings.
- What this paper does not establish: Slurm smell prevalence, a relationship to allocation waste, or that every matched rule warrants blocking submission.
- Tentative information requirement: **variable definitions, evaluation time, scope/precedence, dependencies, conditional paths and included files**, plus runtime or user-intent evidence for ambiguous cases.
- Conflicting or qualifying evidence: semantic detail improves beyond token matching, but missing handlers/dynamic includes and conservative purity produce both missed cases and false alarms; GASEL and Andromeda are related evidence.
- Relevant follow-up references: *Testing Idempotence for Infrastructure as Code* and *Test Suite Reduction in Idempotence Testing of Infrastructure as Code*; discovery only.
- Final inclusion decision and remaining checks: include for variable semantics and diagnostic-validation design; artifact audit and human validation pending.
