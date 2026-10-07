# GLITCH: Automated Polyglot Security Smell Detection in Infrastructure as Code

## Identity and relevance

- Authors, year, venue/publication status: Nuno Saavedra and João F. Ferreira; ASE 2022.
- DOI/arXiv and primary source URL: [10.1145/3551349.3556945](https://doi.org/10.1145/3551349.3556945); [arXiv:2205.14371v3](https://arxiv.org/abs/2205.14371v3).
- Exact edition, retrieval date, local source path: 7 September 2022 author version, 12 pages, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/glitch.pdf`.
- Reader and lane: `/root/review_configuration_methods`, AI reader; transferable configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**, narrowly for a shared configuration representation, rule portability, and detector/oracle evaluation. Security-smell counts are not performance or Slurm evidence.
- Related reports/shared dataset or study family: reuses SLIC's Puppet corpus and SLAC's Ansible oracle files; creates/reannotates other oracles. The 2023 GLITCH demo is a companion. *Do Experts Agree About Smelly Infrastructure?* later examines this oracle and is queued separately for its distinct annotation study.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 12 PDF pages, sequential ranges 1–4, 5–8, 9–12. A tool-output truncation in the first range was repaired by rereading page 2 completely before proceeding.
- Main sections, appendices, references, tables and figures covered: background, intermediate representation, detection, all evaluation subsections, discussion/threats, conclusion, all 28 references; Figures 1–3 and Tables 1–14. No appendix.
- Visual inspection performed and extraction gaps resolved: rendered pp. 4, 6, and 8 checked for the representation's hierarchy, rule formula structure, and accuracy-table alignment/undefined entries.
- Supplementary material read; unavailable/unread items and their consequence: Figshare replication package `10.6084/m9.figshare.19726603.v2` and GitHub implementation identified, not downloaded/executed. No missing main text; actual parser coverage and annotation files remain unaudited.
- Full/partial status and reason: **full_read**; all text, references, and relevant visuals covered.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

GLITCH asks whether a shared representation can support security-smell rules across Ansible, Chef, and Puppet, how it compares with SLAC/SLIC, and how often detectors report those smells. The representation maps projects/modules, script blocks, tasks/resources, attributes, variables, comments, and conditions into a common hierarchy (§3, p. 4). A `has_variable` flag distinguishes literal values from references. Rules traverse nodes independently: preceding nodes do not affect later-node analysis (§4, p. 4). Thus this edition does not implement general inter-command data flow, ordering verification, or execution semantics; those are future extensions (§6.2, p. 11).

The prevalence corpus contains 196,755 files from 1,413 repositories, totaling 12,281,251 lines (§5.2, pp. 5–7). New Ansible/Chef collections retain repositories created in 2012–2022 with at least 11% IaC files, two commits per month, ten contributors, and no repository clone. Puppet data largely comes from earlier work. Three accuracy oracles contain 81 Ansible, 80 Chef, and 80 Puppet files. Chef/Puppet selection is detector-guided to enrich underrepresented categories, not a simple random prevalence sample. Three raters per language, including the first author, independently label files without seeing detector locations; labels supported by at least two raters are retained. The Ansible oracle is reannotated because earlier reported totals did not match (§5.2.2, pp. 5–6).

The comparison includes configurations mimicking baseline keywords and improved keywords. Precision/recall are reported per category, plus file-level “No smell” classification; the displayed averages include that latter row and omit undefined entries. No separate held-out tuning set is described. Frequency metrics are reports per KLOC and files with at least one report. Five timing runs per tool/dataset execute concurrently in separate containers on a Debian 10 server with reported Xeon E5-2630 v2 processors and 64 GB RAM (§5.4.4, p. 10).

## Extracted evidence

**Synthesis use.** Use the shared representation, category-specific evaluation and rater-disagreement design as method evidence. Security reports and analysis throughput have no defensible direct assignment to a Slurm performance family, and the node-local model leaves execution semantics outside its evaluated scope. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Separate parsing from shared rules | §3–4, p. 4, Figures 2–3; Table 3, p. 6 | Shared attributes and variable-reference markers permit the same rule implementations across three languages. | Rules remain heuristic and node-local; general semantic equivalence is not established. | Method description | Not assigned | Method; Qualification: shared representation with node-local semantics |
| Avoid treating a variable as an empty literal | §5.3.2, p. 7; Table 9, p. 8 | Chef empty-password precision rises from 0.00 for SLAC to 1.00 for GLITCH; recall is 0.75 on four oracle occurrences. | A very small category illustrates a representation benefit, not universal accuracy. | Measurement and author explanation | Not assigned | Method; Qualification: small-category representation comparison |
| Preserve category-specific accuracy | Tables 8–10, p. 8 | Improved hard-coded-secret precision is 0.42, 0.20, and 0.14 for Ansible, Chef, and Puppet. | Aggregate averages conceal substantial false-positive risk in a dominant reported category. | Measurement | Not assigned | Method; Qualification: preserve per-category false-positive risk |
| Do not equate majority labels with unanimity | §5.2.2, p. 6; Table 7, p. 7 | All three raters agree on 12.7%, 20.3%, and 16.5% of considered Ansible/Chef/Puppet subjects; at least two agree on 99.1%, 93.9%, and 95.1%. | Subjects are lines where any rater reported a smell; “none” is a possible label. No chance-corrected agreement statistic is provided. | Annotation measurement | Not assigned | Method; Qualification: majority labels are not unanimous agreement |
| Report portability cost by language | §5.4.4, p. 10, Table 14 | GLITCH is 9.14–32.07 times faster on Chef/Puppet datasets but takes 1,668 versus 797 seconds on Ansible. | Five concurrent runs and different parser/process behavior; detector throughput is not configured-system performance. | Measurement | Not assigned | Method; Qualification: analyzer performance and language-specific cost |
| Treat prevalence as uncertain detector output | §5.4–6.1, pp. 8–11 | Authors acknowledge many reports in dominant hard-coded-secret and suspicious-comment categories may be false positives. | Corpus totals are not independently validated vulnerability prevalence. | Author qualification | Not assigned | Method; Qualification: uncertain detector reports are not validated prevalence |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concern: curated open-source populations and detector-enriched small oracles; dataset reuse is explicit. | Neither oracle nor corpus supports Slurm prevalence or independent cross-paper replication. |
| Measurement and comparison | Concern: keyword tuning lacks a reported held-out test; averages mix smell-category and no-smell file classification and different supported categories. | Compare matched per-rule results and retain undefined/non-applicable categories separately. |
| Dependence and uncertainty | Concern: majority agreement is not consensus; confidence intervals and repository dependence adjustments are absent. | Preserve annotation disagreements and avoid treating a majority oracle as unquestionable truth. |
| Transparency and reproducibility | Supported: explicit representation/rules, sampling criteria, and packaged artifacts; earlier inaccessible oracle data are disclosed. | Useful design reference; package completeness and rerun remain unverified here. |
| Context and transferability | Supported narrowly for representation/rule separation and oracle construction. Scope limitations are explicit in §6.3. | Slurm directives, shell expansion, ordering, and site defaults require additional semantics. |

## Implication for the Slurm review

- Supported contribution: separate language adapters from rules, preserve variable references, use explicit unsupported/non-applicable states, and retain rater-level disagreement and per-category detector accuracy.
- What this paper does not establish: Slurm defects, performance-smell frequencies, resource savings, or sufficiency of node-local pattern matching for shell execution.
- Tentative information requirement: **script text and a structured representation** for evaluated rules; resolved data flow, site configuration, workload intent, and runtime evidence are additional Slurm requirements, not evaluated capabilities here.
- Conflicting or qualifying evidence: later expert-oracle reanalysis is queued; do not describe the original oracle's majority agreement as unanimity. Some prose calls the Ansible/Chef baseline SLIC, while tables correctly distinguish SLAC; use table identities.
- Relevant follow-up references: *Practical Fault Detection in Puppet Programs* and *Asserting Reliable Convergence for Configuration Management Scripts*, discovery candidates for ordering/idempotence methods.
- Final inclusion decision and remaining checks: include for a concrete cross-language analysis and annotation method, not the security catalog. Human validation and artifact/oracle audit remain pending.
