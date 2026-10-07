# Learning from, Understanding, and Supporting DevOps Artifacts for Docker

## Identity and relevance

- Authors, year, venue/publication status: Jordan Henkel, Christian Bird, Shuvendu K. Lahiri, and Thomas Reps; ICSE 2020 research paper.
- DOI/arXiv and primary source URL: DOI [10.1145/3377811.3380406](https://doi.org/10.1145/3377811.3380406); [Microsoft Research author copy](https://www.microsoft.com/en-us/research/uploads/prod/2020/03/icse2020-docker.pdf).
- Exact edition, retrieval date, local source path: 12-page ICSE 2020 author PDF, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/binnacle.pdf`.
- Reader and lane: `/root/review_configuration_methods`, AI reader; transferable configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Nested-language parsing, context-sensitive rule representation, and conditional violation denominators inform how to analyze Slurm directives plus shell commands.
- Related reports/shared dataset or study family: DRIVE reuses Binnacle's expert corpus; Shipwright extends its data/tools. These are not independent corpus replications.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 12 PDF pages, sequentially 1–4, 5–8, 9–12, with untruncated extracted text.
- Main sections, appendices, references, tables and figures covered: introduction; data collection; phased parsing, abstraction, mining and enforcement; evaluation; related work; limitations; conclusion; all 40 references; Figures 1–8 and Table 1. No appendix occurs in this edition.
- Visual inspection performed and extraction gaps resolved: PDF pages 4, 5, 7, and 8 checked as rendered images. This resolved the nested AST, the 15 shaded rules selected from Table 1, rule-scope boundaries in Figure 6, and Figure 7's different denominators and broken axes.
- Supplementary material read; unavailable/unread items and their consequence: linked GitHub/Zenodo replication package identified but not downloaded or executed; no missing main-text pages. Artifact reproducibility remains unverified.
- Full/partial status and reason: **full_read**; complete main paper, references, and relevant visual content read.
- Human validation: pending; this record was produced by an AI reader. Parent AI verification has not been recorded for this paper.

## Research question, design, and context

The paper asks how nested languages in Dockerfiles can be represented for analysis, whether useful rules can be learned from expert files, and whether those rules distinguish ordinary from expert corpora. Section 2 (PDF p. 3) starts with roughly 900,000 GitHub repositories created from January 2007 through May 2019 with at least ten stars. Filename filtering produced about 240,000 likely Dockerfiles; about 219,000 were downloaded and parsed, leaving approximately 178,000 unique files after exact SHA-1 deduplication. Separate collections contain roughly 400 Docker-library files and 5,000 industrial files.

The pipeline parses Dockerfile syntax, embedded shell with ShellCheck, and then command-option languages for 50 common commands, covering more than 80% of command invocations (Section 3.1, pp. 3–4). Handwritten command schemas take a reported 15–30 minutes each. String abstraction and tree-association mining recover recurring structures. The rule representation supports ordering and intra/inter-directive scope; the **miner** is narrower, finding local child relationships within directives (Sections 3.3–3.5, pp. 6–7).

Manual examination of merged Docker-library changes yielded about 50 concrete examples and 23 rules. Evaluation retains 15 after support of at least 50 antecedent matches and confidence of at least 75% in the expert corpus (p. 8). Only nine are local and thus eligible for the mining-recall comparison. Experiments use a 12-core, 32-GB Windows 10 machine with Docker; exact versions, repeated-run uncertainty, and runtime benefit of rule compliance are not reported. Units include AST leaves, discovered rules, and conditional rule violations; they must not be interchanged.

## Extracted evidence

**Synthesis use.** Use nested-language parsing, rule scope and antecedent-conditioned denominators to design an analysis. Docker-layer and installation prescriptions supply transfer limits for storage and preparation, while their violation counts remain Docker detector outputs rather than Slurm problem evidence. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Parse embedded languages explicitly | §4.1, pp. 8–9, Figure 7 | After command-option parsing, the mean remaining uninterpretable proportion is 3.7%, with median zero; over 65% of trees have none remaining. | The 3.7% denominator is leaves previously classified as uninterpretable, not all AST leaves; this measures structural availability, not parser correctness. | Measurement | Not assigned | Method; Qualification: structural parsing coverage is not semantic correctness |
| Separate automatic discovery from expert rules | §4.2, pp. 9–10 | Of 26 mined rules, six match the nine eligible expert rules; twelve are syntactic, four are new semantic rules, and four are judged ungeneralizable. | Two-thirds recall is conditional on the small local-rule oracle; “16 new rules” combines syntactic and semantic rules. | Measurement and manual classification | Not assigned | Method; Qualification: local-rule discovery oracle |
| Preserve rule scope | §3.4–3.5, pp. 6–7, Figure 6 | Enforcement can express ordering, child relations, and directive scope. | Mining does not discover the entire expressive rule language. Docker image-layer scope has no automatic Slurm equivalent. | Method description | Not assigned | Method; Qualification: enforcement scope exceeds mining scope |
| Use conditional denominators | §4.3, p. 10 | Mean violation rate across 15 rules is 6.65% in expert files versus 33.15% in the full corpus. | This is an average of per-rule rates among matching antecedents, not a percentage of faulty Dockerfiles. Rules were selected partly for high expert-corpus confidence. | Measurement | Not assigned | Method; Qualification: conditional rule rates, not faulty-file prevalence |
| Context changes prescriptions | §3.2, pp. 5–6, Table 1 | Rules include noninteractive package installation, update-before-install ordering, and layer-specific cache cleanup; two-thirds of the original 23 rules are described as Docker-context-specific. | Their stated benefits are prescriptions/explanations, not experimentally measured improvements. | Prescription and author explanation | Storage and staging; Preparation and runtime environment (preparation location and repetition) | Method; Qualification: Docker-context prescriptions require separate Slurm justification |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concern: star and filename filters, successful parsing, exact rather than semantic deduplication, and a small expert corpus constrain coverage; §6, p. 11 acknowledges noise and non-universality of expert practice. | Use as a Docker analysis example, not representative operational-script prevalence. |
| Measurement and comparison | Concern: rule compliance is a quality proxy; rules are filtered using the expert corpus later compared with ordinary files. | The fivefold contrast is descriptive and partly selection-conditioned, not causal evidence of superior performance. |
| Dependence and uncertainty | Concern: correlated files/rules and possible repository clones; no confidence intervals for the main contrasts. | Do not treat each file, rule, or follow-up paper as independent replication. |
| Transparency and reproducibility | Supported in design: rule table, mining restrictions, corpus construction, and replication link are provided; artifact not executed here. | Method is inspectable; reproducibility remains a separate check. |
| Context and transferability | Supported narrowly: nested grammar and scoped rules transfer; container layers and expert Docker conventions do not. | Rebuild Slurm semantics and validate rule consequences locally. |

## Implication for the Slurm review

- Supported contribution: represent scheduler directives, shell structure, and command options explicitly; distinguish mining coverage from enforcement coverage; record antecedent-conditioned denominators and evaluate useful semantic rules separately from syntax regularities.
- What this paper does not establish: Slurm smell prevalence, actual build-failure probability, job correctness, resource savings, or measured benefit from its prescriptions.
- Tentative information requirement: **script text and resolved shell structure/data flow**; some rule validity additionally needs workload intent and runtime/site semantics.
- Conflicting or qualifying evidence: DRIVE §4.3 describes Binnacle as lacking violation detection, whereas this paper explicitly presents an enforcement engine in §3.5 and evaluates it in §4.3. Whether that later statement concerns released artifact availability is unresolved; do not repeat it as a demonstrated architectural limitation. Expert-corpus selection also qualifies apparent quality separation.
- Relevant follow-up references: Gallaba and McIntosh, *Use and Misuse of Continuous Integration Features*; Sidhu et al., *Reuse (or Lack Thereof) in Travis CI Specifications*; Zhang et al., *An insight into the impact of dockerfile evolutionary trajectories on quality and latency*. These are discovery candidates, not read evidence.
- Final inclusion decision and remaining checks: include as method-transfer evidence; artifact execution, independent annotation, and human validation remain pending.
