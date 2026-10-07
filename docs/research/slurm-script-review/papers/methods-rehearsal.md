# Rehearsal: A Configuration Verification Tool for Puppet

## Identity and relevance

- Authors, year, venue/publication status: Rian Shambaugh, Aaron Weiss, Arjun Guha; PLDI 2016, pp. 416–430.
- DOI/arXiv and primary source URL: [10.1145/2908080.2908083](https://doi.org/10.1145/2908080.2908083); [author-hosted proceedings PDF](https://weiss.city/pubs/pldi16-rehearsal.pdf). arXiv:1509.05100 is an alternate version, not separately counted.
- Exact edition, retrieval date, local source path: 15-page PLDI proceedings copy, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/rehearsal.pdf`.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. State semantics, dependency ordering, commutativity and idempotence inform soundness boundaries for job preparation and repeated execution.
- Related reports/shared dataset or study family: Rehearsal preprint and proceedings are one paper; later Puppet trace analysis addresses a different method and exposes Rehearsal’s arbitrary-shell limitation.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 15 PDF pages, 1–5, 6–10, 11–15, untruncated; printed pages 416–430.
- Main sections, appendices, references, tables and figures covered: motivation and core Puppet syntax; resource graph/file-state semantics; all determinacy transformations, lemmas and theorem statements; invariants/idempotence; evaluation; related work; limitations; conclusion; acknowledgments and all 31 references; Figures 1–13. No appendix bound into this PDF.
- Visual inspection performed and extraction gaps resolved: p. 12/printed 427 inspected for Figures 11–13, timeout labels, graph legends and synthetic scaling. Formal expressions were present in extraction; no independent proof verification claimed.
- Supplementary material read; unavailable/unread items and their consequence: paper links source, benchmark scripts and technical appendix at `http://plasma.cs.umass.edu/rehearsal`; not inspected. Full proofs/artifact remain unaudited; main paper complete.
- Full/partial status and reason: **full_read** of the proceedings paper, excluding external technical appendix and artifact.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

Rehearsal checks whether every allowed resource ordering produces the same result for each initial filesystem, then checks idempotence and invariants (§3–5, PDF pp. 4–11). It expands Puppet abstractions into a dependency graph and compiles resources into a finite-state filesystem language. The language has creation/removal/copying, conditionals and errors, but no arbitrary loops or shell execution. Packages become file lists obtained from operating-system metadata. Counterexample states are encoded for Z3. A specialized commutativity analysis recognizes safe shared directory creation; graph/resource pruning reduces permutations and paths. Determinism alone permits consistent errors and different results on different initial states.

The empirical evaluation uses 13 selected GitHub/Forge configurations without `exec` (§6, PDF pp. 11–12). Manual inspection identifies six nondeterministic and seven deterministic examples; one discovered bug was previously unknown. Authors repair the nondeterministic examples and check that the results are deterministic and idempotent. Scala/Z3 runs on a quad-core 3.5-GHz Intel i5 with 8-GB RAM, averaging ten repetitions. Ablations remove commutativity or pruning; synthetic interfering resources test unfavorable scaling. Package-list fetching is excluded from timings because queries are cached. No random corpus prevalence study, developer-acceptance study, complete real-Puppet semantic oracle or measured application-performance benefit is supplied.

## Extracted evidence

**Synthesis use.** Use modeled dependency order, commutative safe cases and exact property definitions as verification methods for lifecycle analysis. Checker ablations and stress cases concern analysis cost; the finite Puppet model supplies no guarantee for arbitrary Slurm shell commands, successful execution or recovery after interruption. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Missing and unnecessary ordering both matter | §2.2, PDF pp. 3–4, Fig. 3 | Missing dependencies can create errors or silent state differences; arbitrary total ordering can create composition cycles. | Examples establish mechanisms, not their frequency. | Constructed examples | Steps and lifecycle | Method; Qualification: both missing order and unnecessary total order can conflict with intended composition |
| Express the exact verified property | §4, PDF p. 7; §8, p. 14 | Determinism maps each input state to one result, possibly error. Algorithms are sound/complete relative to their modeled resources. | This is neither guaranteed success nor identical outcomes across different machines. | Formal claim and stated boundary | Not assigned | Method; Qualification: determinism is model-relative and can consistently produce an error |
| Commutativity needs semantic detail | §4.3, PDF pp. 8–9, Fig. 9 | Idempotent directory creation may safely overlap where ordinary read/write-set conflict checks are too conservative. | Arbitrary writes and reads still need stronger checks. | Analysis design | Steps and lifecycle | Method; Qualification: semantic commutativity can justify apparent conflicts |
| Optimizations materially affect checker cost | §6, PDF p. 12, Fig. 11 | With commutativity and file pruning all 13 benchmarks finish below two seconds; without commutativity four exceed ten minutes. | Package metadata retrieval excluded; means of ten runs on selected supported examples. | Ablation measurement | Not assigned | Method; Qualification: selected checker ablation excludes metadata retrieval |
| Favorable examples do not bound worst-case scaling | §6, PDF p. 12, Fig. 13 | A synthetic case with six interfering resources exceeds two minutes. | Authors explain a realizable conflicting-package construction; ordinary duplicate file resources alone are rejected by Puppet. | Synthetic stress test | Not assigned | Method; Qualification: adverse synthetic analysis scaling |
| Model fidelity constrains applicability | §8, PDF p. 14 | Arbitrary `exec` scripts are unsupported; package post-install scripts can create unlisted files; platform choice changes semantics. | Extending language expressiveness alone does not validate resource models. | Author limitation | Not assigned | Method; Qualification: unsupported shell and incomplete resource models constrain guarantees |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concern: 13 deliberately supported configurations and known bug mix. | No prevalence inference or broad coverage claim. |
| Measurement and comparison | Useful optimization ablations and adverse synthetic case; runtime excludes package fetching. Dynamic prototype comparison is not a matched general detector benchmark. | Compare complete end-to-end costs and coverage before choosing an approach. |
| Dependence and uncertainty | Ten repetitions concern timing; fixed/faulty variants share configurations. No confidence intervals reported. | Do not treat repetitions or repaired variants as independent deployments. |
| Transparency and reproducibility | Semantics and theorem statements are explicit; source and external appendix offered but not checked here. | Formal guarantee is reported, not independently proven by this review. |
| Context and transferability | Strong analogy for resource ordering and repeatable preparation; Slurm launches involve opaque commands and distributed state. | A finite model needs explicit supported operations, unknown effects and site metadata. |

## Implication for the Slurm review

- Supported contribution: specify operational properties before defining smells; preserve commutative cases; distinguish deterministic execution, successful execution and idempotence; declare model boundaries.
- What this paper does not establish: analysis of arbitrary Bash, Slurm correctness/prevalence, guaranteed convergence under failures, or benefits for running-job performance.
- Tentative information requirement: **resolved dependency graph, modeled command effects, package/site configuration and initial-state assumptions**; runtime evidence for unsupported commands.
- Conflicting or qualifying evidence: later trace analysis handles arbitrary command effects for an observed execution, while Rehearsal reasons across modeled initial states. Neither coverage guarantee subsumes the other without qualifications.
- Relevant follow-up references: *Testing Idempotence and Convergence for Infrastructure as Code*; *ConfValley*; discovery candidates only.
- Final inclusion decision and remaining checks: include for semantic property checking and limitations; external appendix, package-model fidelity and human validation pending.
