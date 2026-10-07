# Your Build Scripts Stink: The State of Code Smells in Build Scripts

## Identity and relevance

- Authors, year, venue/publication status: Mahzabin Tamanna, Yash Chandrani, Matthew Burrows, Brandon Wroblewski, Laurie Williams, Dominik Wermke; 2025 author preprint.
- DOI/arXiv and primary source URL: [arXiv:2506.17948v4](https://arxiv.org/abs/2506.17948v4), dated 2025-10-31. No separate publisher edition verified.
- Exact edition, retrieval date, local source path: 13-page arXiv fourth revision, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/build-script-smells.pdf`.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**, narrowly and with substantial appraisal concerns. Build-script detector validation against independent raters informs warning-oracle design; path, version and error-handling categories suggest questions for job-configuration analysis. Generic style/security counts and AI-review methods are outside this inclusion.
- Related reports/shared dataset or study family: Sniffer study; arXiv revisions are one paper. This record does not independently replicate its dataset or LLM-assisted taxonomy.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 13 PDF pages, 1–4, 5–8, 9–13, untruncated.
- Main sections, appendices, references, tables and figures covered: introduction/background; issue and script collection; taxonomy discovery; all smell descriptions; Sniffer architecture; author and student evaluations; prevalence/co-occurrence; mitigation; ethics; validity; conclusion; acknowledgments; all 96 references; Tables I–V and Figures 1–2. No bound appendix.
- Visual inspection performed and extraction gaps resolved: pp. 5–7 and 10 inspected for taxonomy coverage, image-only annotated Maven example, oracle metrics, occurrence table and directional heatmap.
- Supplementary material read; unavailable/unread items and their consequence: [dataset/tool materials](https://doi.org/10.6084/m9.figshare.29203973) not inspected. Prompts, codebook, rule implementations and rater labels remain unaudited.
- Full/partial status and reason: **full_read** of this preprint; external materials unread.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The study asks which smells occur in Maven, Gradle, CMake and Make scripts, and how frequently its detector finds them. Issue searches yield 7,104 unique issues; two authors code 800 randomly selected issues and then 1,200 prioritized by low Jaccard similarity, stopping at claimed saturation (§III, pp. 3–4). A separate 2,134-script collection supports LLM-assisted taxonomy discovery; manual review of 100 scripts informs model selection. Findings merge into 13 categories. Those discovery procedures are documented as potential bias sources, not recommended as an AI review method.

Sniffer implements 42 heuristic detectors with XML parsing, regex extraction and a Make database/line-scanner fallback (§IV.A, pp. 6–7). Dependency metadata queries assist version checks. Validation compares outputs with two authors on 100 scripts and with 20 graduate students on 72 scripts; at least two students independently rate each script, using the study’s codebook. Student agreement is reported as κ=0.63. The larger scan covers 5,882 scripts; collection excludes repositories already used during discovery and duplicates. Outcomes are warning labels and code metrics, not execution failures, runtime measurements, developer acceptance or verified repair effects.

## Extracted evidence

**Synthesis use.** Retain this preprint narrowly as a low-confidence detector/oracle comparison and a source of contextual questions about runtime dependencies and failure handling. Its heuristic recommendations provide no validated Slurm rules or performance benefit. Conflicting aggregate counts remain unresolved; generic style/security and AI-review claims do not support a Slurm family. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| External raters change apparent detector quality | §IV.B–C, p. 7, Table III | Reported average precision/recall/F1 are .89/.88/.883 against author labels and .83/.81/.819 against the student oracle. | Different script samples and rater populations confound a causal attribution to independence. Neither oracle validates operational harm. | Two annotation comparisons | Not assigned | Method; Qualification: author and external-rater comparisons use different samples |
| Configuration-sensitive rules need contextual checks | §III.B, pp. 5–6; §IV.A, p. 6 | Categories include absolute paths, inconsistent or missing versions and continuing after errors; parsers vary by build language. | Inherited versions are explicitly acknowledged; complete cross-file resolution is not established. Rule details are external. | Proposed taxonomy and implementation design | Preparation and runtime environment (runtime compatibility); Steps and lifecycle | Method; Qualification: inherited versions and error policy require context beyond heuristic labels |
| Preserve measurement boundaries | §V, p. 8, Table IV; §IX, p. 11 | Table IV lists 913+634+443+2,887 repositories, totaling 4,877, and 5,882 scripts. | Conclusion instead says 4,227 repositories. Search selection and collection date are insufficiently detailed for a representative prevalence claim. | Corpus description and discrepancy | Not assigned | Method; Unresolved: repository totals conflict and the sampling frame is incompletely specified |
| Reconcile aggregate numbers before reuse | Abstract, p. 1; Table V, p. 10 | Abstract reports 1,214 Gradle occurrences and 10,895 overall; Table V’s 13 Gradle counts sum to 1,261 (reviewer arithmetic). | Difference is 47, the hardcoded-credential count, but its cause is not established. Do not silently repair or pool totals. | Source consistency check | Not assigned | Method; Unresolved: occurrence aggregates conflict without an established cause |
| Agreement after discussion is not initial reliability | §III.A.3, p. 4 | CWE mapping κ=1.0 is reported after conflict resolution. | Consensus does not measure independent pre-reconciliation agreement. Mapping empty XML elements to external-entity weakness does not itself establish that failure mechanism. | Appraisal of labeling procedure | Not assigned | Method; Qualification: post-discussion consensus is not initial annotation reliability |
| Association and recommendations lack causal evaluation | §V.B–VI, pp. 8–10, Fig. 2 | Directional co-occurrence divides joint presence by the row smell’s presence; mitigation recommendations include changing paths, pinning versions and failing on errors. | Conditional proportions depend on base rates and language mix. No intervention measures reliability or performance improvement. | Descriptive association and recommendations | Preparation and runtime environment (runtime compatibility); Steps and lifecycle | Method; Qualification: version and failure-policy prescriptions have no causal intervention validation |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Specific build scripts are relevant adjacent configuration artifacts; broad GitHub search has unspecified ordering/coverage and unequal ecosystem sizes. | Use only methodological lessons, not population estimates or universal best practices. |
| Measurement and comparison | Independent student labeling is useful; heuristic rules, recovery parsing and incomplete context can alter warning meaning. No execution oracle or detector baseline. | Slurm rules need explicit semantic contracts and operational validation beyond annotation agreement. |
| Dependence and uncertainty | Scripts cluster within repositories; oracle includes deliberately mixed smelly/clean cases. Confidence-interval computation and precise target metric are unclear. | Do not interpret stated narrow intervals as demonstrated generalization. |
| Transparency and reproducibility | Artifact link and design details exist, but totals conflict. Table V also contradicts p. 8’s claim that credentials occur below .1% outside Maven: Gradle is .074 and Make .056 as proportions. | Low confidence in aggregate numerical synthesis until artifact reconciliation. |
| Context and transferability | Paths, inherited versions and error propagation have operational analogues; most categories also cover generic maintenance/security. | Restrict inclusion to detector/oracle design and contextual questions; do not import labels directly as Slurm smells. |

## Implication for the Slurm review

- Supported contribution: compare author and independent annotations; document language-specific parsing and context; separate smell-rule matches from observed job failures.
- What this paper does not establish: Slurm prevalence, configuration-caused performance waste, validated security weaknesses for every mapped category, or benefits of the proposed repairs.
- Tentative information requirement: **resolved paths, inherited versions, command failure policy, rule definitions and independent diagnostic annotations**, followed by execution/context checks.
- Conflicting or qualifying evidence: semantic studies such as Smelly Variables and VeriBuild explicitly distinguish intent and effective dependencies; this heuristic taxonomy requires stronger validation before transfer.
- Relevant follow-up references: *BuildSonic: Detecting and Repairing Performance-Related Configuration Smells for Continuous Integration Builds* is a more direct performance-configuration lead, not yet read here.
- Final inclusion decision and remaining checks: narrowly include as a low-confidence detector-validation comparator; flag as borderline for parent scope reconciliation. Exclude its AI-review and generic security/style findings from substantive Slurm synthesis. Artifact reconciliation and human validation pending.
