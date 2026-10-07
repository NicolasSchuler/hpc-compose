# Do Experts Agree About Smelly Infrastructure?

## Identity and relevance

- Authors, year, venue/publication status: Sogol Masoumzadeh, Nuno Saavedra, Rungroj Maipradit, Lili Wei, João F. Ferreira, Dániel Varró, Shane McIntosh; IEEE TSE 2025.
- DOI/arXiv and primary source URL: [10.1109/TSE.2025.3553383](https://doi.org/10.1109/TSE.2025.3553383); [author PDF](https://rebels.cs.uwaterloo.ca/papers/tse2025_masoumzadeh.pdf).
- Exact edition, retrieval date, local source path: 14-page author preprint bearing 2025 copyright and placeholder 2024 running header; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/oracle-agreement.pdf`. Publisher pagination is not substituted for this edition.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Configuration-smell oracle disagreement informs human annotation, category overlap and detector accuracy assessment for Slurm scripts.
- Related reports/shared dataset or study family: reanalysis of GLITCH’s existing oracle; neither a new prevalence corpus nor independent replication. MLCQ Java labels provide a cross-domain comparison.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 14 pages, 1–5, 6–10, 11–14, untruncated.
- Main sections, appendices, references, tables and figures covered: introduction, background, original-study summary, design, all four RQs, practical implications, triangulation, threats, conclusion/future work, acknowledgments, all 63 references; Tables I–V, Figures 1–2 and Listings 1–3. No appendix.
- Visual inspection performed and extraction gaps resolved: p. 6 rendered to verify agreement table and false-alarm denominators. Figure 2’s extracted labels and accompanying analysis were read; no exact graphical estimate used. Poppler issued numeric warnings but consecutive prose and tables remained legible.
- Supplementary material read; unavailable/unread items and their consequence: replication links at `https://is.gd/6JcOqq` and original GLITCH package `https://is.gd/TnxhX5` identified, not executed or independently audited.
- Full/partial status and reason: **full_read**, complete specified author manuscript; final publisher-edition comparison optional.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The study asks how much disagreement a configuration-smell oracle conceals, how it relates to false alarms, and whether disagreement concentrates by annotator or smell. It reuses all 241 GLITCH scripts: 81 Ansible and 80 each Puppet/Chef (§III, pp. 4–5). Three annotators per technology produce 1,215 annotations across seven people; the original GLITCH first author labels every technology. The inspected participants are graduate students with computer-science and IaC/security experience, not a newly recruited broad practitioner sample.

The analysis examines 378 oracle issues and 153 GLITCH false alarms, linking scripts, lines, categories and individual votes. It corrects recorded agreement levels when they disagree with underlying annotations and uses instance-level aggregation, unlike the original report’s range averaging. False alarms are divided into unanimous absence, majority agreement on another category, or unresolved annotation. Two authors additionally open-code surrounding blocks. Cochran’s Q, Fisher tests, diversity, normalized entropy and eta-squared analyses examine disagreement; some comparisons use Bonferroni correction (§IV–V, pp. 6–9). The Java comparison uses 1,235 multiply annotated examples from MLCQ, with different developers and categories. No fresh relabeling intervention, runtime validation, cluster/job execution or uncertainty interval is reported. Suggested collaborative annotation improvements remain future work (§IX, p. 13).

## Extracted evidence

**Synthesis use.** Use raw votes, category/location distinctions and overlap-policy disclosure to design a fallible human oracle. The reused security annotations provide cross-cutting evaluation qualifications, not a Slurm family occurrence or runtime-harm estimate; disputed labels remain disputed rather than becoming verified positives. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Preserve dissenting votes | §IV-RQ1, p. 6, Table III | Unanimous counts are 64/113 Ansible, 60/117 Puppet, 79/148 Chef; overall 175/378 issues have dissent. | Selected GLITCH oracle issues, not all script lines or all IaC practices. Twelve issues have only one agreeing vote despite the nominal majority rule. | Oracle reanalysis | Not assigned | Method; Qualification: preserve dissent and majority-rule exceptions |
| Distinguish location from category | §IV-RQ2, pp. 6–7 | Of 153 false alarms, 82 have unanimous no-smell labels; 39 have majority support for another category and 32 have uncertain labels. | An alternate category or one supportive annotator does not prove the reported diagnostic correct. | Oracle/tool comparison | Not assigned | Method; Qualification: distinguish alternative categories, absence and uncertain labels |
| Disagreement is not one isolated annotator | §V-RQ3, pp. 7–8, Table IV | Every annotator casts dissenting votes; the shared original author accounts for 10/12 single-vote oracle cases. | Language-specific annotators differ, so language and rater effects are intertwined. | Annotation observation | Not assigned | Method; Qualification: rater and language effects are intertwined |
| Co-occurrence policy changes scores | §VI-PI2, pp. 10–11 | The paper proposes suppressing hard-coded-secret reports when a more specific overlapping category applies. | This is an altered reporting/label policy, not discovery that the underlying configuration became safer. | Proposed evaluation change | Not assigned | Method; Qualification: reporting policy changes evaluation rather than system safety |
| Cross-domain agreement differs | §VII, pp. 11–12 | MLCQ has dissent in 20/1,235 multiply annotated Java examples, versus 175/378 IaC issues. | Different units, labels, raters, selection and coding contexts prevent attributing the difference solely to IaC complexity. | Cross-dataset comparison | Not assigned | Method; Qualification: cross-domain comparisons change multiple sampling and labeling factors |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concern: accessible single-tool oracle selected for its original evaluation; security categories only (§VIII, pp. 12–13). | No general disagreement rate for Slurm or all configuration problems. |
| Measurement and comparison | Useful raw-vote reconstruction; majority labels remain a fallible reference. No external ground truth resolves contested cases. | Report disagreement separately from detector error; do not promote every disputed alarm to true positive. |
| Dependence and uncertainty | Reused scripts, related labels and one shared annotator create dependence. Java comparison changes several factors simultaneously. | Cross-domain contrasts are descriptive, not causal. |
| Transparency and reproducibility | Individual annotations permit correction of original oracle errors; artifact links exist but were not audited here. | Preserve changed aggregation and exact edition when comparing GLITCH numbers. |
| Context and transferability | Strong method transfer to context-sensitive job-script annotations; security definitions themselves are out of scope. | Define category overlap, annotation unit and site/intention context before labeling. |

## Implication for the Slurm review

- Supported contribution: retain individual labels, dissent and adjudication rationale; distinguish wrong location from wrong category; specify overlapping-category policy and review uncertain warnings separately.
- What this paper does not establish: Slurm prevalence, performance harm, superiority of collaborative annotation, or an intrinsic causal difference between IaC and Java expertise.
- Tentative information requirement: **script text plus documented site/workload context and human judgments**; runtime evidence may adjudicate operational claims.
- Conflicting or qualifying evidence: original GLITCH unanimity percentages use different aggregation and contain corrected labels. Do not average or treat the two studies as independent evidence. The paper calls some disputed alarms “not entirely incorrect”; that is an interpretation, not verified correctness.
- Relevant follow-up references: *When Your Infrastructure Is a Buggy Program*; original GLITCH artifact; annotation recommendations are future validation targets, not evaluated interventions here.
- Final inclusion decision and remaining checks: include for oracle design; artifact reconciliation, independent annotation and human validation remain pending.
