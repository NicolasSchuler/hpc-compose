# Bash in the Wild: Language Usage, Code Smells, and Bugs

## Identity and relevance

- Authors, year, venue/publication status: Yiwen Dong, Zheyang Li, Yongqiang Tian, Chengnian Sun, Michael W. Godfrey, and Meiyappan Nagappan; TOSEM. [Author publication page](https://cs.uwaterloo.ca/~cnsun/public/publication/tosem22/) dates online publication June 2022; the later 2023 issue is cited by DRIVE.
- DOI/arXiv and primary source URL: [10.1145/3517193](https://doi.org/10.1145/3517193); [author PDF](https://cs.uwaterloo.ca/~cnsun/public/publication/tosem22/tosem22.pdf).
- Exact edition, retrieval date, local source path: 22-page author-hosted manuscript with placeholder volume/issue/article numbering and January 2022 footer, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/bash-wild.pdf`. Publisher-version comparison remains optional, not a missing-main-text barrier.
- Reader and lane: `/root/review_configuration_methods`, AI reader; transferable configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method** and adjacent shell evidence: distinguishes lint reports, shell-semantic fixes, and application-intent fixes, informing Slurm-script taxonomy and detector coverage.
- Related reports/shared dataset or study family: general and popular-project corpora are deduplicated against each other. They are strata of one study, not replications.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 22 pages, sequentially 1–5, 6–10, 11–15, 16–20, 21–22, untruncated.
- Main sections, appendices, references, tables and figures covered: introduction/background, collection, all three research questions, related work, threats, conclusion; all 36 references; Figures 1–5, Tables 1–8, and code listings. No appendix.
- Visual inspection performed and extraction gaps resolved: pp. 9, 13, 14, and 17 checked for feature-chart labels, ShellCheck table counts, correlation-plot axes, and bug-category totals.
- Supplementary material read; unavailable/unread items and their consequence: replication DOI `10.5281/zenodo.5732299` identified, not inspected/executed. Publisher landing page returned HTTP 403 through the web tool; complete author manuscript was available. Denominator inconsistencies below remain unresolved.
- Full/partial status and reason: **full_read** of the specified author edition.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The study combines language-feature counting, ShellCheck reports, and manual inspection of bug-fixing commits. The stated general corpus has 1,352,768 distinct scripts from 516,659 public GitHub repositories; the popular corpus has 14,387 scripts from the top 1,000 shell repositories by stars (§3, pp. 5–7). Collection uses the keyword `bash`, GitHub's shell-language classification, and a Bash-shebang filter. General queries split file sizes into two-byte ranges through 50,000 bytes, each subject to a 1,000-result cap. Only default branches are searched. Exact SHA matches are analyzed once, with cross-corpus overlap retained in the smaller corpus.

An IntelliJ shell parser identifies language constructs and 156 builtins/core utilities. A file contributes once per feature or utility, avoiding repetition within large files (§4, pp. 7–11). ShellCheck runs on latest collected snapshots; error/warning/info reports count as potential smells, while style-only files count as clear (§5, pp. 12–14). Exact parser/ShellCheck versions, observation window, machine configuration, and parser-failure accounting are not adequately specified in the article.

Manual analysis samples 200 commits selected through bug-related message keywords: 100 from five active projects, 20 each, and 100 from the general dataset (§6.2, pp. 15–16). Three Bash-proficient authors inspect independently and resolve disagreements in discussion; no pre-consensus agreement statistic is given. Multiple changes per commit yield 214 classified items. Thematic analysis applies to the 57 Bash-semantic bugs; application-specific changes are kept separate. This is a selected bug-fix study, not an execution experiment or population-wide recall evaluation.

## Extracted evidence

**Synthesis use.** Retain the layered shell taxonomy and separation of warnings, inspected changes and execution outcomes as methods. Opposing failure-handling repairs qualify lifecycle rules through intended behavior; the selected general Bash fixes provide neither a Slurm incidence denominator nor a measured performance effect. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Distinguish feature presence from execution | §4.2–4.3, pp. 7–11 | Variables, command substitution, conditionals, expansion, and redirection dominate; file/path utilities are common. | Counts are files containing constructs, not runtime frequency or computational cost. | Static measurement | Not assigned | Method; Qualification: construct presence does not measure execution cost |
| Separate warnings from confirmed faults | §5.2–5.3, pp. 12–14, Table 6 | Reported non-style-warning fractions are 80.9% general and 53.5% popular. | ShellCheck is the measurement instrument, not an independent bug oracle; table denominators conflict with collection counts. | Detector output | Not assigned | Method; Qualification: warning counts are not an independent fault oracle |
| Use a separate bug-fix taxonomy | §6.3, p. 17, Table 8 | The 214 inspected changes comprise 57 Bash-semantic bugs, 122 application-semantic bugs, three syntax bugs, and 32 false-positive commit matches. | Not 214 bugs or 214 independent commits; keyword selection misses other fixes. | Manual classification | Not assigned | Method; Qualification: classify changes with their actual sampling unit |
| Identify operational context requirements | §6.3.1–6.3.5, pp. 17–18 | Among 57 Bash-semantic bugs: nine involve quoting, eight file/path/directory management, and six each command options, permissions, and error handling. | These selected themes do not exhaust all 57 bugs. Resource existence, permissions, and intended option semantics require context beyond text. | Manual classification | Not assigned | Method: distinguish shell semantics from environment and application intent |
| Preserve intended failure handling | §6.3.5, p. 18 | Observed repairs include both allowing a command to fail and preventing later commands after failure. | Neither unconditional failure suppression nor unconditional fail-fast behavior is established as universally correct. | Observed repair patterns | Steps and lifecycle | Method; Qualification: intended failure handling determines the appropriate repair |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concern: size-bin caps, shebang/default-branch filtering, exact-only deduplication, and GitHub-only scripts (§8, pp. 19–20). | Useful shell taxonomy; no representative Slurm/HPC prevalence claim. |
| Measurement and comparison | Concern: detector output is used as a quality proxy, with no independent accuracy check across the corpus; size/report correlation is descriptive. | Keep warnings, manually recognized fixes, and measured failures distinct. |
| Dependence and uncertainty | Concern: repositories/templates may share code; half the manual commits come from five projects; no confidence intervals or initial rater agreement. | Treat changes as clustered evidence, not independent probability estimates. |
| Transparency and reproducibility | Collection filters and artifact link are provided, but numerical inconsistencies and tool-version omissions remain. | Verify the artifact before pooling counts or reproducing present-day warning rates. |
| Context and transferability | Strong relevance to shell sections of Slurm jobs, especially expansion, command failure, and resources. | Scheduler directives, allocations, site filesystems, and workload performance still require domain evidence. |

## Implication for the Slurm review

- Supported contribution: use a layered taxonomy of shell syntax, shell semantics, environment-dependent operations, and application intent; add a manually inspected change sample alongside static findings.
- What this paper does not establish: Slurm smell prevalence, current ShellCheck accuracy, resource-waste magnitude, or runtime performance effects.
- Tentative information requirement: **script text** for some syntax/quoting checks; **resolved data flow, site/environment state, workload intent, and runtime evidence** for the other observed mechanisms.
- Conflicting or qualifying evidence: Table 6 counts sum to 1,324,264 general files and 14,406 popular files, differing from stated 1,352,768 and 14,387. Table 8 reports three syntax bugs while adjacent prose says two. §8.2 describes RQ3 as top-1K-only, conflicting with §6.2's mixed sampling. Preserve these as unresolved reporting issues; do not silently repair denominators.
- Relevant follow-up references: ABASH is separately read in this lane; *Executable Formal Semantics for the POSIX Shell* is a discovery candidate for semantic coverage, not additional prevalence evidence.
- Final inclusion decision and remaining checks: include for concrete shell failure mechanisms and analysis design. Artifact reconciliation, exact tool versions, optional publisher-edition comparison, and human validation remain pending.
