# Revisiting Dockerfiles in Open Source Software Over Time

## Identity and relevance

- Authors, year, venue/publication status: Kalvin Eng and Abram Hindle; 2021, MSR study represented here by its preprint.
- DOI/arXiv and primary source URL: [arXiv:2103.12298v1](https://arxiv.org/abs/2103.12298v1).
- Exact edition, retrieval date, local source path: v1, 23 March 2021, 11 pages; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/docker-over-time.pdf`.
- Reader and lane: `/root/review_configuration_methods`, AI reader; transferable configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Version-aware linting, historical artifact sampling, and clone/template accounting inform longitudinal analysis of Slurm scripts.
- Related reports/shared dataset or study family: World of Code Dockerfile corpus; later *Fixing Dockerfile Smells* reuses a subset. This corpus also contains repositories mirroring prior research datasets, including Binnacle (Table II), so dataset size does not imply independent replication.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 11 pages, sequentially 1–4, 5–8, 9–11, untruncated.
- Main sections, appendices, references, tables and figures covered: previous work, collection, corpus characteristics, Dockerfile format history, all three research questions, threats, conclusion, all 50 references; Tables I–IX and Figures 1–8. No appendix.
- Visual inspection performed and extraction gaps resolved: pp. 8–9 inspected as rendered images for date-filter rules, warning trends, boxplot axes, and revision/change distributions. Other figure trends and labels were available in the full extraction and surrounding text; no unverified exact plotted value is used here.
- Supplementary material read; unavailable/unread items and their consequence: replication DOI `10.5281/zenodo.4434943` identified but not inspected or executed; underlying World of Code mappings not audited. Main text complete.
- Full/partial status and reason: **full_read** of the specified preprint.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The study reexamines Dockerfile instruction use, base images, lint reports, and revision history over 2013–2020. World of Code's S dataset is collected through September 2020; repository metadata is retrieved in December (§III, pp. 2–3). Case-insensitive filenames containing “Dockerfile” identify candidate blobs. Exact content hashes identify unique files; community detection groups related repositories using shared commits. Parsing uses `dockerfile` 3.1.0, wrapping Docker's parser, after character normalization. Filtering retains 9,629,624 parseable blobs and 9,445,029 with valid instructions; individual analyses further restrict dates and report their own cohorts. Invalid author timestamps and later features appearing before introduction receive additional filtering.

The authors review engine changelogs to avoid labeling historically acceptable instructions as smells, then run Hadolint 1.19.0 with year-dependent rule exclusions (§V–VI, pp. 4–8). Counts operate mainly on unique historical blobs, not current deployments. Tests include chi-squared, Kruskal–Wallis, and pairwise Mann–Whitney with Holm correction. These measure distribution differences, not causes or practical performance.

For detailed change analysis, the earliest Dockerfile commits of repositories with history yield 848,051 candidate parent/child pairs after filtering. A fixed-seed sample of 16,321 pairs starts a single-path lineage traversal, producing 26,858 comparisons among 42,923 distinct blobs (§VI-RQ3, p. 9). Diffstat 1.57 and GNU diff 3.3 measure inserted/deleted lines. No build executions, human warning-accuracy oracle, application timing, or intervention is performed. Execution hardware and repeated analysis-run variability are not reported.

## Extracted evidence

**Synthesis use.** Use historical rule policies, corpus-concentration checks, per-rule trends and lineage denominators as longitudinal methods. None of the extracted warning or change counts directly identifies a Slurm performance family, a deployed fault or an execution improvement. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Align rules with historical semantics | §V, pp. 4–5; Table VII, p. 8 | The analysis omits the deprecated-MAINTAINER warning before 2017 and other checks before associated instructions exist. | Modern parsers/rules still cannot perfectly reconstruct older behavior; the removed DL3012 rule is unavailable for historic checking. | Method design | Not assigned | Method; Qualification: historical rule applicability with imperfect version reconstruction |
| Inspect corpus concentration | §IV-A, pp. 3–4, Table II | A small group of repositories contains large Dockerfile libraries and mirrored research datasets, including an extracted Binnacle dataset. | Exact-content deduplication does not eliminate template dependence or artificial collection repositories. | Corpus observation | Not assigned | Method; Qualification: repository and template concentration survives exact deduplication |
| Keep different warning trends visible | RQ2, p. 8, Figures 5–6 | Overall warning counts decline toward 2019–2020, while some categories, including APK/Pip version pinning and pipeline checks, increase. | Apt-version and base-image tagging warnings are plotted as decreasing; a blanket claim that every pinning category increases would be inaccurate. | Detector measurement | Not assigned | Method; Qualification: retain divergent category trends |
| Distinguish revisions from fixes | RQ3, p. 9, Figure 8 | Sampled line changes have mean insertions 5.14 and deletions 3.77; three-quarters have at most eight total changed lines. | Small edits are not demonstrated repairs, improved builds, or performance optimizations. | Static history measurement | Not assigned | Method; Qualification: small revisions are not demonstrated repairs |
| Preserve cohort boundaries | §III-B and RQ3, pp. 3, 9 | Date-filtered blobs, valid-instruction blobs, and sampled lineages have separate denominators. | A file blob can occur across repositories and commits; a commit is not necessarily one changed Dockerfile. | Method design | Not assigned | Method; Qualification: distinguish blobs, commits and sampled lineages |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concern: public filename-matched artifacts include examples, archives, and generated families; collection is broad but not a census of deployed containers (§VII, p. 10). | Apply role/usage screening and sensitivity analyses to a Slurm corpus. |
| Measurement and comparison | Supported temporal-rule awareness; concern that fixed modern parsing and warning definitions remain imperfect. No warning-validation or runtime oracle. | Treat trends as detector output under an explicit rule/version policy. |
| Dependence and uncertainty | Exact hashes and repository communities reduce duplication but do not remove related versions or templates. Very small p-values do not establish large practical effects. | Analyze repository/study-family dependence and effect sizes before pooling trends. |
| Transparency and reproducibility | Data pipeline, exclusions, versions, fixed sample seed, and replication link are specified; artifact not run here. | Good reproducible-design reference, with cohort arithmetic requiring verification. |
| Context and transferability | Strong connection to evolving Slurm options, shell tools, examples, and site templates. | Do not infer scheduler defects or execution cost from Dockerfile reports. |

## Implication for the Slurm review

- Supported contribution: record script age and applicable Slurm/tool version; distinguish unique content, repositories, lineages, and deployments; inspect high-volume template families; analyze per-rule trends instead of one undifferentiated total.
- What this paper does not establish: authors becoming more skilled, actual image-size/runtime improvement, causal effects of deprecation, or Slurm prevalence.
- Tentative information requirement: **script text plus version/history metadata and site configuration**; performance consequences require workload/runtime evidence.
- Conflicting or qualifying evidence: the blob/commit ratio is a heuristic, not a snapshot count of files per repository. The reported 768,508 duplicated blobs and 7.99% do not use the immediately stated 9,456,011 denominator consistently, so do not reuse that percentage without artifact reconciliation. Broad “pinning increases” prose needs the per-category qualification above.
- Relevant follow-up references: *An Insight into the Impact of Dockerfile Evolutionary Trajectories on Quality and Latency* and *A Large-scale Data Set and an Empirical Study of Docker Images Hosted on Docker Hub*; discovery candidates only.
- Final inclusion decision and remaining checks: include for historical measurement and dependence control; artifact/cohort audit, version-filter verification, and human validation remain pending.
