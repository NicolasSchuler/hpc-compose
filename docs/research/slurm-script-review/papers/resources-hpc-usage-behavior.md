# HPC Usage Behavior Analysis and Performance Estimation with Machine Learning Techniques

## Identity and relevance

- Authors, year, venue/publication status: Hao Zhang, Haihang You, Bilel Hadri, Mark Fahey; 2012; Worldcomp parallel/distributed processing proceedings paper, identifier PDP4282.
- DOI/arXiv and primary source URL: DOI not established; [proceedings PDF](https://worldcomp-proceedings.com/proc/p2012/PDP4282.pdf).
- Exact edition, retrieval date, local source path: seven-page proceedings PDF retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/hpc-usage-behavior-2012.pdf`.
- Reader and lane: `/root/review_resource_waste`, AI reader; resource requests/use.
- Relevance class and specific connection to a review question: **Direct**. The evaluated recommender advises users on node/memory selection and the walltime supplied with a batch submission.
- Related reports/shared dataset or study family: Kraken workload, January–July 2011; reference 19, Zhang and You's 2012 comprehensive Kraken workload analysis, is a related discovery candidate, not independent corroboration.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all seven PDF pages, sequential text chunks 1–3 and 4–7, without truncation.
- Main sections, appendices, references, tables and figures covered: introduction, related work, usage data processing, modeling/recommendation, experiments, conclusion; all 19 references, Tables 1–3, Figures 1–4, Equations 1–7. No appendix appears.
- Visual inspection performed and extraction gaps resolved: individually/small-batch rendered pages 1–7 inspected, including the log-scaled feature plots and mathematical notation. An earlier overlarge image response was truncated and was not counted; the pages were subsequently viewed successfully. Equation 7 does contain absolute-value bars, clarifying the extracted MAPE formula.
- Supplementary material read; unavailable/unread items and their consequence: no separate supplement cited as necessary to the evaluation; raw logs, implementation and participant-level outcomes were not supplied or read.
- Full/partial status and reason: **Full paper read**. Section 3's compound “correct job” filter (pp.2–3), Section 4's safety margin (p.4), and Section 5's conditional accuracy/failure outcomes (p.7) are essential qualifications.
- Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

The paper asks whether historical usage patterns can help inexperienced HPC users select resources and estimate runtimes. It analyzes 321,290 submissions from 843 researchers and 367 accounts in 24 fields on Kraken, January 2–July 21, 2011. Kraken used Cray XT5 nodes with 12 cores per node, PBS resource management, Moab scheduling and Lustre. The authors remove administrative, HPSS and interactive jobs and apply a heuristic “correct” filter: nonzero recorded memory, runtime longer than 30 seconds, and runtime shorter than requested walltime. They acknowledge that errors late in execution can survive this filter. The 112,265 removed jobs include 102,206 classified as incorrect; this is not an independently diagnosed timeout population.

Six clustering approaches are compared with connectivity, Dunn and silhouette measures on logarithms of node count, memory, queue time and runtime. UPGMA is selected; six clusters balance fit and interpretability, with a seventh manually defined massive-job category. Users inspect research-field statistics and choose nodes/memory; distances to cluster centers and field priors then provide runtime advice. A larger offset gives a more conservative walltime recommendation. This is partly a user-mediated procedure, not automatic proof that a particular allocation is sufficient.

The evaluation involves 127 jobs submitted by 17 researchers, described as nonexperts without consultants and using moderately optimized jobs. The historical workload supplies a comparison, not a randomized matched control. Numbers of trials in each ordinary/safe condition, participant dependence, confidence intervals, seeds and detailed training/computation budgets are not reported. No convergence curves are provided; internal clustering comparisons do not establish prospective generalization. The illustrative astronomy job on p.6 is one case, not a separate population result.

## Extracted evidence

**Synthesis use.** Retain as direct request-advice evidence with a measured safety/accuracy tradeoff. Preserve the conditional actual/requested-runtime ratio, the selected 127-job evaluation and missing condition-specific denominators. Historical heuristic incorrect-job counts and trial timeouts are incompatible endpoints, so the report does not establish a controlled improvement in successful work or a general error rate. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Walltime requests can be inaccurate | Introduction p.1, Fig.1; Eq.6 p.7 | Historical mean walltime request accuracy is reported as 32.5%, with accuracy defined as actual/requested runtime for “correct” jobs. | Conditional ratio, not percentage of jobs correctly predicted; correctness is heuristic. | Observation | Time requests | Support; Qualification: conditional actual/requested-time ratio, not a fraction of correct predictions |
| Submission advice requires workload context | §4.2 p.4, §5.2 p.6, Fig.3 | Research-field distributions guide user selection of cores/memory before runtime prediction; example selects 12 nodes and 12 GB. | Similar research field is assumed to imply comparable behavior; input size and program details may differ. | Evaluated mechanism and example | Capacity and scaling; Time requests | Method; Qualification: evaluated user-mediated resource/runtime advice needs workload context |
| Tight estimates trade completion risk for conditional accuracy | §5.2 p.7 | Ordinary recommendations yielded reported WRA 64.2% among correct jobs and 28.9% timeout rate. Safe recommendations yielded WRA 33.3% and 12.2% exceeding walltime. | 127 jobs in the evaluation overall; condition-specific denominators/repetition structure absent. Do not infer integer event counts. | Measurement | Time requests | Support; Qualification: measured advice tradeoff with missing condition-specific denominators |
| Historical “termination” comparison mixes causes | §3 pp.2–3; §5 p.5 | Historical 31.8% corresponds to 102,206 heuristic incorrect jobs, including zero memory and very short executions. | Not equivalent to the trial's explicitly walltime-exceeded event; cannot establish a clean causal reduction. | Measurement qualification | Time requests; Steps and lifecycle | Method; Qualification: historical incorrect-job labels and trial timeouts are not comparable endpoints |
| Long jobs may justify conservative requests | §4.2 p.4 | The authors deliberately increase safety for longer predictions because losing a long execution is expensive. | A rationale for slack, not evidence that any specified multiplier is optimal. | Author explanation | Time requests | Qualification: conservative requests can protect expensive long executions |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Direct job-advice intervention, but one historical machine and small selected user evaluation. | Supports existence and tradeoff, not Slurm-wide prevalence. |
| Measurement and comparison | Conditional WRA omits killed jobs; baseline incorrect-job filter and trial timeout measure differ. | Retain both completion and estimation outcomes; do not repeat the claimed improvement as a controlled effect. |
| Dependence and uncertainty | Jobs cluster within 17 people; no uncertainty or condition allocation detail. | Precision and independence cannot be assessed. |
| Transparency and reproducibility | Formulas, features and figures are available; logs/code, tuning budgets and trial-level data are absent. Table 1 also prints an overlapping medium/large core range. | Reproduction requires additional artifacts; the range is not used here. |
| Context and transferability | PBS/Moab, expert massive-job category, and field-specific usage. | Mechanism transfers conceptually; numerical recommendations and queue effects do not directly transfer. |

## Implication for the Slurm review

- Supported contribution: walltime advice has a measurable safety–accuracy tradeoff; a resource-advice catalog should retain runtime evidence, user intent and completion outcomes.
- What this paper does not establish: a syntax-only defect rule, representative error prevalence, safe automatic shrinking, or a controlled increase in successful scientific work.
- Tentative information requirement: **script text plus workload intent, historical/runtime evidence and site configuration**. Requested walltime alone cannot establish excess.
- Conflicting or qualifying evidence: intentionally conservative estimates protect expensive jobs; averages restricted to completed jobs can reward unsafe predictions.
- Relevant follow-up references: Zhang/You 2012 Kraken workload study; Wolter et al.2006, *What's working in HPC: Investigating HPC user behavior and productivity*. Discovery only.
- Final inclusion decision and remaining checks: include as direct request-advice evidence with the conditional-metric and unmatched-baseline qualifications; human validation pending.
