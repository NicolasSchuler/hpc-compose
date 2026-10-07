# User Estimates Inaccuracy Study in HPC Scheduler

## Identity and relevance

- Mariusz Uchroński, Wojciech Bożejko, Zdzisław Krajewski, Mateusz Tykierko and Mieczysław Wodecki. DepCoS-RELCOMEX 2018; publisher citation/copyright year 2019, AISC 761, pp. 504–514. DOI: [10.1007/978-3-319-91446-6_47](https://doi.org/10.1007/978-3-319-91446-6_47).
- Full 11-page [publisher PDF](https://link.springer.com/content/pdf/10.1007/978-3-319-91446-6_47.pdf), retrieved 2026-10-03. Landing-page subscription preview initially appeared inaccessible; ordinary direct PDF retrieval succeeded. Source: `/private/tmp/icpe-slr-corpus/walltime/inaccuracy-study.pdf`.
- Reader: parent Codex AI, walltime lane; transferred from resource lane, counted once. **Direct:** requested versus used time/memory, resource-feedback commands and consequences of memory overbooking.
- Family: BEM/WCSS resource-estimation research; no confirmed duplicate full-read report in this corpus.

## Full-reading receipt

- All 11 pages, sections 1–8, acknowledgments, references 1–12, six tables, three figures and ten equations read. Sequential plain-text ranges 1–270, 271–590 and 591–end; structured tables/equations and all figures visually inspected on PDF pages 5–10. No missing main text or appendix.
- Specific observations: §3 routes jobs by requested time and describes resource enforcement; §4 compares within-group dispersion without a predictive holdout; §6 uses known actual runtimes and kills/reschedules memory-overbooked jobs; §7 shows warning output without a detector-accuracy study.
- No code/data artifact retrieved or simulation reproduced. Full read, include. Human validation pending; AI extraction only.

## Research question, design, and context

The paper analyzes 844,211 BEM jobs from 1 April 2015 to 10 March 2016, covering 316 users and 105 software types. BEM uses PBS Pro, about 1,000 heterogeneous-memory nodes and 24/28 cores per node. Requested time routes jobs into queues, while resource monitoring can interrupt jobs exceeding declared limits.

Accuracy is defined as actual usage divided by requested resources. The paper presents job-count distributions and averages, then groups jobs by user, software and request attributes to inspect dispersion. It does not evaluate a trained predictor on held-out future jobs. Failure filtering, memory-measurement sampling/aggregation and zero-denominator handling are not fully documented.

A separate single-machine simulation selects 5,000 jobs requesting at most 10 GB and varies workload length, 32/128 GB memory capacity and overbooking factor. It schedules using declared memory and known actual runtime, describes ideal gap-free scheduling, and kills/reschedules work when physical memory is exceeded. This is a hypothetical scheduler intervention with strong information assumptions, not measured benefits of editing ordinary job scripts. Repetition counts, intervals and complete restart-cost accounting are not supplied.

## Extracted evidence

**Synthesis use.** The BEM traces contribute descriptive time/memory request-use differences, while the overbooking simulation preserves memory-pressure and lost-work risks. Workload grouping and existing diagnostic interfaces are method/prior-art evidence; their unvalidated thresholds and denominators do not establish reclaimable waste or safe automatic reductions. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Requested and used resources differ substantially | §4, p. 508, Tables 2–3 | 68.94% of jobs have time-use/request ratio in `(0,.25]`; corresponding memory proportion is 44.07% | Job counts, not node-hour waste; failure handling and memory peaks unclear | Descriptive trace analysis | Time requests; Capacity and scaling | Support; Qualification — observed ratios lack a waste denominator and complete outcome/peak context |
| Time and memory request ratios need separate treatment | Table 3, p. 508 | 31.46% have memory ratio above .75, versus .32% for time | Different resources, no demonstrated reclaimable saving | Observation | Time requests; Capacity and scaling | Qualification — resource-specific ratio distributions do not establish reclaimable savings |
| Workload grouping can reduce dispersion | Table 4, p. 509 | Grouped ratios have smaller average standard deviation than pooled ratios | Not prospective predictor accuracy; group sizes/weighting unclear | Exploratory analysis | Time requests; Capacity and scaling | Method; Qualification — exploratory grouping is not held-out prediction accuracy |
| Overbooking carries lost-work risk | §6, pp. 511–512, Fig. 1 | Simulated speedups vary, saturate or fluctuate; policy explicitly kills and reschedules jobs under memory pressure | Restricted small-memory subset and oracle runtime; not safe general advice | Simulation | Capacity and scaling; Steps and lifecycle | Support; Qualification — restricted oracle-runtime simulation includes killing and rescheduling |
| User-facing resource diagnostics already exist | §7, pp. 512–513, Figs. 2–3 | `resused` displays per-job warning labels and `resstat` aggregate requested/used resources | No warning thresholds, precision/recall, user study or measured improvement established | Tool description and example output | Time requests; Capacity and scaling | Method — diagnostic-tool examples without threshold, accuracy or improvement validation |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Named production dataset and concrete batch request behavior | Useful direct evidence; one site's historical population |
| Measurement and comparison | Descriptive resource ratios and strongly idealized separate simulation | Do not equate low ratios with causal waste or guaranteed safe reductions |
| Dependence and uncertainty | Many jobs per user/software; no uncertainty or held-out predictor assessment | Do not infer general prediction performance |
| Transparency and reproducibility | Tables, equations and screenshots available; several unresolved presentation details | Artifact/human check required before quantitative model reuse |
| Context and transferability | PBS routing/enforcement differs from Slurm site policies | Transfer diagnostic questions, not command syntax or overbooking policy |

Reporting issues retained: §4 calls low used/request ratios underestimates although they are overestimates of needed resources; Table 6 lists 23 GB where surrounding text/Fig. 1 identify 32 GB; Table 4's “jobs in group” appears to count groups instead; screenshot resource totals and printed percentages are not consistently reconstructible by simple division. The formal model's disjoint per-machine job sets also need clarification for the stated multi-node jobs. These limit exact replication and do not invalidate the existence of the operational phenomenon.

## Implication for the Slurm review

- Include historical request/use feedback as prior art and distinguish runtime diagnostics from static checking. The example warning tools must not be omitted from novelty discussion merely because they are PBS-specific.
- Preserve resource kind, denominator, measurement definition, failure status, queue routing and enforcement policy. A request reduction requires workload evidence and safety margin, not a global ratio threshold.
- No evidence here establishes static detectability, diagnostic accuracy, current Slurm prevalence or safe automatic memory overbooking.
- Follow-up candidates: adjusted-runtime scheduling and NERSC workload characterization; they are not counted from citations alone.
- Included as direct evidence; human appraisal and artifact validation pending.
