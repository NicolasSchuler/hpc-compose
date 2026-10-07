# On the Memory Underutilization: Exploring Disaggregated Memory on HPC Systems

## Identity and relevance

- Authors, year, venue/publication status: Ivy Peng, Roger Pearce, Maya Gokhale; 2020 IEEE Symposium on Computer Architecture and High Performance Computing (SBAC-PAD), pp.183–190.
- DOI/arXiv and primary source URL: DOI10.1109/SBAC-PAD49847.2020.00034 (cross-cited in primary scholarly sources; publisher resolver inaccessible in this attempt); [author/project PDF](https://web.cels.anl.gov/projects/argo/publications/2020-sbacpad-peng.pdf).
- Exact edition, retrieval date, local source path: eight-page author manuscript, report identifier LLNL-CONF-809199, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/memory-underutilization-2020.pdf`.
- Reader and lane: `/root/review_resource_waste`, AI reader; resource requests/use.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. Explicitly connects whole-node user allocations, per-task memory imbalance and time-to-solution incentives to measured unused memory. Its disaggregation mechanism is architectural context, not a script checker.
- Related reports/shared dataset or study family: LLNL memory-utilization studies, including the later holistic-memory paper in this lane; shared sites/infrastructure warrant dependence checking rather than assuming independent replications. Panwar et al.2019 is a cited comparator, not newly read here.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: eight pages, sequential untruncated ranges 1–3, 4–6, 7–8.
- Main sections, appendices, references, tables and figures covered: introduction, production utilization analysis, disaggregation model, rMap design/implementation, sensitivity experiments, BFS and Monte Carlo case studies, related work, conclusions, acknowledgment and all 23 references. Figures 1–11, Table I and Equations 1–3 covered; no appendix present.
- Visual inspection performed and extraction gaps resolved: rendered pp.2–7 inspected, covering every table/figure and equations. Confirmed truncated y-axis in Fig.1, the temporal CDF, process/memory-server comparisons and log-scaled capacity-sensitivity plots.
- Supplementary material read; unavailable/unread items and their consequence: linked rMap/UMAP source was not audited/run; raw production traces and analysis scripts not read. No separate supplement identified.
- Full/partial status and reason: **Full paper read**. Methods distinguish three-month Slurm records from node sampling (§II pp.2–3); §V pp.5–7 requires application allocation-site modifications and compares access-pattern-dependent outcomes.
- Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

The paper asks how production HPC jobs use memory and whether disaggregation can support memory-intensive applications alongside smaller local memories. Over two million three-month job records are analyzed on four LLNL Slurm clusters: Quartz, Catalyst, Pascal and Surface, with 128–512 GB/node and two GPU-equipped systems. Exact calendar dates and per-cluster job totals are not reported. The paper's prose says 163–2,604 nodes, but Table I includes Surface with 158; this small inconsistency does not affect the extracted central claims.

Per-job node memory is approximated from maximum task resident set size multiplied by task count and divided by node count/capacity. Maximum-to-mean task RSS measures imbalance. This extrapolation is not direct simultaneous node memory. OOM exit codes identify recorded failures; successful users may already have adapted input sizes or distribution to fit. A separate Quartz LDMS analysis estimates memory in use from MemTotal minus MemFree and aggregates hourly. Text says a one-year span while Fig.3 says six months; the window remains unresolved.

The architectural study implements user-space remote paging (rMap) and emulates memory servers inside Slurm jobs on Flash. It varies chunk sizes, worker/process distributions, memory-server counts, local memory and inputs for streaming/random benchmarks, Graph500-derived BFS and XSBench. GCC8.3.1/OpenMPI4.0.0 are specified. Geometric means of application metrics are reported, but repetitions, variance and complete experimental order are not. These experiments assess remote-memory performance, not whether ordinary user requests can be safely reduced.

## Extracted evidence

**Synthesis use.** Retain as evidence about interpreting capacity occupancy and its limits, together with access-pattern-dependent disaggregation experiments. Installed-capacity/RSS estimates and low OOM rates do not establish excess memory requests or safely shrinkable jobs. The temporal window is unresolved, and the experimental remedy requires application changes rather than a demonstrated Slurm-directive repair. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Most recorded jobs have small estimated memory footprints | §II-A p.2, Eq.1, Fig.1 | Quartz, the highest-use cluster in this comparison, has a reported 92% of jobs below 15% installed memory capacity. | Job-weighted distribution; estimate extrapolates maximum task RSS; installed capacity is not an explicit requested-memory amount. | Measurement | Capacity and scaling | Support; Qualification: approximate installed-capacity footprint, not explicit requested memory |
| Rare OOM does not prove capacity is unnecessary | §II-A p.2, Table I | Recorded OOM rates are 5.3–14.8 per 10,000 jobs across the four clusters. | Authors note users may adapt jobs to hardware; logs do not expose counterfactual unmet demand. | Observation and qualification | Capacity and scaling | Qualification: adaptation and unmet demand prevent inference from rare recorded OOM |
| Parallel scaling can explain low per-node memory | §II-A pp.2–3 | Authors explain that scalable jobs use more nodes to shorten runtime and GPU jobs may partition data to fit accelerator memory. | Explanations for observations, not experimentally established causes for each job. | Author explanation | Capacity and scaling | Qualification: scaling and accelerator capacity can explain low per-node memory |
| Temporal underuse differs from job underuse | §II-B p.3, Fig.3 | Reported hourly Quartz memory utilization is below 35% for 90% of the analyzed period. | One-year text/six-month caption conflict; MemFree-derived use includes OS/cache effects; not a job-count statistic. | Measurement with reporting gap | Capacity and scaling | Support; Qualification: time-weighted occupancy with an unresolved observation-window conflict |
| Memory demand is imbalanced within some jobs | §II-A p.2, Eq.2, Fig.2 | Around 20% of Quartz jobs have reported maximum/mean RSS ratios of two to eight. | Task RSS ratio is described in terms of node imbalance; this is approximate. | Measurement | Capacity and scaling | Support; Qualification: approximate task-RSS imbalance, not directly measured node demand |
| Reducing local memory can change performance | §V pp.5–7, Figs.6–11 | Streaming/random accesses prefer different transfer sizes; XSBench benefits from more local memory, whereas BFS does not improve uniformly. | Modified applications under emulation; input, reuse and network contention matter. | Experiment | Capacity and scaling | Support; Qualification: application-dependent disaggregation experiment, not safe automatic request reduction |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Large production sample with explicit whole-node allocation connection; simulations dominate high-memory jobs. | Relevant qualification, limited transfer to ML-dominated sites. |
| Measurement and comparison | Approximate RSS extrapolation and MemFree-based sampling; unresolved temporal window. | Preserve metric definitions and avoid “wasted requested bytes” interpretations. |
| Dependence and uncertainty | Repeated jobs/users and shared site infrastructure; no uncertainty or per-site counts. | Do not treat millions of jobs as independent observations or combine related studies blindly. |
| Transparency and reproducibility | Equations, configurations and source link given; raw traces absent and repetition details incomplete. | Reproducibility remains partial. |
| Context and transferability | Node allocation couples compute/memory; rMap requires application changes. | Architectural remedy cannot be advertised as a Slurm-directive fix. |

## Implication for the Slurm review

- Supported contribution: low memory occupancy needs allocation granularity, workload scaling and maximum-versus-average context; retain this as evidence against a universal low-memory-use defect rule.
- What this paper does not establish: excessive explicit `--mem`, script-error prevalence, safe automatic shrinking or production scheduler savings.
- Tentative information requirement: **workload intent, site allocation policy and runtime memory/scaling evidence**, beyond script text.
- Conflicting or qualifying evidence: low OOM can reflect adaptation; greater local capacity can improve performance; hardware constraints may force unused capacity.
- Relevant follow-up references: Panwar et al.2019 memory underutilization; Allcock et al.2018 *RAM as a Network Managed Resource*. Discovery only.
- Final inclusion decision and remaining checks: include for concrete allocation/use interpretation; resolve sampling-window conflict and possible LLNL trace overlap if needed; human validation pending.
