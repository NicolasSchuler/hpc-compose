# ZeroSum: User Space Monitoring of Resource Utilization and Contention on Heterogeneous HPC Systems

## Identity and relevance

- Authors, year, venue/publication status: Kevin A. Huck and Allen D. Malony, 2023, 10th International Workshop on HPC User Support Tools (HUST-23).
- DOI/arXiv and primary source URL: [10.1145/3624062.3624145](https://doi.org/10.1145/3624062.3624145); [author PDF](https://www.nic.uoregon.edu/~khuck/zerosum/zerosum.pdf).
- Exact edition, retrieval date, local source path: 11-page author-hosted manuscript, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/zerosum-2023.pdf`. It has HUST-23 identification but retains an ISBN placeholder and one anonymization remnant; equivalence to final publisher pagination is unverified.
- Reader and lane: `/root/review_resource_waste`, AI reader; resource requests/use. Parent assigned this paper here to avoid overlap with placement lane.
- Relevance class and specific connection to a review question: **Direct**. User-space measurements expose a demonstrated mismatch between OpenMP concurrency and Slurm CPUs assigned per task.
- Related reports/shared dataset or study family: miniQMC proxy for QMCPACK; no production script population. Related performance-tool papers are not additional replications of this experiment.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 11 PDF pages, sequential untruncated text ranges 1–4, 5–8 and 9–11.
- Main sections, appendices, references, tables and figures covered: motivation, implementation §§3.1–3.6, evaluation including overhead, related work, conclusion/future work, acknowledgments and all 43 references. Figures 1–8, Tables 1–3 and Listings 1–2 covered; no appendix present.
- Visual inspection performed and extraction gaps resolved: rendered pp.2–5 and 7–9 inspected, covering all figures, tables and listings. Confirmed launch flags, CPU masks and overhead distributions.
- Supplementary material read; unavailable/unread items and their consequence: [source repository](https://github.com/khuck/zerosum) is linked by the paper but was not audited or run; no separate supplement read. Claims concern this manuscript's prototype, not current software.
- Full/partial status and reason: **Full paper read**. In particular, §3.2 p.5 disclaims automatic diagnosis, §3.4 p.6 separates CPU activity from useful work, and §4.1 p.9 scopes overhead to repeated miniQMC executions.
- Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

ZeroSum targets configuration validation through joint application/system monitoring available to ordinary users. A preloaded C++ library samples Linux process/thread information, uses optional hwloc and accelerator APIs, records MPI communication and writes summaries/time series. It samples once per second in the reported experiments. Polling can miss shorter-lived threads; older OpenMP runtimes require a less reliable thread-discovery method. The monitor itself occupies a configurable hardware thread.

The authors report testing several CPU/GPU platforms but present performance examples on Frontier. Its nodes have 64-core AMD CPUs, two hardware threads per core and four MI250X devices, each with two compute dies. The main demonstration uses CPU-only MPI+OpenMP miniQMC, problem size [2,2,2], AMD 5.2.0 compiler and Cray MPI wrappers: eight MPI ranks and seven OpenMP threads per rank. Three launch/binding configurations illustrate diagnosis. A GPU-offload listing and a 512-rank communication heatmap illustrate other measurements, not controlled correction trials.

For overhead, the authors repeat miniQMC ten times with and without ZeroSum within the same Frontier allocation, for one and two OpenMP threads per core. They report means, dispersion and t-test results. Randomization/order, broader workload coverage and the precise meaning of the reported ± terms are not established. There is no corpus of naturally occurring misconfigurations, detector ground truth, false-positive evaluation or user study.

## Extracted evidence

**Synthesis use.** Retain the constructed miniQMC launch comparison as direct conditional concurrency evidence, while treating the no-additional-speedup binding result as a placement qualification. The tool provides runtime measurement rather than automatic diagnosis. Keep correction timings separate from the ten-run monitoring-overhead study; no population defect rate or universal binding remedy follows. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Thread count can exceed effective task CPU assignment | §4 p.8, Tables 1–2 | With `OMP_NUM_THREADS=7`, `srun -n8` confines the ordinary OpenMP threads to one core per process. Adding `-c7` allows seven cores; reported runtimes are 63.67 and 27.33 seconds. | Constructed miniQMC example under Frontier defaults; the configuration timings are not presented as replicated population estimates. | Demonstration | Effective concurrency; Placement and visibility; Effective submission semantics (valid resolution context) | Support: constructed thread/CPU-assignment intervention under stated Frontier defaults |
| Binding is a distinct issue from requesting cores | §4 pp.8–9, Table 3 | Adding `OMP_PROC_BIND=spread` and `OMP_PLACES=cores` reduces migration/context switches; runtime is 27.40 seconds, similar to the seven-core unbound case. | Does not demonstrate a further speedup from binding in this small case. | Demonstration | Placement and visibility | Qualification: additional binding changed migration but did not improve the illustrated runtime |
| Measurement is implemented; automatic diagnosis is future work | §3 opening p.4; §3.2 p.5 | Prototype supports measurement/reporting phases but explicitly lacks automatic misconfiguration detection/reporting. | Requires interpretation and knowledge of a good platform/application configuration. | Implemented-capability boundary | Not assigned | Method; Qualification: monitoring exists, automatic misconfiguration diagnosis is future work |
| Busy does not necessarily mean useful | §3.4 p.6, Listing 2 p.7; Figs.6–7 p.9 | CPU time/state and affinity reveal resource use; the paper explicitly places instruction/code efficiency outside scope and notes noisy `/proc` samples. | GPU synchronization and helper threads complicate a simple utilization threshold. | Measurement qualification | Capacity and scaling; Placement and visibility | Method; Qualification: activity and affinity measurements do not establish useful-work efficiency |
| Monitoring perturbation depends on contention | §4.1 p.9, Fig.8 | Ten-run comparisons show no detected mean difference with one thread/core; two threads/core add an average 0.2752 seconds, about 0.5%. | Short single-proxy experiments; a nonsignificant t-test does not prove zero overhead or equivalence. | Measurement | Effective concurrency | Method; Qualification: measured monitoring perturbation depends on thread contention |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concrete Slurm/OpenMP launch case; deliberately constructed, single proxy. | Strong existence evidence, no estimate of prevalence or typical loss. |
| Measurement and comparison | Affinity/context-switch evidence explains the intervention; useful computation is not directly measured. | Combine configuration text with observed effective allocation. |
| Dependence and uncertainty | Overhead has ten repetitions per condition in one allocation; configuration cases lack comparable repetition detail. | Keep overhead statistics separate from correction timing examples. |
| Transparency and reproducibility | Source link, launch commands, compiler and problem size reported; this review did not execute artifacts. | Reproducible-looking recipe, not independently reproduced result. |
| Context and transferability | Site-reserved cores, helper-thread exceptions and heterogeneous indexing affect interpretation. | Static rules need resolved settings/site context; defaults cannot be assumed universal. |

## Implication for the Slurm review

- Supported contribution: direct prior art for observing requested/effective CPUs versus application concurrency, and a concrete configuration-mismatch example.
- What this paper does not establish: an implemented automatic script checker, representative defect frequency, universal binding prescription or end-to-end savings across production workloads.
- Tentative information requirement: **script text/resolved environment, site defaults, hardware topology and runtime evidence**. Some explicit thread/request inconsistencies may be statically suspect; actual affinity and helper threads require more context.
- Conflicting or qualifying evidence: extra binding did not improve the illustrated runtime; monitoring can itself contend; idle CPU time may accompany useful GPU work.
- Relevant follow-up references: Jobstats (2023, DOI10.1145/3569951.3604396), TACC Stats (2014, already separately read), and hardware-locality work. These references are not newly read evidence; original Slurm is owned by another lane.
- Final inclusion decision and remaining checks: include as direct configuration evidence and runtime-tool prior art; preserve prototype limits and exact author edition; human validation pending.
