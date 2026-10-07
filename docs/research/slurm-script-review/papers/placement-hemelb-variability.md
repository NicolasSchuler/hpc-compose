# Exascale potholes for HPC: Execution performance and variability analysis of the flagship application code HemeLB

## Identity and relevance

- Authors, year, venue/publication status: Brian J. N. Wylie; 2020 IEEE/ACM HUST/ProTools workshop paper.
- DOI/arXiv and primary source URL: DOI [10.1109/HUSTProtools51951.2020.00014](https://doi.org/10.1109/HUSTProtools51951.2020.00014), corroborated by the EU project's [publication listing](https://cordis.europa.eu/project/id/824080/results); [institutional manuscript](https://juser.fz-juelich.de/record/885773/files/ProTools20_A4.pdf).
- Exact edition, retrieval date, local source path: 12-page institutional manuscript with artifact appendix, retrieved 2026-10-03 from the JSC publication attachment; `/private/tmp/icpe-slr-corpus/placement/hemelb-2020.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Direct**, because actual Slurm rank/core/memory flags, energy-profile controls and exclusion clauses are reported. Negative evidence on limits of script-only diagnosis (questions 1, 3, 4).
- Related reports/shared dataset or study family: POP2 assessment report DOI10.5281/zenodo.4105742 and deposited Scalasca analyses describe the same investigation; do not count them as independent studies.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **12 PDF pages**, complete untruncated **1-4, 5-8, 9-12**.
- Main sections, appendices, references, tables and figures covered: I-IV, acknowledgments, all 23 references, Appendix A-C including instrumentation/filter commands, Figures 1-6, Tables I-II.
- Visual inspection performed and extraction gaps resolved: pp. 3-8 and 10, all figures/tables. Table I values missing from text extraction recovered visually; several prose/figure inconsistencies retained below.
- Supplementary material read; unavailable/unread items and their consequence: appendix read; linked assessment report, raw/deposited summaries and trace archives not independently read or reanalysed. Author explicitly says some software/data artifacts are not publicly maintained.
- Full/partial status and reason: **full_read**, complete supplied paper and embedded appendix; external artifacts unverified.
- Human validation: pending; AI-produced record; parent checking pending.

Methods II-B/C (pp. 2-3) separate simulation time from initialization and document instrumentation reduction. Results II-D/H (pp. 3-9) first isolate persistent faulty nodes, then diagnose different run-dependent slow processes. Appendix C (p. 12) supplies the Slurm controls and precise counter/instrumentation settings; Discussion III-C (p. 10) explicitly limits advance node exclusion when affected cores cannot be predicted.

## Research question, design, and context

The case study asks why a strongly scaling, MPI-only blood-flow simulation unexpectedly slows at large scale. A 21.15-GiB circle-of-Willis geometry contains approximately 10.15 billion lattice sites. Timing covers 5,000 simulation steps without intermediate/final output; initialization is excluded from detailed traces and can dominate whole-job time. SuperMUC-NG has dual 24-core Skylake nodes: 144 with 768 GiB and 6,336 with 96 GiB, with OmniPath and a pruned inter-island network. Small cases use fat nodes; 9,216 processes cannot fit the available thin-node memory. The largest successful configuration is 6,452 nodes/309,696 processes.

Intel compiler/MPI 19.0.4.243, Score-P 5.0, Scalasca 2.5 and hardware counters are specified. Launch uses 48 processes/node, one/core, local memory and core binding; hardware siblings are unused. `--ear=off` permits counter access and selects the performance profile without dynamic frequency changes. Generally one execution per scale was made during normal operation; the largest runs used a dedicated post-maintenance session. Diagnostic paired runs and additional systems are comparisons, not a randomized replicated trial. Filtered instrumentation adds approximately 3%, or under 4% in the appendix. No confidence intervals are given.

## Extracted evidence

**Synthesis use.** The diagnostic case contributes negative evidence against attributing poor performance to scripts or assuming explicit binding is sufficient. Confirmed faulty nodes support a conditional exclusion intervention, while run-dependent variation and unavailable causal controls motivate runtime diagnosis rather than static placement predictions or universal hardware-mode remedies.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Explicit binding does not ensure fast execution | II-B, p. 2; App. C, p. 12 | `--ntasks-per-node=48 --cpus-per-task=1 --cpu-bind=cores --mem-bind=local` fixes one process/core and socket-local allocation, yet major slowdowns occur. | No bound/unbound ablation; evidence against sufficiency, not against binding usefulness. | Configuration / observation | Placement and visibility | Qualification: valid explicit bindings do not ensure fast execution |
| Runtime diagnosis can justify node exclusion | II-D, pp. 3, 5-6; App. C | Recurring outliers map to two nodes; later diagnostics find faulty DIMMs. Explicit exclusions enable approximately fivefold faster large simulations. | Hardware faults, not erroneous rank/thread arithmetic; requires observed node health. | Intervention / diagnosis | Placement and visibility | Support; Qualification: exclusion addresses diagnosed hardware faults, not script arithmetic |
| Identical assignments can vary in speed | II-F/G, pp. 6-7; Fig. 5 | Consecutive same-partition runs have identical lattice assignment and communication counts, but slow outlier ranks change. Maxima 1,144.8 and 1,132.4 s exceed the usual approximately 1,000-s maximum by about 14%. | This is a process computation-time comparison; mean is 810 s, not the reference denominator. | Paired observation | Placement and visibility | Qualification; Method: identical work assignments can have different slow ranks |
| Counter evidence narrows explanations | II-G/H, pp. 7-9 | Actual/reference cycles correlate; dynamic frequency changes are absent. Slow processes correlate strongly with memory-wait stall cycles. | Privileged uncore counters are unavailable; snoop-filter explanation relies partly on related hardware studies. | Measurement / inference | Not assigned | Method; Qualification: counters narrow but do not fully establish the hardware explanation |
| Static avoidance has a boundary | III-C, p. 10 | Run-dependent affected cores cannot be named before launch; authors propose reactive balancing. | Proposed adaptation not implemented/evaluated here; task migration can harm locality. | Author interpretation | Placement and visibility | Qualification; Unresolved: run-dependent slow cores cannot be predicted before launch |
| Hardware-thread/SNC changes are not universal remedies | III-A; Table II, pp. 9-10 | Similar variability occurs on systems with disabled hardware threading or SNC enabled. 1-GiB pages proposed elsewhere are unavailable on the investigated production systems. | Cross-system observational comparison, not controlled setting ablation. | Observation / limitation | Placement and visibility; Preparation and runtime environment (runtime policy tuning) | Qualification: cross-system observations do not isolate hardware-mode remedies |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | One detailed flagship case, targeted cross-system checks and explicit Slurm controls. | Useful negative case; no population error rate. |
| Measurement and comparison | Trace/counter diagnosis plus confirmed faulty DIMMs; node/memory classes and dedicated sessions vary with scale. | Strong localization evidence; avoid assigning every scaling change to configuration. |
| Dependence and uncertainty | Mostly single scale runs; thousands of processes/steps are dependent observations. | Do not turn process count into experimental replication. |
| Transparency and reproducibility | Detailed appendix, versions and deposited analyses; some artifacts private and no exact HemeLB revision. | Reproduction partly supported, not independently verified. |
| Context and transferability | Memory-access-specific variability and shared-network effects persist despite valid bindings. | Runtime evidence is essential for causal diagnosis. |

Material discrepancies: II-D gives load balance 0.49 for 300,000 processes, but Figure 3 shows 0.16; 0.49 appears in the 13,824-process Figure 2. II-E describes computation scaling above 0.87 and communication efficiency above 0.97, while Table I reaches **0.61 and 0.92** respectively at 309,696 processes. Figure 1 uses 864 processes as baseline; Table I uses 1,152, and its global efficiency is the product of parallel efficiency and computation scaling, not interchangeable with the abstract's strong-scaling summary. Prefer specific table/figure denominators over generalized prose.

## Implication for the Slurm review

- Supported contribution: runtime-aware node exclusions; explicit binding/energy settings as measurement controls; negative cases separating bad performance from bad scripts.
- What this paper does not establish: a universal binding recipe, static prediction of run-dependent slow cores, or validity of every proposed snoop-filter remedy.
- Tentative information requirement: script plus topology, node health, application phase, workload decomposition and runtime counters/traces.
- Conflicting or qualifying evidence to preserve: repeatable work need not yield repeatable performance; initialization and simulation metrics differ; no inter-island advantage was observed in this case.
- Relevant follow-up references: [15-17] HPL/DGEMM and Intel memory variability; [21-22] reactive load balancing. Discovery candidates only.
- Final inclusion decision and remaining checks: include as direct negative/diagnostic evidence; external artifacts and human validation pending.
