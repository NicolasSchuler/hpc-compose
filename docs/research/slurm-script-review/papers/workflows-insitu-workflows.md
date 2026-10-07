# Accelerating Scientific Workflows on HPC Platforms with In Situ Processing

## Identity and relevance

- Authors/year/venue: Tu Mai Anh Do, Loïc Pottier, Orcun Yildiz, Karan Vahi, Patrycja Krawczuk, Tom Peterka, Ewa Deelman; CCGrid 2022, pp. 1-10.
- Identifier: [10.1109/CCGrid54584.2022.00009](https://doi.org/10.1109/CCGrid54584.2022.00009), confirmed by [author-group publication list](https://scitech.group/publications).
- Exact source: [author-hosted manuscript](https://web.cels.anl.gov/~tpeterka/papers/2022/do-ccgrid22-paper.pdf), retrieved 2026-10-03 to `/private/tmp/icpe-slr-corpus/workflows/insitu-workflows.pdf`; publisher revision not compared.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Direct**: explicit Slurm-per-task versus single-allocation deployment and workflow communication/resource settings on Cori (questions 1, 3, 4).
- Family: Pegasus/PMC/Decaf; PMC and task-clustering predecessors have separate records. These are new experiments, not independent tests of the whole Pegasus design.

## Full-reading receipt

- **10 pages**, complete sequential untruncated ranges **1-3, 4-6, 7-10**, covering §§I-VI, acknowledgements, 34 references, Tables I-III and Figures 1-8.
- Rendered pp. **7-9** inspected for normalized results, strong/weak scaling and error bars. This reveals material disagreement between abstract, prose and figure, retained below.
- No appendix/designated supplement. Workflow repositories and exact commits are linked but not audited/run. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: p. 4 requires edits to user application I/O through Decaf put/get calls; p. 5 defines queue-excluded constructed timing; Table III allocates extra simultaneous resources for Decaf; p. 9 leaves automatic sub-workflow selection as future work.

## Research question, design, and context

The study asks whether coupling Pegasus sub-workflows through Decaf's MPI data exchange can replace costly files. Users label grouped jobs and supply Decaf's location; applications also replace file calls with Decaf primitives. Unlike dependency-ordered file jobs, communicating Decaf jobs must run concurrently. Therefore the change affects execution topology, node demand and data transport together.

Experiments use Cori Haswell CPU nodes (32 cores, 128 GB, Aries), Slurm regular queue, Pegasus 5.0.2dev commit `9bb674f6f`, Decaf `ad6ad82` and HTCondor 8.8.1. Every task gets a dedicated node to avoid interference. A five-job synthetic chain reads/writes 1-16 GB, optionally sleeping two seconds/GB to emulate computation. The genome experiment uses one chromosome and only the Individuals plus Individuals_Merge sub-workflow, selected after profiling; remaining analysis/staging steps are not evaluated in the headline comparison.

Three configurations differ: VANILLA submits each task separately; PMC clusters tasks in one allocation but retains file communication; PegDecaf uses MPI exchange in one allocation. Synthetic PMC uses one node, PegDecaf five simultaneous nodes. Genome PMC uses k nodes, PegDecaf k+1. VANILLA timing sums chain task runtimes or adds the longest Individuals runtime to merge time, excluding queueing and not preserving actual start gaps. PMC uses measured walltime; PegDecaf uses the longest concurrent-task time. Thus reported “makespan” has configuration-specific construction and does not measure submission-to-completion turnaround or charged node-hours.

Synthetic results average ten runs; genome results average five; I/O characterization uses three. Error-bar definitions are not clearly stated. Strong scaling varies k=1-16 on fixed chromosome data; weak scaling assigns 5,000 lines/Individuals task up to k=32. Table I's motivating profile mixes a “sum” footnote with prose taking maximum time per parallel job class, and expressly disclaims actual makespan.

## Extracted evidence

**Synthesis use.** The in-situ comparisons support a conditional storage/communication and lifecycle tradeoff, including small-transfer regressions and increased simultaneous node demand. Application code, transport, concurrency and allocation size change together, timing constructions exclude queues, and conflicting headline values prevent an isolated scheduler benefit or unqualified speedup claim.

| Claim/practice | Locator | Finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Changing the communication model changes required simultaneous resources | §§III-D, V-B pp. 4-7; Table III | In situ requires all grouped jobs live together: five rather than one node for the synthetic chain, and k+1 rather than k for the genome sub-workflow. | Application I/O changes required; not a transparent script-only optimization. | Configuration/mechanism | Storage and staging; Steps and lifecycle; Capacity and scaling | Support; Qualification: application I/O and unequal simultaneous resources change together |
| MPI overhead can make small-transfer cases slower | §V-C p. 7, Figs. 5-6 | Without sleep, PegDecaf is slower at 1-2 GB and starts outperforming VANILLA at 4 GB; authors report up to 62% lower constructed makespan at 16 GB. | Synthetic five-job chain, more simultaneous nodes for Decaf; historical implementation. | Measurement | Storage and staging | Support; Qualification: small transfers regress; larger-case gains use extra simultaneous nodes |
| Communication/computation overlap changes the crossover | §V-C p. 7, Fig. 6 | With two seconds/GB sleep, Decaf outperforms from 2 GB and the reported maximum reduction is 71% at 16 GB. | Sleep emulates dependency timing, not computational contention; no equal-node-hour comparison. | Measurement | Storage and staging; Steps and lifecycle | Support; Qualification: sleep-based overlap and unequal node-hours limit transfer |
| File count and per-task I/O motivate grouping choices | §IV-B pp. 5-6, Table II | Each Individuals job writes 2,504 output files regardless of k; splitting to more jobs multiplies metadata operations even as per-job data size shrinks. | One chromosome, k=2/5/10/16 characterization; Decaf selection is manually informed by this workload. | Measurement/design | Storage and staging; Task granularity and scheduler load | Support; Method: task/file counts inform manual grouping for the selected workload |
| Genome timings improve under the combined strategy | §V-C p. 8, Fig. 7 | PegDecaf has lower plotted time across tested k and near-linear strong scaling; the exact claimed aggregate gain is inconsistent across locations. | Selected sub-workflow; changing transport, concurrency and node count. No 22–30-fold claim is supported by the plotted comparison. | Measurement with reporting conflict | Storage and staging; Steps and lifecycle; Capacity and scaling | Support; Qualification; Unresolved: combined strategy and inconsistent effect wording |
| Weak-scaling efficiency remains below ideal | §V-C pp. 8-9, Fig. 8 | At k=32 the figure shows PegDecaf roughly 0.8 efficiency versus roughly 0.64-0.65 for file approaches, defined relative to each engine's k=1 time. | Approximate graphical readings; denominator is each engine's own baseline, not CPU efficiency. | Measurement | Capacity and scaling | Qualification; Method: engine-specific scaling baselines are not CPU efficiency |

## Appraisal

| Domain | Judgment/reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Actual Slurm deployment, one synthetic chain and one selected scientific sub-workflow. | Direct configuration example; narrow application transfer. |
| Measurement/comparison | Queue time excluded, timing definitions differ, resource count/concurrency/code change together. | No isolated MPI-versus-files or end-to-end scheduler speedup. |
| Dependence/uncertainty | Replication counts stated; error meanings sparse and plots/prose conflict. | Use conditional trends and explicitly qualified values. |
| Transparency/reproducibility | Versioned software and workflow repositories provided. | Artifact audit and publisher-version comparison remain pending. |
| Context/transferability | MPI-capable Cori CPU nodes, memory-holding and concurrent placement required. | Need memory/resource availability and workload I/O semantics before transfer. |

Material discrepancy: the abstract says **22-30 times**, but §V-C and conclusion say **22%-30%**. Figure 7b, labeled normalized to VANILLA, instead appears approximately 77% at k=1 and 55% at k=16, implying about 23%-45% reductions. Its k=16 PMC point is around 80%, so a comparison against PMC would produce a different denominator. The text does not resolve this. Do not adopt a fold-speedup, repair the denominator silently, or state the prose range as conclusively verified.

## Implication for the Slurm review

- Contribution: task grouping can enable alternate data exchange and overlap, but adds simultaneous resource requirements. Communication choice is conditional on transfer size, compute balance and memory, not inherently beneficial.
- Does not establish: universal file-I/O smell, literal 22-30-fold speedup, complete-genome turnaround improvement, or reduced charged allocation cost.
- Information requirement: dependency and communication graph, application I/O API, transfer size, memory requirement, concurrent node geometry, site filesystem and runtime measurements.
- Qualification: strongest reported mechanisms require program changes and manual group selection, beyond static Slurm script checking.
- Follow-ups: *Performance characterization of scientific workflows for the optimal use of burst buffers* and *Heterogeneous hierarchical workflow composition* are discovery candidates, not full-read evidence.
- Decision: **Include, Direct, full_read**; human validation and discrepancy resolution pending.
