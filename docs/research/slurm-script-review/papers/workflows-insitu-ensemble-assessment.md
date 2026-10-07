# Performance assessment of ensembles of in situ workflows under resource constraints

## Identity and relevance

- Authors/year/venue: Tu Mai Anh Do, Loïc Pottier, Rafael Ferreira da Silva, Silvina Caíno-Lores, Michela Taufer, Ewa Deelman; *Concurrency and Computation: Practice and Experience*, 2023 issue, online 2022.
- Identifier: [10.1002/cpe.7111](https://doi.org/10.1002/cpe.7111); complete [author-hosted manuscript](https://rafaelsilva.com/files/publications/do2022cpe.pdf).
- Exact edition: 18-page special-issue manuscript with production placeholders and `DOI: xxx/xxxx`; PDF created 8 June 2022, retrieved 2026-10-03 to `/private/tmp/icpe-slr-corpus/workflows/insitu-ensemble-assessment.pdf`. Wiley publisher page returned 403. Full manuscript is available; final publisher text/version equivalence not checked, not a main-text access gap.
- Reader/lane: AI `/root/remaining_workflows`; workflow execution continuation.
- Relevance: **Supporting HPC evidence**, questions 1/3/4: user core allocation, node placement, simulation stride and in-memory transport affect useful execution and interpretation of efficiency. Evaluated scheduler/version and exact Slurm scripts are not reported.
- Family: explicitly extends *Assessing Resource Provisioning and Allocation of Ensembles of In Situ Workflows* (2021, reference 11), plus earlier single-simulation/analysis models (references 21-22). These are shared study lineage, not assumed independent replications. The existing CCGrid 2022 in-situ record uses genome workflows/Pegasus/Decaf; this uses molecular dynamics/DIMES, so the experiments are not the same dataset merely because authors overlap.

## Full-reading receipt

- **18 pages**, sequential untruncated **1-4, 5-8, 9-12, 13-15, 16-18**; §§1-7, acknowledgements and all 33 references; no appendix/designated supplement.
- All Figures **1-11** and Tables **1-6** visually inspected on rendered pp. **3, 5-9, 11-15**, including metric equations, placement diagrams, memory failure and scale curves.
- DIMES/TAU/GROMACS source, external predecessor texts and raw performance data not audited/run. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: §3 p. 7 defines efficiency including I/O-active time; §3.4 p. 8 finds surplus analysis cores increase idle time; p. 9 reports a memory-exhausted placement; §4 pp. 10-13 embeds placement/resource preferences in the metric; §5.2 p. 15 leaves the 32-member decline unexplained empirically.

## Research question, design, and context

The paper asks how to compare ensembles whose simulations and multiple in-situ analyses share limited nodes. Each independent member has one simulation and at least one analysis, launched concurrently. Synchronous exchange prevents a simulation overwriting unread data; no buffering is assumed. The model approximates steady-state runtime across many steps as step count times the slowest simulation/analysis stage.

Cori Haswell nodes have two 16-core Xeon E5-2698 v3 processors, 128 GB RAM and Aries networking. DIMES stages data in simulation-node memory; TAU measures components. The molecular workload uses GROMACS all-atom GltPh protein simulation with 2-femtosecond steps and matrix-eigenvalue analysis. Strides 2,000 and 30,000 are mentioned; the full assignment across every comparison is not explicit. Initial experiments assign 16 physical simulation cores and eight analysis cores; later fixed-budget comparisons use eight/four. Placement variants span one to three nodes for one/two members and one to four analyses per member. Five trials are reported. Software versions, input seed population, exact launch commands, scheduler settings and error-bar meaning are not completely reported.

Resource efficiency normalizes nonidle activity, including data I/O, rather than useful CPU counters. Ensemble indicators combine component efficiency, allocated cores, node-sharing ratio and total nodes, using mean minus population SD across members. That across-member SD is not a replicate confidence interval. The composite preferences are a proposed assessment design, not a ground-truth optimizer or evaluated automatic reconfiguration system.

## Extracted evidence

**Synthesis use.** The coupled-workflow measurements support conditional core allocation, placement and memory-feasibility analysis while challenging occupancy-based judgments. Interference can raise the defined efficiency as analyses slow, and memory failure is retained; composite indicators are proposed methods, with the larger-ensemble decline and its staging explanation unresolved.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Traditional counters alone can rank placements poorly | §2.3 pp. 5-6, Figs. 3-5; Table 2 | Coupled heterogeneous co-location C1.5 gives the best makespan despite higher cache-miss measures than some alternatives. | One application/setup; cache misses alone are not a portable adverse-practice detector. | Measurement | Placement and visibility | Qualification; Method: cache counters alone do not rank useful placement performance |
| Useful activity and occupancy differ | §3 pp. 6-8, Eqs. 1-2 | Step time follows the slowest synchronous stage; efficiency includes compute/read/write activity relative to that step time. | High I/O-active time or slowed components need not mean more useful throughput. | Defined model/qualification | Capacity and scaling; Steps and lifecycle | Method; Qualification: synchronous bottlenecks and I/O-active time define the metric |
| Excess cores can fail to improve bottleneck-limited performance | §3.4.1 p. 8, Fig. 7 | With simulation fixed at eight cores/stride 2,000, one/two analysis cores bottleneck; four through 32 have the same minimum step makespan, with four giving the highest defined efficiency among the settings that minimize makespan. | Tested settings, not exhaustive optimum or universal core ratio. | Measurement | Capacity and scaling | Support; Qualification: more analysis cores leave the measured bottleneck unchanged |
| Interference can inflate efficiency; dense placement can fail | §3.4.2 pp. 9-10, Fig. 8; Table 3 | Dedicated placement with six memory-intensive analyses slows them toward simulation speed, raising the metric; the eight-analysis configuration exhausts memory and has no plotted result. | Failure is a censored outcome, not evidence of performance parity. | Measurement/counterexample | Placement and visibility; Capacity and scaling | Support; Qualification: interference inflates efficiency and dense placement exhausts memory |
| Composite indicators encode resource/placement preferences | §4 pp. 10-13 | Indicators normalize efficiency by core demand/node provisioning and reward coupled placement; ensemble aggregation penalizes across-member variability. | Heuristic design, not independently validated optimality criterion. | Analysis method | Placement and visibility; Capacity and scaling | Method; Qualification: composite resource preferences are not validated optimality criteria |
| Tested ensemble scale does not establish unlimited scaling | §5.2 p. 15, Fig. 11 | For 4/8/16/32 members, co-located configurations lead the composite comparison, but the best indicator declines at 32. | Repeated two-node unit with eight/four cores and one analysis; staging congestion is an author hypothesis, not proven diagnosis. | Measurement/author explanation | Placement and visibility; Capacity and scaling; Storage and staging | Qualification; Unresolved: larger-ensemble decline and staging-congestion explanation remain unresolved |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Actual Cori allocation/core/placement experiments, one MD/analysis workload. | Supporting configuration evidence; no general user-script survey. |
| Measurement and comparison | Five trials and multiple metrics; composite encodes preferences, some conventional second-set metrics omitted for space. | Preserve raw makespan/failure evidence; composite score alone does not validate a remedy. |
| Dependence and uncertainty | Explicit expanded 2021 report; member variability differs from trial uncertainty. | One report family; do not count predecessor results as independent support. |
| Transparency and reproducibility | Equations, placement tables and hardware clear; manuscript placeholders and missing versions/artifacts. | Main text fully read; publisher comparison and run reproduction unverified. |
| Context and transferability | Synchronous memory staging, memory-bound analyses, fixed molecular workload. | Need dependency/buffering semantics, memory demand and runtime measurements. |

The highest metric may reflect slowed analyses rather than faster useful work (§3.4.2); memory failure must remain alongside completed configurations. §5.1 pp. 13-14 omits traditional metrics for its second experiment set, limiting independent cross-check. Adaptive ensembles and scheduling driven by these indicators are future work (§7 p. 16), not evaluated detector behavior.

## Implication for the Slurm review

- Contribution: retain overprovisioned analysis cores, memory-heavy co-location and synchronous pipeline imbalance as conditional practices; collect useful throughput/makespan and allocation use rather than a single efficiency counter.
- Does not establish: current Slurm prevalence, universally optimal co-location, a validated composite detector, or a proven explanation of the 32-member decline.
- Information requirement: **resolved component graph, core/node and memory demands, site topology, workload semantics and runtime evidence**. Component resource text cannot reveal interference by itself.
- Qualifications: more cores can leave the bottleneck unchanged; apparent efficiency can rise when useful components slow; a placement may exhaust memory. Co-location's merit is workload-specific.
- Follow-ups: the 2021 provisioning report and single-workflow predecessors are discovery/family references not fully read in this assignment; source/data identity needs checking before future independent-study counts.
- Decision: **Include, Supporting HPC evidence, full_read**; human validation and publisher-edition comparison pending. Distinguish the DIMES molecular experiments from the existing Decaf genome record.
