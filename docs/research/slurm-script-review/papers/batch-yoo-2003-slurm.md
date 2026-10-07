# SLURM: Simple Linux Utility for Resource Management

## Identity and relevance

- Published study: Andy B. Yoo, Morris A. Jette and Mark Grondona, JSSPP 2003, LNCS 2862, pp.44–60; DOI [10.1007/10968987_3](https://doi.org/10.1007/10968987_3).
- **Edition actually read:** April 3, 2003 LLNL preprint UCRL-JC-147996, whose author order is Morris A. Jette, Andy B. Yoo, Mark Grondona. [Primary OSTI PDF](https://www.osti.gov/servlets/purl/15003520), retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/yoo-2003-slurm-jsspp-preprint.pdf`.
- Reader/lane: review_batch_configuration, AI; batch-job configuration.
- **Direct architectural evidence:** establishes allocation, job-step and launch-environment distinctions needed to interpret resource requests. It is not an empirical study of configuration mistakes.
- The initially queued OSTI URL ending `15004417` is a different, 27-page Jette/Grondona ClusterWorld report with the same title. Its first four pages revealed the mismatch; it was not counted as read. The JSSPP preprint and published chapter are one study family, not separate records.

## Full-reading receipt

- All **18 PDF pages** read as **1–5, 6–9, 10–13, 14–18**, without truncation: two cover/disclaimer pages and numbered main pp.1–16, sections 1–6, acknowledgments and all 20 references. No appendices.
- All seven figures visually inspected on PDF pp.6–7, 10–13 and 17. There are no tables. Correct preprint extraction was legible; corrupted fonts in the initially mismatched report were not used as evidence.
- Beyond-abstract observations: independent steps can use subsets of one allocation (main p.3); the script launches on the first allocated node (main p.11); its completion differs from a step's completion (main p.11); future preemption/checkpoint support is explicitly prospective (main p.15).
- The final publisher edition and source revision were not compared. No separate supplement is identified. Full reading applies to this identified preprint, not a claim that the final chapter is identical. **Human validation pending; AI-produced record**.

## Research question, design, and context

The authors propose a scalable, portable resource manager separating resource management from scheduling policy. The paper describes node/controller daemons, plugins, authentication and three historical srun launch modes. The system assigns allocations and permits tasks to run in steps inside them; scheduler policies and site settings determine availability.

A small performance section measures execution of `/bin/hostname`, with two tasks per node, on varying sizes of an approximately 1,000-node LLNL cluster. RMS and IBM LoadLeveler are comparators. Hardware, precise software versions, repetition counts and timing uncertainty are not reported sufficiently to reconstruct the experiment. Figure 7 extends Slurm/RMS to 950 nodes, while plotted LoadLeveler points cover only the smaller sizes. No production-script sample, error taxonomy, efficiency metric or checker is evaluated.

## Extracted evidence

**Synthesis use.** The historical Slurm account establishes allocation/step lifetimes, inherited launch context and separate submission/completion outcomes. These architectural mechanisms preserve valid subset steps and omitted counts; a limited startup microbenchmark supports studying launch cost without establishing current defaults or script-defect occurrence. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Allocation is distinct from execution | §2, main p.3/PDF p.5 | One job can contain a step using all its nodes or several steps independently using subsets. | Allocation-versus-single-command count inequality is not sufficient evidence of waste. | Architecture | Steps and lifecycle; Capacity and scaling | Background; Qualification — subset steps are legitimate within an allocation |
| A batch script is a controller for steps | §3.5.2, main pp.10–11/PDF pp.12–13; Figure 5 | The script runs on one allocated node and can invoke multiple srun steps; step completion releases that step, while script completion ends the job. | Describes the historical implementation, not present-day defaults or every launcher. | Architecture | Steps and lifecycle | Support; Qualification — the historical design distinguishes step release from job termination |
| Environment supplies implicit launch context | §3.5.3, main pp.11–12/PDF pp.13–14; Figure 6 | An srun inside an allocation reads its environment/options and can launch across the allocation without repeating explicit counts. | Current exact option precedence requires contemporary documentation. | Architecture and default behavior | Effective concurrency; Effective submission semantics (valid resolution context) | Background; Qualification — inherited counts can be valid, with current precedence unverified |
| Runtime setup extends beyond command text | §2.1, main p.4/PDF p.6 | Node launch includes limits, identity, environment, working directory, interconnect and prolog setup. | An apparently correct command can still depend on site state. | Mechanism | Preparation and runtime environment (runtime compatibility); Effective submission semantics (resolution mechanism) | Background — node-launch architecture depends on site setup beyond the command |
| Submission acceptance is not task completion | §3.5.2, main pp.10–11; Figure 5 | Batch submission returns before queued execution; subsequent task and script exit statuses are collected separately. | Useful conceptual distinction, not a measured failure rate. | Mechanism | Steps and lifecycle | Background — asynchronous submission and separate exit statuses are architectural context |
| Startup depends on manager and scale | §5, main pp.14–15/PDF pp.16–17; Figure 7 | The authors report Slurm close to RMS and roughly 80 times faster than LoadLeveler for tested sizes. | Trivial hostname workload; unequal plotted scale coverage; no uncertainty or matched-system detail. | Limited benchmark | Task granularity and scheduler load | Support; Qualification — historical launch-cost microbenchmark with incomplete comparison controls |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Authoritative early design, but no sampled user configurations. | Use for concepts, never mistake prevalence or contemporary policy. |
| Measurement and comparison | Single microbenchmark with incomplete machine/version controls; baseline coverage differs. | Historical startup comparison is not a general application-performance result. |
| Dependence and uncertainty | Repetition and spread absent; scaling points share an implementation and cluster. | No statistical confidence or universal scaling guarantee. |
| Transparency and reproducibility | Detailed diagrams and a precisely identified public preprint; incomplete references and final-version differences remain. | Cite this edition for page evidence; do not silently substitute final chapter claims. |
| Context and transferability | The paper uses historical srun batch/allocate modes and disjoint partitions. | Do not turn old syntax, partition assumptions or planned features into current Slurm rules. |

## Implication for the Slurm review

- Supports the conceptual basis for resolving allocations, steps, inherited execution context and separate submission/execution outcomes.
- Does not establish bad-practice prevalence, node waste, present-day submission validation or modern scheduler defaults. General architectural sophistication is not checker evidence.
- Information requirements: allocation identity, complete step structure, inherited environment, site launch configuration and runtime outcome.
- Preserve benign alternatives: a step can intentionally use only part of an allocation; later steps may consume other resources; omitted literal sizes can inherit the allocation.
- Follow-up references: the LLNL survey of batch/resource managers and contemporary Slurm architecture. They are discovery pointers only here.
- Include as **Direct historical architecture**, with a limited startup benchmark. Final-edition comparison and human validation remain pending.
