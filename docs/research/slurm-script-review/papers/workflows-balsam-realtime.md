# Toward Real-time Analysis of Experimental Science Workloads on Geographically Distributed Supercomputers

## Identity and relevance

- Authors/year/status: Michael Salim, Thomas Uram, J. Taylor Childers, Venkat Vishwanath, Michael E. Papka; 2021 preprint. Ignore the retained “Conference’17” template header as a publication identifier.
- Source/edition: [arXiv:2105.06571v2](https://arxiv.org/abs/2105.06571v2), 2 July 2021; retrieved 2026-10-03, `/private/tmp/icpe-slr-corpus/workflows/balsam-realtime.pdf`.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Direct**: compares batch-per-task submission, including Slurm, with pilot execution; varies staging batches and allocation blocks with concrete throughput/latency consequences (questions 1, 3, 4).
- Family: Balsam; distinct distributed-service experiments from the 2018 dynamic-workflow paper. A 2019 near-real-time Balsam report is a related precursor; overlap not independently audited. One paper across arXiv versions.

## Full-reading receipt

- **13 pages**, verified by `pdfinfo`; sequential untruncated reads **1-4, 5-8, 9-11, 12-13**.
- All sections 1-5, listing, Table 1, Figures 1-14 and all 40 references read; no appendix or designated supplement.
- Visual checks pp. **8-9, 11** resolved inherited figure labels, histograms, transfer batch values and utilization timelines. Other diagrams/captions were legible in extraction.
- Linked code, APIs and datasets not separately audited; experiments not rerun. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: §4.1.2 explicitly reserves resources to remove other users' queue delays; §4.4 fixes allocation blocks at eight nodes/20 minutes and injects failures; §4.5 distinguishes within-node task occupancy from transfer-limited throughput.

## Research question, design, and context

The paper asks whether a service coordinating task submission, pilot allocation and data transfers can support near-real-time analysis across facilities. The service runs on an AWS t2.xlarge instance; user agents run on Theta/Cobalt, Summit/LSF and Cori/Slurm with Globus transfer endpoints. Theta has 64-core Xeon Phi nodes, Summit 42 usable CPU cores plus GPUs, and Cori Haswell 32-core nodes. All evaluated applications use one node and OpenMP across physical CPU cores; GPU capability is architectural context, not evaluated here.

Two workloads are a NumPy eigensolver with 200 MB or 1.15 GB input matrices and XPCS-Eigen correlation of an 878 MB dataset (823 MB frames plus 55 MB metadata). Input originates at APS/ALS and results return there. The “local cluster” baseline is simulated on reserved Theta/Cori nodes: direct scheduler jobs copy files within the same parallel filesystem. Balsam instead incurs real remote transfers but amortizes scheduler startup. This deliberately combines differing transfer and submission paths; it is not a scheduler-only intervention.

Throughput scaling uses 4-32 nodes, with task/transfer backlog controls; local-data XPCS extends to 512 Theta nodes. Staging tests process 128 tasks with up to three concurrent transfers and variable batch sizes. Table 1 summarizes 1,156 small and 282 large MD tasks with mean, SD and 95th percentile; these are task samples, not independent campaign repetitions. An 80-minute stress test varies injection rate and randomly kills a launcher every two minutes during one phase. Independent repeat counts/software commits are absent.

## Extracted evidence

**Synthesis use.** The reserved-resource experiments support conditional task-startup, transfer-batching and allocation-lifetime mechanisms, including recovery in one stress trace. Submission and local/remote transfer paths change together, occupancy differs from hardware efficiency, and heterogeneous site capacity or task samples do not establish homogeneous scaling or independent campaign replication.

| Claim/practice | Locator | Finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Per-task scheduler startup can constrain short workflows even with free nodes | §4.2 pp. 7-8, Figs. 3-4 | Median direct-job queue/start delay is 273 s on Theta/Cobalt and 2.7 s on Cori/Slurm despite reservations. For small MD on Cori at 32 nodes, measured throughput is 36.4 jobs/min direct versus 111.3 with Balsam. | Historical sites, unequal local/remote staging paths, no scheduler tuning comparison. No claim all Slurm behaves this way. | Measurement | Task granularity and scheduler load; Storage and staging | Support; Qualification: reserved nodes and unequal staging paths accompany submission changes |
| Transfer overhead dominates remote round trips | §4.2 p. 7, Table 1 | Small MD mean total time is 52.7 s, including 34.1 s overhead; large MD mean is 161.1 s, including 72.1 s overhead. Authors attribute 84-90% of overhead to transfer. | Reserved compute, APS-Theta route, stated submission rates; not unreserved production latency. | Measurement | Storage and staging | Support; Qualification: transfer overhead is measured on a reserved, specified route |
| Maximum staging batch is not always fastest | §4.3 pp. 7-8, Fig. 6 | For 200 MB files, batch 64 gives 88.7 arrivals/min versus 55.5 for batch 128. For 1.15 GB files, batch 16 gives 21.4/min versus 9.5 at 128. | 128-task workload, up to three transfers; batch 128 creates one transfer, losing inter-transfer concurrency. Optima route/default-specific. | Configuration experiment | Storage and staging | Support; Qualification: larger batches can remove useful transfer concurrency |
| Allocation walltime/block size interacts with interruption and backlog | §4.4 pp. 8-9, Fig. 7 | Eight-node, 20-minute blocks expand to 32 nodes; simultaneous expirations temporarily drop capacity to zero. Injected launcher termination and a transfer stall increase backlog, which later drains without lost tasks. | One stress trace; no universal durability guarantee from this test. | Fault-injection/deployment observation | Time requests; Steps and lifecycle; Capacity and scaling | Support; Qualification: synchronized expiry and injected failures in one stress trace |
| Occupancy can be limited by data arrival | §4.5 pp. 9-11, Figs. 8-11 | XPCS node occupancy is near 100% on Summit but about 75% on Theta/Cori under the tested transfers; removing WAN transfer yields 90% weak-scaling efficiency from 64 to 512 Theta nodes. | Occupancy counts running tasks, not hardware utilization. Local-data benchmark uses one `aprun` per task in MPI mode; serial-mode improvement is only anticipated. | Measurement | Storage and staging; Capacity and scaling; Task granularity and scheduler load | Support; Qualification: data arrival limits task occupancy; launch-mode remedy untested |
| Combined site throughput is heterogeneous capacity, not homogeneous scaling | §4.5 p. 10 | Across three 32-node sites, 1,049 tasks complete in 19 minutes versus 240 on Theta, giving 4.37×. | Different CPUs/application rates and transfer links; authors warn against literal scaling-efficiency interpretation. | Measurement/qualification | Capacity and scaling | Qualification; Method: unequal site hardware and links do not measure homogeneous scaling |

## Appraisal

| Domain | Judgment/reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Two workloads and three production infrastructures, but reserved nodes and selected data. | Relevant staging/allocation mechanisms; no ordinary queue guarantee. |
| Measurement/comparison | Explicit pipeline stages, sample counts and latency summaries; local versus remote interventions bundled. | Preserve stage boundaries and countervailing transfer costs. |
| Dependence/uncertainty | Many task samples, no independent campaign counts; selected traces; shared Balsam team. | Avoid treating samples as replication or causal certainty. |
| Transparency/reproducibility | Configuration limits and dataset sizes reported; versioned artifact not checked. | Replication pending. |
| Context/transferability | Shared Globus per-user concurrency cap and backlog throttling influence outcomes. | Site account/transfer configuration is needed alongside job scripts. |

Reporting caveats: Cori's total node count remains an “X” placeholder; Figure 13's explanation of a negative shortest-backlog-minus-round-robin difference reverses the stated subtraction. That peripheral sign interpretation is not used. The API/security deployment disables ordinary user-login endpoints during tests; production security usability is not evaluated.

## Implication for the Slurm review

- Contribution: measure stage-in/out, task startup, allocation acquisition and useful execution separately; group transfers conditionally and match resource blocks to incoming runnable work.
- Does not establish: automatic near-real-time response in congested queues, a universal batch size, hardware efficiency from occupancy or homogeneous 4.37× scaling.
- Information requirement: resource and transfer batch/concurrency configuration, data sizes, site limits, task durations and runtime timelines.
- Qualifications: batching can remove useful overlap; short synchronized allocations can create capacity gaps; faster processors may remain data-starved.
- Follow-ups, unread: *How GridFTP Pipelining, Parallelism and Concurrency Work: A Guide for Optimizing Large Dataset Transfers*, DOI [10.1109/SC.Companion.2012.73](https://doi.org/10.1109/SC.Companion.2012.73); Balsam near-real-time 2019 precursor, DOI [10.1109/XLOOP49562.2019.00010](https://doi.org/10.1109/XLOOP49562.2019.00010).
- Decision: **Include, Direct, full_read**; human validation pending.
