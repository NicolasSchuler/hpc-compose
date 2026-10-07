# Getting the Most Out of Your GPUs: Automatic Cancellation of Low Efficiency Jobs, GPU Fractionalization, Detailed Metrics, and GPU Sharing

## Identity and relevance

- Authors, year, venue/publication status: Jonathan Halverson, Josko Plazonic, Johnathan Lee, Samyak Gupta; PEARC 2026, July 26–30, Minneapolis; five-page ACM proceedings article, CC BY 4.0.
- DOI/arXiv and primary source URL: [10.1145/3785462.3815871](https://doi.org/10.1145/3785462.3815871); [Princeton PDF](https://researchcomputing.princeton.edu/sites/g/files/toruqf7796/files/documents/maximizing_gpus_pearc_2026.pdf), originally linked as [document 6881](https://researchcomputing.princeton.edu/document/6881).
- Exact edition, retrieval date, local source path: five-page institution-hosted proceedings edition, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/jobstats-2026-parent.pdf`. The parent resolved the ordinary browser redirect to the PDF asset after direct document downloads returned 403; no access restriction was bypassed.
- Reader and lane: `/root/review_resource_waste` (AI), resource use and waste. Parent assisted access, not scientific human validation.
- Relevance class and specific connection to a review question: **Direct**. Operational feedback and cancellation address idle/misconfigured Slurm GPU jobs, with concrete user exclusions and threshold failures.
- Related reports/shared dataset or study family: Princeton Jobstats (2023 onward), Job Defense Shield and Princeton GPU telemetry. Distinct 2026 report, not an independent replication of earlier Jobstats claims. The 2023 article remains a separate access-pending candidate.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all five pages through complete web PDF text, sequential lines 0–195 then 196–380; any truncated intermediate output was repeated without truncation. Local page 1 rechecked to confirm edition after asset recovery.
- Main sections, appendices, references, tables and figures covered: introduction; automatic cancellation and tools, deployment experience; fractionalization; detailed GPU metrics; GPU sharing; acknowledgment and all 17 references. Figure 1 covered; no tables or appendix.
- Visual inspection performed and extraction gaps resolved: original PDF p. 3 rendered locally and inspected. Figure 1 is weighted by GPU-hours, with per-GPU utilization and used-memory axes; it is not a job-count heatmap. This resolved the initially unavailable screenshot; the record was not counted before visual completion.
- Supplementary material read; unavailable/unread items and their consequence: linked notebooks, source repositories and referenced papers were not independently audited. GPU-sharing plugin is described as experimental, not a completed evaluated result.
- Full/partial status and reason: **full**, all text, references and original figure read.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The authors report operational ways to improve GPU use: cancel idle jobs, provision smaller GPU instances, expose richer metrics and develop sharing. Evidence combines a deliberately targeted inquiry to 20 institutions thought likely to cancel jobs, nine affirmative responses, Princeton deployment observations, descriptions of several tools, and one telemetry heatmap. It is not a representative adoption survey or controlled experiment.

For Princeton's 336-H100 LLM cluster, six months of operation reportedly saw 52% of users experience an idle-GPU cancellation. The estimated saved capacity assumes cancelled jobs would otherwise run for half their requested timelimit. A separate 150-day cohort on forty 40-GB A100 GPUs includes only jobs lasting at least one hour. Exact job/user totals, calendar bounds, confidence intervals and matched before/after throughput comparisons are not given. These datasets and the operational examples have different denominators. Tool settings vary by site; the paper distinguishes alerts, sustained low-use windows, exclusions and cancellation rather than one universal rule.

## Extracted evidence

**Synthesis use.** Retain as operational cancellation/request-guidance evidence with essential counterexamples: the nonzero threshold was rolled back and legitimate applications required exclusions. Keep users, jobs, GPU-hours and provisioned instances distinct. The savings estimate is counterfactual, the MIG count increase is not a measured throughput gain, and sharing remains experimental. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Idle jobs consume potentially recoverable capacity | §2 p. 2 | The authors estimate 6% of total GPU-hours would have been wasted without idle-job cancellation on the H100 cluster. | Counterfactual estimate assumes half the requested timelimit; not observed randomized savings. The 52% figure refers to users with at least one cancellation, not jobs. | Operational observation plus model | Capacity and scaling; Steps and lifecycle | Support; Qualification: operational cancellation report with counterfactual savings based on assumed remaining runtime |
| A low-use threshold can reject legitimate work | §2.2 p. 3 | Princeton temporarily changed its cancellation threshold from zero to 9% or less, then reverted after two days of user objections. Two Della users required exclusions, for JAX and AlphaFold. | Della had more than 1,000 users in 2025; no exhaustive false-positive study. User feedback is an operational signal, not validated job correctness. | Deployment observation | Capacity and scaling; Steps and lifecycle | Qualification: threshold rollback and application exclusions oppose universal low-use cancellation |
| GPU requests can be better matched to demand | §3 p. 3, Figure 1 | Jobs with utilization below 20% and memory below 10 GB account for 8% of GPU-hours in the selected A100 dataset. | Only jobs of at least one hour; 150 days; denominator is GPU-hours. MIG suitability also depends on CPU, node and memory requirements and workload behavior. | Measurement and prescription | Capacity and scaling | Support; Advice; Qualification: selected GPU-hour profile motivates conditional fractionalization advice |
| More instances are not a demonstrated throughput speedup | §3 p. 3 | Two Princeton MIG deployments reportedly increased the effective number of GPUs by 15%, with fewer than five support tickets. | The change counts available GPU instances; no controlled 15% performance or science-throughput result is reported. | Operational report | Capacity and scaling | Support; Qualification: reported instance-count increase, not measured throughput improvement |
| Busy time can conceal inefficient GPU work | §4 pp. 3–4 | `nvidia-smi` utilization measures time with kernels active; SM/Tensor Core and transfer metrics can expose different bottlenecks. | Detailed Jobstats metrics are described as forthcoming in this edition. Diagnostic explanations do not prove a particular script is wrong. | Measurement explanation/proposed capability | Capacity and scaling | Method; Qualification: richer metrics distinguish activity from useful work, capability is forthcoming |
| Sharing remains an experimental direction | §5 p. 4 | An opt-in Slurm sharing plugin is proposed for placing secondary work beside underutilized jobs. | Isolation, memory management and performance concerns remain; no evaluated production benefit is supplied. | Proposal | Capacity and scaling | Advice; Background: experimental sharing proposal without evaluated production benefit |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Direct Slurm/GPU operational relevance; institution sample intentionally selected for likely adoption. | Nine of twenty is not a population adoption estimate. Separate H100, Della and A100 populations. |
| Measurement and comparison | Explicit counterfactual assumption and GPU-hour weighting; cancellation thresholds and metric semantics described. No matched comparison. | Preserve modeled versus observed outcomes, instances versus throughput and busy time versus device efficiency. |
| Dependence and uncertainty | Repeated jobs/users and related deployments; no intervals or denominator counts for several estimates. | Do not pool operational examples as independent experiments or infer universal safe thresholds. |
| Transparency and reproducibility | Tools/notebooks linked, but this reading did not execute them and the exact underlying cohorts are not supplied. | Reproduction and false-positive assessment remain open. |
| Context and transferability | Modern Slurm/NVIDIA mechanisms with genuine operational constraints. MIG topology and application needs vary. | Runtime-informed advice transfers more readily than blanket cancellation or fractionalization policies. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: runtime evidence can flag abandoned or idle GPU allocations and feed back concrete request guidance; exclusions and sustained windows are part of the diagnostic design.
- What this paper does not establish: prevalence of faulty Slurm scripts, guaranteed 6% recoverable capacity, safe nonzero cancellation thresholds, or measured performance of the proposed sharing plugin.
- Tentative information requirement: script/launch configuration plus site policy, workload intent and runtime evidence. Low utilization alone cannot establish an error.
- Conflicting or qualifying evidence to preserve: legitimate JAX/AlphaFold exceptions and threshold rollback materially qualify efficiency enforcement. Counterfactual savings depend on requested-time assumptions.
- Relevant follow-up references (discovery candidates, not already-read evidence): Remora (HUST 2015, DOI 10.1145/2834996.2834999); Sencan et al., GPU utilization (PEARC 2025, DOI 10.1145/3708035.3736010).
- Final inclusion decision and remaining checks: include as direct operational evidence; human validation pending. Keep Jobstats study-family dependencies explicit.
