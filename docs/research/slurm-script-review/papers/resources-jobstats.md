# Jobstats: A Slurm-Compatible Job Monitoring Platform for CPU and GPU Clusters

## Identity and relevance

- Authors, year, venue/publication status: Josko Plazonic, Jonathan D. Halverson, Troy J. Comi; Practice and Experience in Advanced Research Computing (PEARC '23), July 23-27, 2023, Portland, pp. 102-108. The supplied article supplies middle initials omitted from the previous candidate metadata.
- DOI/arXiv and primary source URL: [10.1145/3569951.3604396](https://doi.org/10.1145/3569951.3604396), verified against PDF p. 1.
- Exact edition, retrieval date, local source path: seven-page ACM proceedings-formatted, CC BY 4.0 PDF with printed pp. 102-108, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/zotero-recovery/resources-jobstats.pdf`. The final page retains placeholder revised/accepted dates; no separate publisher-version comparison was performed. Original `/Users/nicolas/Zotero/storage/78C8W8H7/Plazonic et al. - 2023 - Jobstats A Slurm-Compatible Job Monitoring Platform for CPU and GPU Clusters.pdf`; Zotero item `Z2IPBWD4`, attachment `78C8W8H7`. Title, author order, year and DOI match the requested identity.
- Reader and lane: `/root/zotero_tools` (AI), recovery of the resource-use candidate.
- Relevance class and specific connection to a review question: **Direct**. Slurm-specific post-submission metrics, request advice and alerts explicitly address serial programs allocated multiple CPUs, low utilization, node fragmentation, excess memory and excessive time limits.
- Related reports/shared dataset or study family: Princeton Jobstats/Job Defense Shield. [Getting the Most Out of Your GPUs (2026)](resources-jobstats-gpu-interventions.md) is a later report from this family, not independent replication. This 2023 paper supplies implementation and alert provenance; it does not contain the 2026 cancellation cohort, GPU-hour estimate or threshold rollback. TACC Stats and Open XDMoD are cited predecessors/comparators, not shared Princeton evaluation datasets.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **7 pages**, untruncated sequential text chunks **1-3, 4-5, 6-7**, printed pp. 102-108.
- Main sections, appendices, references, tables and figures covered: Sections 1-4; acknowledgments; all 24 references; Appendix A.1 (GPU-job attribution) and A.2 (mail reports); Figure 1 and Tables 1-2.
- Visual inspection performed and extraction gaps resolved: PDF pp. 1-4 and 7 inspected. Architecture arrows in Figure 1 and field-name/meaning/type alignment in both metric tables were checked; p. 7 confirms the appendix and placeholder publication dates.
- Supplementary material read; unavailable/unread items and their consequence: one PDF supplied. Linked exporters, Jobstats, Job Defense Shield, gpudash, reportseff, report examples and configuration scripts were not independently read or executed. No separate supplement supplied. Implemented-tool claims are the paper's descriptions, not verified current software behavior.
- Full/partial status and reason: **full_read** of the supplied complete article and appendix; no artifact test or evaluation reproduction.
- Human validation: pending; this record was produced by an AI reader.

Sections 2.2/2.3 (pp. 103-104) distinguish cgroup CPU/job accounting from per-device GPU attribution. Section 2.6 (p. 104) explicitly identifies 11 of 17 displayed metric categories as node-level. Section 3.1 (p. 105) falls back to `seff` for jobs under twice the sampling interval. Section 3.2 (pp. 105-106) specifies alert categories, defaults and notification throttling; Appendix A (p. 108) exposes the prolog/epilog attribution mechanism.

## Research question, design, and context

This system/tool description explains how Prometheus, Grafana and Slurm can provide live and retained CPU/GPU job statistics and user-facing diagnostics. It reports use at Princeton, whose described data center contains 100,000 CPU cores and 500 GPUs. Those are deployment-capacity figures, not a sample of monitored jobs, alert positives or evaluation participants. A 30-second sampling interval is the operational choice; the claimed small overhead is not accompanied by a controlled measurement, machine specification or uncertainty estimate.

Three node exporters provide general node, cgroup and NVIDIA data; an optional central GPFS exporter supplies filesystem data. Slurm must use cgroup-based accounting. Job summaries are compressed into the Slurm `AdminComment` field after completion; live jobs query Prometheus. Tools present summaries, dashboards, alerts and monthly reports. CPU/GPU utilization, memory utilization, job/node identities and resource-time reports are described. The article provides no labeled defect dataset, precision/recall, false-positive study, before/after performance trial, avoided resource-time estimate, user-response sample, randomization or comparison repetitions. Statements that notes proved useful are qualitative deployment assessments.

NVIDIA support includes MIG, but the GPU-attribution scheme is expressly unsuitable for sharing/sharding. The eleven node-level metrics cannot be separated between co-resident jobs; whole-node runs are recommended when using them to troubleshoot one job. Exact Slurm/Prometheus versions are not given. The displayed CPU efficiency and GPU duty-cycle measures must not be interpreted as achieved parallel speedup or useful-work throughput.

## Extracted evidence

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind |
| --- | --- | --- | --- | --- |
| Slurm resource advice already combines accounting and runtime measurements | 3.1, p. 105 | More than twenty possible report notes cover low CPU/GPU utilization, excess memory/time, node fragmentation, serial execution on multiple CPUs and test-queue usage. | Tool descriptions, no frequencies or note-correctness evaluation. | Implemented-tool description |
| Memory suggestions use measured use and effective allocation | 3.1, p. 105 | One illustrative six-core job used 15% of a 100-GB allocation; its note suggests `--mem-per-cpu=3G` or `--mem=18G`. | An example note, not a matched rerun. Claimed queue benefit is advice, not measured waiting-time improvement; workload variability remains relevant. | Example / prescription |
| Alert thresholds select inspection targets | 3.2, pp. 105-106 | The illustrated weekly top-usage query defaults to the top 15 users, CPU utilization below 60% and GPU utilization below 15%; other alerts include sustained zero use and apparent over-requests. | Configurable policy defaults, not learned or validated defect boundaries. No actual alert-cohort denominator given. | Implemented configuration |
| Feedback frequency is part of tool behavior | 3.2, p. 106 | A check mode tracks past alerts and a parameter prevents repeating the same type too soon. | Claimed benefit of sparse emails is experience-based, without a response-rate experiment. This edition describes alerts, not the later cancellation study. | Design / prescription |
| Temporal resolution limits short-job summaries | 2.1 and 3.1, pp. 102-103, 105 | Sampling is every 30 seconds; jobs shorter than 60 seconds use `seff` instead of Jobstats. | Short-lived peaks and phases are not fully observed by periodic sampling. Fallback existence is not validated equivalence of metrics. | Implemented safeguard / limitation |
| Shared resources obstruct per-job attribution | 2.3 and 2.6, p. 104; Appendix A.1, p. 108 | GPU job IDs derive from Slurm prolog/epilog mappings; sharing/sharding is unsuitable. Eleven of seventeen display metrics are node-level and cannot be disentangled between concurrent jobs. | MIG support does not imply arbitrary GPU-sharing attribution. CPU cgroup metrics and node telemetry have different scopes. | Explicit limitation |
| Live and completed-job evidence follow different paths | 2.1, 2.5, 3.1, pp. 103-105; Figure 1 | Live queries use Prometheus; summaries retained in Slurm support later reports, with a five-minute cleanup task for jobs missing a summary. | Retention and collection completeness matter; no measured missing-data rate is supplied. | Architecture |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Strong direct relevance to Slurm warnings; one institution's tool/deployment account, without an evaluated job population. | Use for alert/tool prior art and requirements, not prevalence or intervention effects. |
| Measurement and comparison | Explicit metric sources and attribution limits; no comparison with alternative tools or controlled overhead/benefit measurement. | Adoption-scale numbers cannot establish accuracy, throughput gain or low overhead. |
| Dependence and uncertainty | No statistical evaluation; related later Jobstats report shares tool/site family. | Do not count 2023 and 2026 as independent efficacy replications or backdate later outcomes. |
| Transparency and reproducibility | Configuration snippets, metrics and repositories make an implementation comparison feasible; artifacts remain unread in this recovery. | Exact formulas, current behavior and comprehensive note logic require a separate artifact audit. |
| Context and transferability | Cgroups, NVIDIA per-device attribution, sampling and site policy determine coverage. | Warn on unresolved attribution rather than treat missing/low metrics as certain script defects. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: maps to **Resource requests are unsupported by workload scaling or legitimate capacity needs**, **Effective concurrency exceeds, or cannot use, the assigned CPU capacity**, and **A time request is inconsistent with its role as limit, prediction or scheduling input** as existing runtime-informed alert categories. **Literal script options differ from the effective request and enforcement** is informed by its need for actual Slurm/cgroup records. This establishes close prior art, not a validation of every warning.
- What this paper does not establish: harmful-script prevalence, safe threshold values, causal resource savings, successful user correction, current-version capability, automatic cancellation efficacy, or scheduler-independent deployment.
- Tentative information requirement: effective allocated resources, runtime time series/job summaries, site configuration and workload intent, with script/launch values needed to explain an alert.
- Conflicting or qualifying evidence to preserve: short jobs use a different reporting path; shared-node/GPU attribution is restricted; example request reductions are recommendations rather than verified safe alternatives. Later 2026 application exclusions/threshold rollback must remain later evidence.
- Relevant follow-up references (discovery candidates, not already-read evidence): Kunz's 2022 thesis, MAP/2021 monitor extension and the linked alert implementation. Citation does not make them newly read; no new discovery occurred here.
- Final inclusion decision and remaining checks: **include, Direct, full_read**. Useful future ICPE work may empirically assess or improve existing feedback, with a labeled corpus and legitimate negative cases; it need not invent monitoring. Human validation and artifact-level verification remain pending.
