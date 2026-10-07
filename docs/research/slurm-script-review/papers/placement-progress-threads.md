# Study on progress threads placement and dedicated cores for overlapping MPI nonblocking collectives on manycore processor

## Identity and relevance

- Authors, year, venue/publication status: Alexandre Denis, Julien Jaeger, Emmanuel Jeannot, Marc Pérache, Hugo Taboada; International Journal of High Performance Computing Applications 33(6),1240–1254,2019.
- DOI/arXiv and primary source URL: [10.1177/1094342019860184](https://doi.org/10.1177/1094342019860184); [HAL author manuscript](https://hal.science/hal-02400422/document).
- Exact edition, retrieval date, local source path: HAL02400422v1, submitted2019-12-09, retrieved2026-10-03; `/private/tmp/icpe-slr-corpus/placement/progress-threads-2019.pdf`. HAL cover supplies final bibliographic identity; article retains placeholder journal/DOI fields.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; directly tests reserving cores for MPI progress and explicit Intel MPI progress/pinning controls, informing questions1,3,4.
- Related reports/shared dataset or study family: MPC/libNBC implementation studies; no duplicate counted in this lane.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **15 PDF pages**, HAL cover plus14 article pages; complete untruncated **1–4,5–8,9–11,12–15**.
- Main sections, appendices, references, tables and figures covered: sections1–8, Figures1–21, Equations1–9, all19 references and author biographies. No tables or appendix.
- Visual inspection performed and extraction gaps resolved: PDFpp.3,4,6–13, covering every figure; checked model equations, trace layouts, rank-count axes and library comparisons.
- Supplementary material read; unavailable/unread items and their consequence: no separate supplement supplied. Runtime implementation and raw measurements not independently obtained or rerun.
- Full/partial status and reason: **full_read**, complete supplied manuscript.
- Human validation: pending; AI-produced record; parent checking pending.

Section5 (PDFpp.4–7) explains why grouping adjacent progress threads on the same few cores serializes a scan. Section6 (pp.8–12) separates wide tree steps from narrower steps and models their placement. Section7 (pp.12–14) measures synthetic overlap; section8 leaves inter-node progress and whole-application core selection to future work.

## Research question, design, and context

The paper asks how to place communication progress threads when fewer cores are reserved for progress than there are application ranks. It implements scheduling policies in MPC, a thread-based MPI runtime using libNBC-derived nonblocking collectives. One application MPI task occupies each application core; a progress thread per rank can share that core or use a nearby unused core. Experiments are intra-node memory-copy communication, not inter-node networking.

The chain study uses a64-core1.4-GHz Knights Landing processor. Naive NUMA placement concentrates adjacent ranks' progress on the same core; odd/even placement alternates them across reserved cores. The tree study executes its first heavy/wide steps on application cores and the remainder on progress cores. Parameter S controls the split; S=0 puts all steps on progress cores. For broadcast/scatter, the execution order relative to MPI_Wait reverses. The model omits latency, cache and contention and assumes linear computation scaling with computation duration chosen to balance blocking communication.

Evaluation uses a synthetic benchmark resembling Intel MPI Benchmarks, a fixed global computation workload,2-MB messages and varying application-rank/reserved-core counts. It reports median maximum-rank timings over “several” runs without the number or intervals. Systems are KNL and a48-core dual-socket2.7-GHz Skylake; comparisons include Open MPI3.0.0 and Intel MPI2017. Exact MPC/compiler versions, computation kernel, SMT/memory modes and progress-pinning masks are not fully reported. No production application is evaluated.

## Extracted evidence

**Synthesis use.** The synthetic collective experiments support deliberate helper-core reservation and coordinated progress-thread placement, with explicit costs when reserved capacity is too small or asynchronous progress regresses. Runtime algorithms, unequal library implementations and balanced synthetic work limit transfer; whole-application reserve selection and the reported model discrepancy remain unresolved.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Reserving cores can slow communication itself | §5; PDFpp.4–7; Figs.5–7 | Naive NUMA placement serializes adjacent scan progress; alternating odd/even placement improves it, yet communication alone remains slower than progress on application cores. | Fig.7 states62 ranks and1-MB buffers; traces use differing illustrative layouts. Overlap can compensate only with suitable computation. | Measurement / explanation | Placement and visibility; Effective concurrency | Support; Qualification: reserved progress cores can slow communication before overlap |
| Use different cores for different collective phases | §6; pp.8–12; Figs.8–19 | Wide tree steps benefit from application-core parallelism; narrower steps can progress on fewer dedicated cores. Increasing S trades overlap for faster communication. | Large messages amortize synchronization; pipelined trees do not directly fit this temporal split. | Implementation / model / measurement | Placement and visibility; Effective concurrency; Preparation and runtime environment (runtime policy tuning) | Method; Support; Qualification: phase-specific runtime scheduling trades communication for overlap |
| Too much progress work on too few cores can defeat overlap | §7.2; p.13; Fig.19 | S=0 performs well with many progress cores but degrades as their number falls; split-tree schedules improve the constrained cases. | Synthetic, deliberately balanced computation/communication; not a universal choice of S. | Measurement | Effective concurrency; Preparation and runtime environment (runtime policy tuning) | Support; Qualification: synthetic balanced work and constrained progress capacity |
| Enabling asynchronous progress can regress | §7.3; pp.13–14; Figs.20–21 | Intel MPI with `I_MPI_ASYNC_PROGRESS` and `I_MPI_ASYNC_PROGRESS_PIN` is worse than plain Intel MPI in these tests. | Exact settings/masks unreported; implementation and workload both matter. Skylake's46-rank case favors Open MPI over the proposed method. | Measurement | Placement and visibility; Preparation and runtime environment (runtime policy tuning) | Qualification: enabled progress regresses; masks and implementation differences remain |
| Allocating fewer application ranks may be intentional | §7.3; p.14; Figs.20–21 | Best reported benchmark configurations use50 application ranks on64 KNL cores and38 on48 Skylake cores; remaining cores support communication. | Values optimize this benchmark, not arbitrary applications; all-application-core endpoint is omitted as equivalent to blocking. | Measurement | Effective concurrency; Capacity and scaling | Qualification; Support: fewer application ranks intentionally leave communication capacity |
| Whole-application resource selection is unresolved | §§6.5,8; pp.11,14 | The model chooses a split conditional on the number of application ranks; choosing reserved-core count over all phases is outside scope. | Compute-only phases lose capacity when too many cores are reserved. | Author limitation | Capacity and scaling | Qualification; Unresolved: whole-application reserved-core selection is outside scope |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Direct placement controls, but two machines and synthetic intra-node collectives. | Supports mechanisms and counterexamples, not production prevalence. |
| Measurement and comparison | Separates raw communication from overlapped elapsed time; cross-library comparisons change implementations. | Do not attribute every library difference solely to pinning. |
| Dependence and uncertainty | Median of an unspecified number of runs; rank maximum is an aggregation, not an independent sample. | No inferential precision or stability claim. |
| Transparency and reproducibility | Algorithms and model shown; exact commands, raw measurements and some environment details absent. | Reproduction requires implementation/configuration work. |
| Context and transferability | Assumed balanced computation, large buffers and intra-node copies favor overlap. | Test real computation phases and network progress separately. |

Equation4 (PDFp.9, printedp.8) prints C(N)=N/Nproc×C(Nproc), although fixed-work strong-scaling prose and Figures13–14 imply the inverse relation: fewer application ranks take longer. Visual inspection confirms the printed ratio. This is an apparent reporting error, not evidence that implementation used it; numerical model agreement needs independent checking. Section5's broad claim that dedicated progress is always better with actual computation exceeds the demonstrated overlap conditions. Section7's prose mentions the one-progress-core extreme, while plotted rank increments do not clearly establish that exact case; do not treat it as separately measured.

## Implication for the Slurm review

- Supported contribution: reserve and bind helper/progress threads explicitly where appropriate; distinguish requested application ranks from intentional communication capacity and assess end-to-end overlap.
- What this paper does not establish: a universally optimal reserve fraction, a Slurm-specific defect or that enabling asynchronous progress is always beneficial. New MPC scheduling policies require runtime implementation, not merely script editing.
- Tentative information requirement: resolved rank count, progress-thread settings/masks, available core topology, collective/message structure and measured computation/communication overlap.
- Conflicting or qualifying evidence to preserve: dedicated progress can slow collectives; enabled progress regresses on a tested library; the proposed split loses to S=0 with abundant progress capacity and to Open MPI in a Skylake case.
- Relevant follow-up references: [7] Hoefler/Lumsdaine on threaded message progression and [16] Ruhela et al.,2018, DOI10.1145/3236367.3236376; discovery candidates only.
- Final inclusion decision and remaining checks: include supporting HPC evidence; preserve model discrepancy and pending human validation.
