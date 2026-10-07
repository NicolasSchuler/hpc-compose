# Preparing NERSC users for Cori, a Cray XC40 system with Intel Many Integrated Cores

## Identity and relevance

- Authors, year, venue/publication status: Yun (Helen) He, Brandon Cook, Jack Deslippe, Brian Friesen, Richard Gerber, Rebecca Hartman-Baker, Alice Koniges, Thorsten Kurth, Stephen Leak, Woo-Sun Yang, Zhengji Zhao, Eddie Baron, Peter Hauschildt; CUG 2017 manuscript, marked as a preprint of a Concurrency and Computation: Practice and Experience special-issue article.
- DOI/arXiv and primary source URL: journal DOI [10.1002/cpe.4291](https://doi.org/10.1002/cpe.4291), 2018 edition verified through [UC repository metadata](https://escholarship.org/uc/item/6bp1p34d); [CUG PDF](https://cug.org/proceedings/cug2017_proceedings/includes/files/pap161s2-file1.pdf).
- Exact edition, retrieval date, local source path: 15-page CUG-hosted preprint retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/cori-users-2017.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Direct**; explicit Slurm script generation, configuration warnings, binding recipes and failure interpretation inform questions 1-4.
- Related reports/shared dataset or study family: NESAP application results overlap references [16-17,31]; publisher edition and CUG preprint are one paper, not two independent studies.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **15 PDF pages**, untruncated **1-4, 5-7, 8-11, 12-15**. An unsuccessful truncated 5-8 request was discarded and replaced by complete chunks.
- Main sections, appendices, references, tables and figures covered: I-VIII, acknowledgments, all 41 references, Figures 1-15; no numbered tables or appendices.
- Visual inspection performed and extraction gaps resolved: pp. 2-4, 6-8, 10, 13-14, covering all figures, script examples, graph denominators and captions. Repeated paragraphs/launching subsection are present in the source itself.
- Supplementary material read; unavailable/unread items and their consequence: no separate supplement supplied. Linked training slides, live generator, code and later publisher edition not read; no claim to have tested the generator.
- Full/partial status and reason: **full_read**, complete supplied manuscript.
- Human validation: pending; this record was produced by an AI reader; parent checking pending.

Section IV (pp. 5-8) links overlapping Slurm/OpenMP binding controls to a generator and affinity verification executable. Section V-B (p. 9) distinguishes mandatory from preferred memory binding and dates the Slurm support change. Sections V-D/VI (pp. 10-12) distinguish job states, system failures and application behavior rather than treating every unsuccessful batch job as a configuration defect.

## Research question, design, and context

This center experience report explains the transition to Cori's 9,688 KNL and 2,388 Haswell nodes. KNL has 68 cores with four hardware threads/core and 16 GB MCDRAM, multiple memory/NUMA modes and an Aries interconnect. It combines early-access usage/accounting, selected application benchmarks, operational incidents and prescriptions. Native Slurm replaces ALPS/aprun; March 2017 deployment includes Slurm 17.02.

Approximately 20 NESAP teams represent about 60% of NERSC hours directly or through proxy applications; eight received intensive postdoctoral support. This is purposive selection from about 700 applications/6,000 users, not a random usability trial. January-April 2017 usage reflects staged access and longer walltimes granted to selected codes. Figures 1-2 and 12 use computing/node hours, not counts of jobs or users. Benchmarks mix code changes, compilers, vectorization, threading and memory modes; repetitions, uncertainty and an averaging definition for aggregate gains are not reported. Generator usability, false-positive rates and prevented failures are not measured.

## Extracted evidence

**Synthesis use.** The historical center report contributes site-aware script-generation methods and operational advice on affinity, memory fallback, startup and job-outcome interpretation. Intentional spare cores/timeouts and workload-dependent regressions qualify the catalog; tool capabilities and mixed optimization results do not measure detector accuracy or script-defect frequency.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Coordinate allocation and thread affinity | IV-A, pp. 5-6; Figs. 6-8 | Recommends `srun -c`, `--cpu_bind`, `OMP_NUM_THREADS`, `OMP_PROC_BIND`, `OMP_PLACES`, and checking actual affinity with xthi-derived executables. | Historical Cori CPU/core terminology and compiler runtimes matter; often uses 64 of 68 cores. | Prescription / experience | Placement and visibility; Effective concurrency; Effective submission semantics (valid resolution context) | Advice; Method; Qualification: historical site semantics and deliberate unused cores |
| Generate and check scripts | IV-B, pp. 6-7; Fig. 9 | Web generator incorporates machine limits, rank/thread counts and KNL modes; distinguishes warnings from disallowed configurations, selects bindings and adds executable broadcast above a rank threshold. | Threshold and complete rule set absent; no controlled evaluation of correctness or user outcomes. | Implemented-tool description | Placement and visibility; Effective concurrency; Storage and staging; Effective submission semantics (resolution mechanism) | Method; Background; Qualification: described generator capabilities lack outcome evaluation |
| Binding policy changes failure behavior | V-B, p. 9 | Mandatory MCDRAM allocation can fail when that domain fills; preferred placement permits fallback. Native preferred `mem_bind` became available with Slurm 17.02; previously numactl was recommended. | Flat mode and domain IDs are topology-specific; fallback may reduce bandwidth. | Mechanism / prescription | Placement and visibility; Capacity and scaling; Effective submission semantics (valid resolution context) | Support; Advice; Qualification: preferred-memory fallback trades feasibility for bandwidth |
| More complicated modes need not be faster | V-A, pp. 8-9 | Initial application tests found at most 5% differences when alternative modes could be used; some did not benefit. Quad/cache became the default. | STREAM can favor flat mode for working sets below 16 GB; application outcomes vary. | Reported observation | Placement and visibility; Preparation and runtime environment (runtime policy tuning); Effective submission semantics (valid resolution context) | Qualification: advanced memory modes need not outperform the chosen default |
| Launch overhead and mode changes matter | IV-C/D, pp. 7-8; VI-A, p. 11 | sbcast mitigates synchronized executable access; changing KNL mode may require 40-60 minute reboot. The latter is allocated/configuring time before charged job runtime starts. | Site filesystem and scheduling behavior, not application compute time; no launch-time controlled experiment. | Operational observation | Storage and staging; Preparation and runtime environment (preparation location and repetition); Effective submission semantics (valid resolution context) | Support; Qualification: broadcast and configuring-time costs have distinct boundaries |
| Failed-state labels require intent | V-D, pp. 10-11; Fig. 12 | About two-thirds of workload hours complete or time out; some workflows intentionally checkpoint and run until timeout. Batch exit status and highest step exit status differ. | Preliminary attribution had not yet incorporated stdout/stderr; cannot infer defect prevalence. | Accounting observation | Time requests; Steps and lifecycle; Effective submission semantics (valid resolution context) | Qualification; Method: intentional timeout and step/batch status semantics limit attribution |
| Additional threads can hurt | VII-C, pp. 13-14; Figs. 14-15 | HPX STREAM bandwidth drops beyond roughly 100 workers; authors attribute this to grain size relative to synchronization. | Snapshot runtime implementation; expected SNC improvements are future work. | Measurement / explanation | Effective concurrency; Capacity and scaling; Preparation and runtime environment (runtime policy tuning) | Support; Qualification: runtime synchronization makes additional workers counterproductive |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Strong direct script evidence from selected center workloads and early access. | Supports mechanisms/prior art; not representative defect rates. |
| Measurement and comparison | Application optimization combines code and settings; generator only described. | Do not assign aggregate speedups to binding or validation. |
| Dependence and uncertainty | Repetitions/intervals absent; benchmark reports overlap cited studies. | Descriptive evidence with shared-family tracking. |
| Transparency and reproducibility | Concrete flags, diagrams and historical Slurm version supplied; no complete rule set/raw corpus. | Sufficient to classify controls, insufficient to reproduce outcome rates. |
| Context and transferability | KNL topology, MCDRAM, site modes and filesystem behavior determine recommendations. | Transfer control relationships, not numerical recipes. |

Figure 5's caption describes AVX512 versus AVX2, whereas the preceding text describes AVX512 versus disabled vectorization; the vectorization baseline is ambiguous. Runtime variability up to 30% has several proposed causes (VI-C), not a controlled causal decomposition. Hardware faults and network quiesces are counterexamples to attributing poor performance solely to scripts.

## Implication for the Slurm review

- Supported contribution: direct prior art for site-aware script generation, validity/warning separation, affinity validation and intent-sensitive interpretation of job outcomes.
- What this paper does not establish: a validated static detector, universal safe bindings or prevalence of user errors.
- Tentative information requirement: script/data flow plus site topology, runtime versions, memory policy, workload intent and observed affinity/job-step evidence.
- Conflicting or qualifying evidence to preserve: leaving cores unused can simplify valid mappings; preferred memory fallback and intentional timeout can be correct; additional threads or advanced memory modes need not help.
- Relevant follow-up references: [16-17] NESAP benchmarks; [31] VASP CUG study; [28-29] generator/xthi artifacts, discovery only.
- Final inclusion decision and remaining checks: include as direct evidence; later publisher edition was not compared; independent human validation remains pending.
