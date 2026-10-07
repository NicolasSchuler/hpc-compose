# LIKWID: Lightweight Performance Tools

## Identity and relevance

- Authors, year, venue/publication status: Jan Treibig, Georg Hager, Gerhard Wellein; arXiv manuscript first posted 2011, revised 2013. The related ICPP workshops publication is from 2010; this record concerns the supplied longer manuscript.
- DOI/arXiv and primary source URL: [arXiv:1104.4874v2](https://arxiv.org/abs/1104.4874v2); [exact PDF](https://arxiv.org/pdf/1104.4874v2). Related publication DOI: [10.1109/ICPPW.2010.38](https://doi.org/10.1109/ICPPW.2010.38); equivalence to this edition is not assumed.
- Exact edition, retrieval date, local source path: v2, 7 January 2013, 12-page manuscript; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/1104.4874v2.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; explicit thread placement, MPI process cpusets, and NUMA interleaving settings with demonstration measurements (questions 1, 3, 4).
- Related reports/shared dataset or study family: same LIKWID tool family as the 2010 workshop paper; do not count the preprint and workshop version as independent studies.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **12 PDF pages**, consecutive untruncated chunks **1-4, 5-8, 9-12**.
- Main sections, appendices, references, tables and figures covered: abstract, introduction, tools, all three case studies, conclusion, acknowledgments, all nine references, Figures 1-5 and all command/output examples. No appendices or numbered tables.
- Visual inspection performed and extraction gaps resolved: rendered pages 3, 7-10 inspected for topology, wrapper architecture, STREAM plots, time series, and NUMA bandwidth diagrams. Figure 4's caption reverses the panel metric descriptions relative to its labels/axes; the axes were used.
- Supplementary material read; unavailable/unread items and their consequence: none supplied; source code site cited but historical release and raw experiment data not retrieved, preventing reproduction.
- Full/partial status and reason: **full_read**, complete supplied manuscript.
- Human validation: pending; this record was produced by an AI reader; parent checking pending.

Section 2 (p. 3) explains why OS CPU numbers cannot substitute for cache/NUMA topology. Section 2.2 (pp. 6-7) distinguishes application from management threads and requires dynamic linking for interposition. Section 3.1 (p. 8) deliberately disables Intel affinity to construct the unpinned baseline. Section 3.3 (pp. 9-11) uses first-touch and interleaving to distinguish page locality from thread placement. Section 4 (p. 11) presents Windows and additional architecture support as future work.

## Research question, design, and context

The paper presents Linux/x86 command-line tools for topology inspection, pinning, hardware counters, MPI launch support, and microbenchmarks. It is a tool description with selected demonstrations rather than a systematic benchmark survey. Logical resource domains express node/socket/cache/NUMA groups. `likwid-pin` intercepts thread creation; runtime-specific management threads must be skipped. Hybrid use requires the MPI launch mechanism to establish each process's Linux cpuset.

The affinity case uses OpenMP STREAM triad on dual-socket Intel Westmere, six physical cores per socket and two SMT threads per core. Intel compiler 11.1 uses `-openmp -O3 -xSSE4.2 -fno-fnalias`; `KMP_AFFINITY` is disabled. The proposed placement balances threads across sockets and fills physical cores before SMT contexts. Additional demonstrations use a Lattice Boltzmann solver on four Nehalem cores and a memory-copy microbenchmark on dual-socket quad-core Nehalem.

Metrics are bandwidth, floating-point throughput, and derived hardware-counter rates. Figure 3 shows distributions but repeat count, interval definitions, randomization, and statistical tests are not reported. Figure 4's 800-ms samples within a ten-second interval are time-series observations, not independent application repetitions. Counters are core-based and include other work on each measured core; correct affinity is necessary for attribution. No scheduler evaluation or submitted-script population is studied.

## Extracted evidence

**Synthesis use.** The demonstrations support topology-aware CPU and NUMA page placement and distinguish application threads, runtime helpers and measurement scope. Their conditional bandwidth results and deliberately unpinned baseline do not establish a universal pinning or interleaving remedy, current runtime defaults, or script-defect prevalence.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Placement must use topology rather than assumed consecutive OS IDs | 2, p. 3; Fig. 1 | Logical socket/cache/NUMA domains avoid BIOS/kernel-dependent CPU numbering. | Topology discovery and runtime enforcement are prerequisites. | Design rationale | Placement and visibility | Method; Background: topology discovery replaces assumed CPU numbering |
| Account for helper threads in affinity wrappers | 2.2, pp. 6-7; Fig. 2 | The Intel OpenMP management thread is skipped; other runtimes can use explicit skip masks. Hybrid MPI requires per-process cpusets. | Described historical implementation; dynamic linking required. | Implementation observation | Placement and visibility; Preparation and runtime environment (runtime compatibility) | Method; Qualification: wrapper behavior depends on runtime helpers and dynamic linking |
| Binding can improve bandwidth stability and level | 3.1, p. 8; Fig. 3 | STREAM balanced across sockets and physical cores first has consistently higher, less variable bandwidth than the deliberately unpinned baseline. | One kernel/platform/compiler; repeat count and distribution definition absent. SMT sharing can introduce contention. | Measurement and author explanation | Placement and visibility | Support; Qualification: selected kernel and deliberately unpinned baseline |
| Page placement is separate from CPU affinity | 3.3, pp. 10-11; Fig. 5 | Effective copy bandwidth is 9.83 GB/s with sequential initialization, 23.15 with proper first touch, and 18.04 with interleaving. | One dual-socket microbenchmark. These are application rates, distinct from larger counter-derived traffic values in the figure. | Measurement | Placement and visibility | Support: CPU affinity and page initialization have distinct effects |
| Interleaving is a conditional launch-time workaround | 3.3, p. 11 | `likwid-pin -i` can interleave pages across participating NUMA domains when initialization cannot readily change. | It performs below correct first touch in this example; not a universally superior memory policy. | Prescription supported by demonstration | Placement and visibility | Advice; Qualification: interleaving loses to correct first touch in this example |
| Counter scope affects interpretation | 2.1, pp. 4-6 | Core counters include all activity on the selected cores; uncore measurements require socket-level coordination. | Workload attribution cannot be inferred solely from the command name or a process ID. | Measurement design | Not assigned | Method; Qualification: counter scope limits workload attribution |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concrete launch controls; selected microbenchmarks on historical Intel systems. | Mechanism evidence, not production prevalence. |
| Measurement and comparison | Affinity baseline and compiler flags explicit; NUMA diagram separates application and hardware traffic. | Preserve baseline and metric definitions. |
| Dependence and uncertainty | Repetition counts and plotted uncertainty definition absent; daemon samples temporally dependent. | Descriptive comparisons only. |
| Transparency and reproducibility | Commands, architecture and counter groups supplied; exact historic release/data not obtained. | Useful reproduction recipe, not reproduced results. |
| Context and transferability | Results depend on memory access, topology, runtime helpers and page initialization. | Avoid universal binding/interleaving prescriptions. |

## Implication for the Slurm review

- Supported contribution: separate CPU binding, thread-count agreement, runtime helper placement and NUMA page policy; measure both mean performance and variability.
- What this paper does not establish: frequency of erroneous Slurm scripts, script-only detection of remote pages, or performance gains for every application.
- Tentative information requirement: resolved commands/environment and process cpusets; site topology/runtime; workload initialization and runtime counter evidence.
- Conflicting or qualifying evidence to preserve: interleaving helps the poor baseline but loses to correct first touch; adding SMT contexts can create resource contention.
- Relevant follow-up references: [2] multilevel application performance analysis (2003), [5] PAPI-C (2010), and [9] Hager/Wellein's HPC textbook provide context; none is counted as read here.
- Final inclusion decision and remaining checks: include as supporting HPC evidence; edition linkage and parent/human validation remain pending.
