# Optimising CP2K for the Intel Xeon Phi

## Identity and relevance

- Authors, year, venue/publication status: Fiona Reid and Iain Bethune; PRACE white paper, institutional publication year 2013.
- DOI/arXiv and primary source URL: no DOI verified; [PRACE report wp140](https://prace-ri.eu/wp-content/uploads/wp140.pdf), with [University of Edinburgh metadata](https://www.research.ed.ac.uk/en/publications/optimising-cp2k-for-the-intel-xeon-phi).
- Exact edition, retrieval date, local source path: complete original PRACE white-paper PDF, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/placement-cp2k-xeon-phi.pdf`. PDF metadata records creation on 2014-01-16; this does not overwrite the institution's publication year or identify an additional study.
- Reader and lane: AI `/root/remaining_placement`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; compares MPI/OpenMP mixtures under device-memory limits and changing application parallelism (questions 1, 3, 4). No measured binding-policy comparison.
- Related reports/shared dataset or study family: [2021 CP2K affinity pilot](placement-cp2k-affinity.md) cites this report; its methanol/CPU study is distinct from this Langasite/native-MIC case. [2014 Cray CP2K study](placement-cp2k-cray.md) shares authors and application development history, not an independent replication of a universal CP2K prescription. Earlier PRACE wp152, cited as [2], used a different test case but supplies kernel-development context; discovery only.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **22 PDF pages**, complete untruncated **1-4, 5-8, 9-12, 13-16, 17-22**; printed and PDF page numbers agree.
- Main sections, appendices, references, tables and figures covered: sections 1-6, Table 1, Figures 1-15, all eight references, Appendix A's entire Langasite input including atom coordinates, and Appendix B's FFT input.
- Visual inspection performed and extraction gaps resolved: original pp. 3-5 and 7-14; Table 1, all performance graphs (Figures 2-11), and timing-profile Figures 12-13 inspected. Restored legends, thread-count annotations and distinctions between kernel and application timings.
- Supplementary material read; unavailable/unread items and their consequence: input appendices included; external basis/pseudopotential data files, exact historical source checkout, full sweep timings and raw repetitions not obtained. Institutional mirror returned HTTP403, while PRACE supplied the full report.
- Full/partial status and reason: **full_read**, complete supplied report and appendices.
- Human validation: pending; this record was produced by an AI reader.

Section 2 (pp. 2-4) changes scientific accuracy and iteration counts to fit the experiment on an 8-GB card. Section 3 (pp. 5-12) changes code and libraries. Section 4 (pp. 12-14) reports different best host/device mixtures; section 5 (p. 15) proposes offload as future work rather than a demonstrated solution.

## Research question, design, and context

This PRACE Preparatory Access project investigates porting and parallelizing CP2K for a Langasite materials calculation provided by Ben Slater. Native Intel Xeon Phi 5110P execution uses 60 cores/four contexts per core, 8 GB memory, and EURORA host nodes with two eight-core E5-2678W processors at 3.1 GHz. The environment is CentOS 6.3/PBS with Intel compiler 13.1.3; MKL 11.1.0 and FFTW 3.3.3 are compared for FFT work. Individual source revisions/fixes are named, but no single complete initial/final source checkout or exact CP2K release is pinned.

The original calculation takes over ten hours on 16 host MPI ranks and more than 20 GB memory. Reduced iteration counts, a smaller oxygen basis and lower grid cutoff produce a short, lower-accuracy benchmark; initialization therefore occupies a different share of runtime. Reported reduced memory is about 422 MB/rank, but total memory does not scale linearly with rank count. Four builds distinguish serial, OpenMP-only, MPI-only and hybrid execution. Host tests cover up to 16 cores; native-MIC configurations are limited by memory and use threads to access more execution contexts. Kernel tests often fix eight MPI ranks and vary one to 30 threads/rank, chosen for practical runtime and coverage rather than a proven global optimum. Separate FFT tests use two ranks and a 125³ grid. Application runtime, kernel runtime and profile timing are distinct metrics; repetitions, confidence intervals, run order and exact affinity settings are not reported.

## Extracted evidence

**Synthesis use.** The report supports memory-constrained rank/thread selection and the need for executable parallelism before additional threads can help. Code, libraries, machine and scientific workload change together, so the timings are not isolated launch or affinity effects; the small FFT share and unevaluated offload proposal further bound the contribution.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Memory limits constrain feasible MPI/thread mixtures | §2, pp. 2-4; Table 1/Figs. 2-3 | Native MIC runs could use at most 16 MPI ranks; threading exposes more device contexts within memory limits. | Halos/buffers prevent simple rank-linear memory extrapolation; benchmark was changed to fit. | Observation / explanation | Capacity and scaling | Support; Qualification: feasible mixtures also require a reduced scientific benchmark |
| Best mixture differs by machine and executable | §2, pp. 3-4; §4, pp. 12-14 | Initial host MPI-only 16-rank timing is 83.188 s; initial MIC best is 671 s at 8 ranks × 16 threads. Final MIC best is about 451 s at 16 ranks × 15 threads; host remains about 83 s with 16 MPI ranks. | Different architecture, code and library conditions; no isolated affinity or job-flag effect. | Measurement | Capacity and scaling | Support; Qualification: architecture, code, libraries and selected mixtures differ |
| Thread counts cannot compensate for unthreaded kernels | §3, pp. 5-10; Figs. 4-8 | Previously unthreaded build routines remain roughly constant across thread counts; added parallel loops enable some routines to scale. | Kernel behavior varies, with weaker non-forces scaling; not a universal benefit from increasing requested CPUs. | Measurement / mechanism | Effective concurrency; Capacity and scaling | Support: additional threads cannot supply parallelism absent from the executable |
| Faster library kernel may barely affect this application | §3, pp. 10-11; Fig. 9 | MKL outperforms FFTW in the isolated FFT test through about 32 threads, but FFT contributes below 1% of this Langasite run. | Larger FFT-heavy workloads may differ; kernel timing is not whole-application speedup. | Measurement / qualification | Preparation and runtime environment (runtime policy tuning) | Qualification: library-kernel improvement has little effect in this workload |
| Scientific workload changes are material | §2, pp. 2-3; Appendix A, pp. 17-22 | Oxygen basis, cutoff and iteration counts are reduced, including cutoff 600 to 50 and iteration limits to one. | Lower accuracy and shortened run; not the original production calculation's performance. | Method / limitation | Not assigned | Method; Qualification: scientific accuracy and timed work were reduced |
| Offload is a proposed direction | §§5-6, p. 15 | Authors propose moving suitable work to the device while retaining host computation. | No offload implementation or performance result here. | Proposal | Not assigned | Background; Qualification: offload is an unevaluated application-design proposal |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | One materials calculation deliberately altered to fit one accelerator. | Concrete resource-feasibility evidence, limited workload generality. |
| Measurement and comparison | Code parallelization, toolchain/library and best launch mixture change together. | Overall improvement cannot be assigned solely to launch configuration. |
| Dependence and uncertainty | Related timing/profile presentations; repetitions and uncertainty absent. | Descriptive evidence, not replicated policy performance. |
| Transparency and reproducibility | Full benchmark inputs and component discussion, incomplete historical build/raw timing artifacts. | Inputs aid reproduction; exact numerical results remain unverified. |
| Context and transferability | Native MIC, small device memory, shortened/approximate calculation. | Avoid extrapolating to current CPU/GPU systems or full-accuracy simulations. |

The overall best MIC change 671→451 s means about 33% less elapsed time, or about 49% higher execution rate; those denominators differ. Other percentages refer to particular builds/configurations. The final reported 16×15 mixture uses 240 contexts, yet p. 14 says further memory reduction is required to use all 240 virtual threads. That internal inconsistency is unresolved; neither count is silently corrected. Figure 11's nearby broken reference is a document-rendering error, not evidence of an absent graph.

## Implication for the Slurm review

- Supported contribution: rank replication, memory feasibility and executable threading support are necessary context for resource/concurrency advice.
- What this paper does not establish: a binding benefit, universal hybrid optimum, Slurm defaults, script-defect prevalence or independently validated detection.
- Tentative information requirement: actual MPI/thread layout, memory per rank/device, scientific input, executable/library build and runtime profile.
- Conflicting or qualifying evidence to preserve: MPI-only wins on the tested host; native MIC remains slower after tuning; FFT kernel improvement has negligible whole-case benefit.
- Relevant follow-up references: [2] Evaluating CP2K on Exascale Hardware: Intel Xeon Phi (PRACE wp152) and [6] prior build-core threading work; discovery candidates, not additional read evidence.
- Final inclusion decision and remaining checks: include supporting HPC evidence, keeping code changes and workload reductions separate from configuration effects; human validation pending.
