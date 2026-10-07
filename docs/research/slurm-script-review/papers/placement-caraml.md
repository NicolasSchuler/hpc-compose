# Performance and Power: Systematic Evaluation of AI Workloads on Accelerators with CARAML

## Identity and relevance

- Authors, year, venue/publication status: Chelsea Maria John, Stepan Nassyr, Carolin Penke, Andreas Herten; 2024 SC Workshops paper, read through its author preprint.
- DOI/arXiv and primary source URL: [10.1109/SCW63240.2024.00158](https://doi.org/10.1109/SCW63240.2024.00158); [arXiv:2409.12994v2](https://arxiv.org/abs/2409.12994v2), [PDF](https://arxiv.org/pdf/2409.12994v2).
- Exact edition, retrieval date, local source path: v2, 29 October 2024, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/2409.12994v2.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Direct**; the tool generates Slurm scripts, and section V documents actual Slurm task/GPU/CPU binding, rank, PMIx, and network-configuration problems and fixes (questions 1, 3, 4).
- Related reports/shared dataset or study family: CARAML/jpwr and JSC accelerator benchmarking; the proceedings and arXiv versions are one paper. JUBE and the JUPITER benchmark suite are distinct tools/papers, not extra evidence extracted here.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **13 PDF pages**, consecutive untruncated chunks **1-4, 5-8, 9-13**.
- Main sections, appendices, references, tables and figures covered: sections I-VI, reproducibility statement, acknowledgments, all 38 references, Appendix execution instructions through final page, Figures 1-4 and Tables I-III.
- Visual inspection performed and extraction gaps resolved: pp. 2-3 and 7-10 inspected; repaired text interleaving around Figure 1 and the multi-column hardware table; read all throughput/energy charts and scaling heatmaps with their GPU/GCD denominators.
- Supplementary material read; unavailable/unread items and their consequence: no separate supplement supplied. Linked repositories and current upstream issue status were not audited or executed; historical observations are not claims that a bug remains today.
- Full/partial status and reason: **full_read**, complete supplied manuscript and appendix.
- Human validation: pending; AI-produced record; parent checking pending.

Section III-A (pp. 4-6) explains separate model/code choices for IPUs and GPUs and script generation through `platform.xml`. Section IV (pp. 6-9) distinguishes throughput from convergence and excludes roughly one hour of IPU graph compilation. Section V-C (pp. 9-10) gives concrete Slurm affinity settings and warns about helper-thread space. Appendix (pp. 12-13) separates container preparation, benchmark runs, postprocessing and results commands.

## Research question, design, and context

CARAML automates throughput and energy comparisons for transformer and ResNet50 training on seven node configurations from JURECA, WestAI and JEDI: A100, H100 PCIe/SXM, GH200 variants, AMD MI250 and Graphcore GC200. JUBE resolves parameter sweeps and dependencies and generates Slurm jobs; PyTorch/Megatron-LM, TensorFlow/Horovod, and vendor-specific containers implement training. Runtime/software differences are explicitly discussed rather than eliminated.

GPU transformer experiments use an 800M-parameter model and OSCAR data, microbatch four and data parallelism, with global batches 16-4096. The four-IPU system instead uses a 117M model, synthetic data and pipeline parallelism. GPU runs terminate according to a duration setting; the IPU run uses one epoch. ResNet50 throughput is described from 100-iteration GPU benchmarks, while reported energy is associated with a full ImageNet epoch (1,281,167 images); IPU code uses one epoch. Thus the paper does not establish training convergence or an equal-training-work hardware ranking.

Metrics include tokens/images per second and per Wh, with vendor counters queried by a separate measurement thread. Independent repetition counts, confidence intervals and precise counter sampling/calibration uncertainty are not reported. MI250 exposes two GPU dies per package, requiring explicit denominator distinctions. Benchmark results use carefully selected affinity settings, but there is no controlled bound-versus-unbound experiment quantifying their individual contribution.

## Extracted evidence

**Synthesis use.** The extracts supply concrete, site-specific launch, affinity, helper-thread and container-compatibility mechanisms, plus a method for avoiding measurement-output collisions. Aggregate accelerator throughput and energy comparisons neither isolate the benefit of these fixes nor establish equal-work training quality or configuration-defect frequency.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| GPU affinity spans task counts and CPU allocation | V-C, p. 10 | Authors use one Slurm task per GPU with CPU cores local to that GPU. JEDI example: `--ntasks=4 --cpus-per-task=72 --gpus-per-task=1`. | Four Grace-Hopper superchips; not a portable universal count. No isolated speedup reported. | Implementation experience / prescription | Placement and visibility; Effective concurrency | Advice; Background: implemented topology-specific configuration without an ablation |
| CPU binding masks must accommodate communication helpers | V-C, p. 10 | NCCL needs sufficiently open CPU masks for its helper thread; JURECA A100 requires targeting suitable NUMA domains with `--cpu-bind` because not every CPU chiplet has GPU affinity. | Workload/runtime/topology dependent; no numeric minimum mask size is supplied. | Implementation experience | Placement and visibility; Effective concurrency | Support: helper-thread requirements constrain usable CPU masks |
| Multiple launch mechanisms can conflict | V-C, pp. 9-10 | Slurm and framework-spawned processes can produce conflicting ranks; IPoIB hostname selection required a site-specific `MASTER_ADDR` transformation and patched launcher. | Historical JSC environment; no incident frequency or comparative performance estimate. | Reported execution problems | Effective concurrency; Steps and lifecycle; Preparation and runtime environment (runtime compatibility) | Support; Qualification: combined historical launcher/rank and network problems |
| Container boundary configuration can determine launch compatibility | V-B, p. 9 | Their setup requires `PMIX_SECURITY_MODE=native` outside Apptainer but inside the Slurm-distributed command. | Site-specific PMIx compatibility fix, not global security/default advice. | Implementation experience | Preparation and runtime environment (runtime compatibility) | Support: environment placement resolves a site-specific container launch incompatibility |
| Automated measurements need rank-specific output names | III-A4, p. 6 | Per-node jpwr output can race; filename suffixes resolved from `SLURM_PROCID` prevent output collisions in the described scheme. | Measurement artifact correctness; not measured compute speedup. | Implementation mechanism | Storage and staging; Steps and lifecycle | Method; Support: rank-specific files prevent a measurement-output race |
| Higher throughput is not necessarily better training or energy efficiency | IV, pp. 6-10; Figs. 2-4 | Larger batches commonly increase GPU throughput; authors warn about convergence. H100 PCIe often leads energy efficiency despite faster GH200 throughput. | Different power envelopes, node composition and codes; IPU/GPU transformer models differ. | Measurements with author qualifications | Capacity and scaling | Qualification; Method: unequal training workloads and energy objectives limit rankings |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Actual Slurm integration experience across selected accelerator nodes at one institution. | Direct configuration examples, no representative script population. |
| Measurement and comparison | Explicit architectures and normalization; no affinity ablation. Model, parallelism, data and timing boundaries differ. | Do not attribute aggregate hardware differences to binding or claim equal-budget convergence. |
| Dependence and uncertainty | Independent runs and error estimates absent. | Treat performance points as reported descriptions. |
| Transparency and reproducibility | Open repositories, commands and appendix supplied; exact environments/code not reproduced here. | Reproduction supported in principle, not verified. |
| Context and transferability | Site networking, PMIx and CPU/GPU topology determine correctness of commands. | Require site/runtime context before emitting fixes. |

## Implication for the Slurm review

- Supported contribution: catalog task/GPU/CPU consistency, topology-aware binding, helper-thread room, launcher rank conflicts, and environment placement across container boundaries.
- What this paper does not establish: configuration-problem prevalence, an evaluated detector, quantified affinity benefit, or convergence-quality hardware rankings.
- Tentative information requirement: script/resolved launch flow, site CPU/GPU/NUMA topology, container/runtime configuration and workload intent; runtime evidence for performance.
- Conflicting or qualifying evidence to preserve: restrictive affinity can impair helpers; more devices or larger batches do not guarantee efficiency; energy and throughput rankings differ.
- Relevant follow-up references: JUBE workflow paper [30], JUPITER benchmark suite [19], and Horovod [38]; discovery only, deduplicate with other lanes before assignment.
- Final inclusion decision and remaining checks: include as direct implementation evidence; parent/human validation pending. Benchmark results do not supply a controlled effect size for the listed Slurm fixes.
