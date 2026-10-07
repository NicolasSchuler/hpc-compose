# Job Management with mpi_jm

## Identity and relevance

- Authors/year/venue: Evan Berkowitz, Gustav Jansen, Kenneth McElvain, André Walker-Loud; ISC High Performance 2018 International Workshops, LNCS 11203, pp. 432-439 (2018).
- Identifier/source: [10.1007/978-3-030-02465-9_30](https://doi.org/10.1007/978-3-030-02465-9_30), [publisher PDF](https://link.springer.com/content/pdf/10.1007/978-3-030-02465-9_30.pdf).
- Exact edition: complete publisher chapter, 8 PDF pages corresponding to printed pp. 432-439; previously retrieved 2026-10-03 at `/private/tmp/icpe-slr-corpus/workflows/mpi-jm-reserve.pdf`, reused and verified in this continuation. PDF created December 2018.
- Reader/lane: AI `/root/remaining_workflows`; workflow execution continuation.
- Relevance: **Supporting HPC evidence**, questions 1/3/4: user-specified resource/time/priority fields, task/block geometry, launch placement and CPU/GPU co-execution. The measured deployment does not identify Slurm.
- Family: later report in the METAQ/mpi_jm CalLat lattice-QCD family. It adds an early Sierra experiment beyond the task-bundling report; architecture/history are dependent, not independent replications.

## Full-reading receipt

- **8 pages**, complete sequential untruncated **1-4, 5-8**; §§1-4, acknowledgements and all 15 references; no appendix/designated supplement.
- Figures 1-2 visually inspected on PDF pp. **4, 6** (printed 435, 437); no tables. Figure 2's axis extends to 8,000 GPUs, but plotted baseline points reach about 6,400 and mpi_jm points about 2,800. Axis extent is not tested co-execution scale.
- No software/runtime audit, cited MPI-standard audit or raw measurement artifact read. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: §2.3 PDF p. 5 discusses child failure before communicator disconnection; §3 p. 6 specifies actual Python job fields; §4 p. 7 says only GPU-task performance is quoted and reports a large-scale mpirun limitation.

## Research question, design, and context

mpi_jm replaces a run-command per task with one MPI master per allocated node, a scheduler process and `MPI_Comm_spawn` workers. Tasks are restricted to configurable topology blocks. Users provide executable, environment, parameters, resource and wallclock requests, priorities and callbacks through Python; YAML compatibility is expected rather than evaluated.

Early Sierra/LLNL tests integrate mpi_jm into QMP and co-run GPU lattice-QCD linear solves with CPU-only tensor contractions. A 48³×64 lattice favors four nodes/16 GPUs per solve. The scaling experiment increases independent problem instances with GPU count, analogous to weak scaling. Only GPU TFLOP/s is reported; CPU throughput, charged resource savings, repeats, dispersion, exact command arguments and all hardware/software details are not reported. The MPI implementation discussion is version-specific and based on preliminary tests, not a controlled implementation survey.

## Extracted evidence

**Synthesis use.** This incremental METAQ/mpi_jm report contributes block/lifecycle design and historical MPI compatibility observations plus a GPU-component co-execution result. Unequal plotted ranges, absent CPU throughput and preliminary backend measurements prevent total-resource savings or broad robustness claims; the unspecified launch workaround remains unresolved.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Resource fragmentation motivates topology blocks | §2.1 PDF p. 4 / printed 435, Fig. 1 | Workers fit within one block, arranged to preserve communication locality; CPU and GPU resource combinations can coexist. | Schematic layout; no randomized topology comparison. | Architecture | Placement and visibility; Capacity and scaling; Steps and lifecycle | Method; Background: schematic locality-aware resource blocks, not measured fragmentation benefit |
| Fault isolation depends on the MPI lifecycle | §2.3 PDF p. 5 / printed 436 | Disconnecting parent/child communicators can contain later task failures; failure before disconnection can still affect the encompassing job. | Several MPI implementations did not honor required behavior; not universal robustness. | Author implementation observation | Steps and lifecycle; Preparation and runtime environment (runtime compatibility) | Support; Qualification: failure isolation depends on disconnect stage and MPI implementation |
| MPI choice changes feasibility and overhead | §2.3 PDF pp. 5-6 / printed 436-437 | Contemporary SpectrumMPI lacked required spawn/disconnect support; initial alternatives incurred about 20% penalty, while preliminary MVAPICH 2.3 tests showed about 1% slowdown relative to native SpectrumMPI. | August 2018 context; no detailed test population or uncertainty, not current backend guidance. | Preliminary measurement/report | Preparation and runtime environment (runtime compatibility) | Support; Qualification: preliminary historical spawn/disconnect compatibility and overhead |
| Configuration is more than launch syntax | §3 PDF p. 6 / printed 437 | Python jobs supply resource/time needs, environment and pre/post callbacks. | Metadata accuracy remains necessary; future YAML layer not established. | Design | Capacity and scaling; Time requests; Steps and lifecycle | Method; Background: declared resources, time and callbacks are runtime inputs |
| Heterogeneous co-execution can preserve GPU throughput | §4 PDF pp. 6-7 / printed 437-438, Fig. 2 | Co-running CPU contractions and GPU solves shows no reported loss of GPU-task scaling over overlapping tested points; sustained throughput is described as roughly 20% of peak. | Only GPU performance quoted; no CPU result or full resource-efficiency denominator. mpi_jm plotted range is smaller than baseline. | Measurement | Effective concurrency; Capacity and scaling | Support; Qualification: GPU-only co-execution result with unequal scales and no CPU/resource-cost result |
| Launch scale has implementation limits | §4 PDF p. 7 / printed 438 | A large-node-count mpirun problem was encountered; authors say particular command-line arguments can cure it. | Arguments/limit not supplied; scaling to arbitrary size is expectation. | Observation and future claim | Task granularity and scheduler load; Preparation and runtime environment (runtime compatibility) | Support; Unresolved: large-scale launcher problem and unspecified workaround |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Actual early Sierra execution, one lattice-QCD application pair. | Supporting configuration evidence, no broad user population. |
| Measurement and comparison | GPU curves are visible; CPU gains and resource cost absent, scales unequal. | Preserve GPU-specific result; no total-machine efficiency or 8,000-GPU co-run claim. |
| Dependence and uncertainty | Same author/runtime/application lineage as METAQ; repeat counts not stated. | New experiment within one family, not independent replication. |
| Transparency and reproducibility | Publisher chapter, QMP/MPI references and version observations; missing exact launch workaround and raw data. | Human source checks possible; run reproduction pending. |
| Context and transferability | MPI spawn support, disconnect semantics, topology and site co-use policies matter. | Requires runtime/backend checks; static Slurm syntax cannot establish safety. |

## Implication for the Slurm review

- Contribution: configuration validation should combine task geometry, launch backend capability and workload-specific CPU/GPU sharing. Useful work can overlap without hurting the measured GPU component.
- Does not establish: improved CPU throughput, lower node-hours, generic fault isolation, arbitrary launch scale, a static checker, or current Slurm behavior.
- Information requirement: **resolved resources, site/MPI configuration, workload intent and runtime evidence**; script syntax alone is insufficient.
- Qualification: naive fill-all-capacity rules would miss bandwidth, policy and backend constraints. The measured co-run range and GPU-only denominator must remain explicit.
- Follow-ups: cited MPI standard and QMP source are implementation leads; *Automated lattice data generation* is a related discovery reference, not independently read here.
- Decision: **Include, Supporting HPC evidence, full_read**; human validation pending. Treat the Sierra result as incremental evidence in the existing METAQ/mpi_jm family.
