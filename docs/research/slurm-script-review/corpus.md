# Scholarly corpus and reading inventory

Reconciled inventory after Zotero recovery, 2026-10-03.

**122 distinct relevant papers fully read**, comprising **44 Direct**, **52 Supporting HPC evidence**, and **26 Transferable analysis method** papers. Complete supplied editions total **1,496 PDF pages**, including covers/references/appendices where present. Page totals measure reading scope, not evidence quality or independence. Each record gives actual sequential coverage, visuals, limitations and pending human validation.

These are papers relevant to the declared review questions, not all direct Slurm-script studies. Transferable-method findings do not establish HPC prevalence or performance effects. The separate center stream has 17 full documents from 14 producers and contributes zero to the paper count.

The lane registers contain 151 entries. Removing 5 resource-to-parent ownership aliases leaves 146 distinct candidate records: 17 candidate, 6 excluded, 122 full read, 1 partial.

These are retained-candidate inventory counts, not a count of all search hits or an exhaustive PRISMA screening flow. Candidates can have accessible text without having been read. Unavailable means the main text could not be obtained through the recorded attempts, not that it is unavailable worldwide. One complete supplied edition is counted once; related reports and datasets are discussed in [study-families.md](study-families.md).

Bibliographic metadata, candidate dispositions and source links are in [corpus.json](corpus.json); its record_path values are relative to this review directory. The original lane indexes preserve access attempts and ownership in their original path conventions. Missing-main-text requests are collected in [access-requests.md](access-requests.md).

## Completed readings by lane

| Lane | Full papers | PDF pages |
| --- | ---: | ---: |
| batch | 21 | 257 |
| methods | 25 | 337 |
| placement | 22 | 261 |
| resources | 26 | 263 |
| walltime | 8 | 127 |
| workflows | 20 | 251 |

## Direct

| Paper and completed extraction | Year | Pages | Primary source |
| --- | ---: | ---: | --- |
| [The Impact of More Accurate Requested Runtimes on Production Job Scheduling Performance](papers/walltime-impact.md) | 2002 | 24 | [10.1007/3-540-36180-4_7](https://pages.cs.wisc.edu/~vernon/papers/hpjs.02jsspp.pdf) |
| [SLURM: Simple Linux Utility for Resource Management](papers/batch-yoo-2003-slurm.md) | 2003 | 18 | [10.1007/10968987_3](https://www.osti.gov/servlets/purl/15003520) |
| [Are User Runtime Estimates Inherently Inaccurate?](papers/walltime-inherently-inaccurate.md) | 2005 | 11 | [10.1007/11407522_14](https://link.springer.com/content/pdf/10.1007/11407522_14.pdf) |
| [On the User–Scheduler Dialogue: Studies of User-Provided Runtime Estimates and Utility Functions](papers/walltime-user-dialogue.md) | 2006 | 12 | [10.1177/1094342006068414](https://journals.sagepub.com/doi/10.1177/1094342006068414) |
| [The Dynamics of Backfilling: Solving the Mystery of Why Increased Inaccuracy May Help](papers/walltime-dynamics.md) | 2006 | 11 | [10.1109/IISWC.2006.302737](https://dants.github.io/papers/BackfillDyn06IISWC.pdf) |
| [HPC Usage Behavior Analysis and Performance Estimation with Machine Learning Techniques](papers/resources-hpc-usage-behavior.md) | 2012 | 7 | [full-text source](https://worldcomp-proceedings.com/proc/p2012/PDP4282.pdf) |
| [Comprehensive Resource Use Monitoring for HPC Systems with TACC Stats](papers/resources-tacc-stats.md) | 2014 | 9 | [10.1109/HUST.2014.7](https://tacc.utexas.edu/media/filer_public/35/b3/35b3a32a-3c48-4d4b-a803-f9aa30c92b52/tacc_stats_hust.pdf) |
| [User Environment Tracking and Problem Detection with XALT](papers/batch-agrawal-2014-xalt.md) | 2014 | 9 | [10.1109/HUST.2014.6](https://www.osti.gov/servlets/purl/1286770) |
| [REMORA: a Resource Monitoring Tool for Everyone](papers/resources-remora.md) | 2015 | 8 | [10.1145/2834996.2834999](https://doi.org/10.1145/2834996.2834999) |
| [Toward Rapid Understanding of Production HPC Applications and Systems](papers/resources-rapid-understanding.md) | 2015 | 10 | [10.1109/CLUSTER.2015.71](https://www.sandia.gov/app/uploads/sites/218/2022/08/15_CLUSTER.pdf) |
| [Helping HPC Users Specify Job Memory Requirements via Machine Learning](papers/resources-memory-prediction.md) | 2016 | 8 | [arXiv:1611.02905v1](https://arxiv.org/abs/1611.02905) |
| [Shifter: Containers for HPC](papers/batch-canon-2016-shifter.md) | 2016 | 8 | [full-text source](https://cug.org/proceedings/cug2016_proceedings.orig/includes/files/pap103.pdf) |
| [System Noise Revisited: Enabling Application Scalability and Reproducibility with SMT](papers/placement-system-noise-smt.md) | 2016 | 14 | [10.1109/IPDPS.2016.48](https://www.osti.gov/servlets/purl/1259769) |
| [Understanding Application and System Performance Through System-wide Monitoring](papers/resources-tacc-system-monitoring.md) | 2016 | 9 | [10.1109/IPDPSW.2016.145](https://doi.org/10.1109/IPDPSW.2016.145) |
| [METAQ: Bundle Supercomputing Tasks](papers/workflows-metaq.md) | 2017 | 15 | [arXiv:1702.06122v1](https://arxiv.org/abs/1702.06122v1) |
| [Preparing NERSC users for Cori, a Cray XC40 system with Intel Many Integrated Cores](papers/placement-cori-users.md) | 2017 | 15 | [10.1002/cpe.4291 (2018 journal edition; 2017 CUG preprint read)](https://cug.org/proceedings/cug2017_proceedings/includes/files/pap161s2-file1.pdf) |
| [Machine Learning Predictions for Underestimation of Job Runtime on HPC System](papers/walltime-underestimation-ml.md) | 2018 | 20 | [10.1007/978-3-319-69953-0_11](https://link.springer.com/content/pdf/10.1007/978-3-319-69953-0_11.pdf) |
| [Sarus: Highly Scalable Docker Containers for HPC Systems](papers/batch-benedicic-2019-sarus.md) | 2019 | 15 | [10.1007/978-3-030-34356-9_5](https://doi.org/10.1007/978-3-030-34356-9_5) |
| [User Estimates Inaccuracy Study in HPC Scheduler](papers/walltime-inaccuracy-study.md) | 2019 | 11 | [10.1007/978-3-319-91446-6_47](https://link.springer.com/content/pdf/10.1007/978-3-319-91446-6_47.pdf) |
| [Correcting Job Walltime in a Resource-Constrained Environment](papers/walltime-correction.md) | 2020 | 20 | [10.1007/978-3-030-48842-0_8](https://link.springer.com/content/pdf/10.1007/978-3-030-48842-0_8.pdf) |
| [Exascale potholes for HPC: Execution performance and variability analysis of the flagship application code HemeLB](papers/placement-hemelb-variability.md) | 2020 | 12 | [10.1109/HUSTProtools51951.2020.00014](https://apps.fz-juelich.de/jsc-pubsystem/zotero-lists/attachments/2020-Exascale_potholes_for_HPC__Execution_performance_and_variability_analysis_of_the_flagship_application_code_HemeLB-PYUF4KXY.pdf) |
| [Fifteen quick tips for success with HPC, i.e., responsibly BASHing that Linux cluster](papers/batch-alnasir-2021-fifteen-tips.md) | 2021 | 9 | [10.1371/journal.pcbi.1009207](https://journals.plos.org/ploscompbiol/article?id=10.1371/journal.pcbi.1009207) |
| [Toward Real-time Analysis of Experimental Science Workloads on Geographically Distributed Supercomputers](papers/workflows-balsam-realtime.md) | 2021 | 13 | [arXiv:2105.06571v2](https://arxiv.org/abs/2105.06571v2) |
| [Accelerating Scientific Workflows on HPC Platforms with In Situ Processing](papers/workflows-insitu-workflows.md) | 2022 | 10 | [10.1109/CCGrid54584.2022.00009](https://web.cels.anl.gov/~tpeterka/papers/2022/do-ccgrid22-paper.pdf) |
| [Evaluating Integration and Performance of Containerized Climate Applications on a HPE Cray System](papers/batch-abraham-2022-climate-containers.md) | 2022 | 8 | [full-text source](https://cug.org/proceedings/cug2022_proceedings/includes/files/pap114s2-file1.pdf) |
| [NERSC Job Script Generator](papers/batch-shao-2022-job-script-generator.md) | 2022 | 3 | [10.1109/HUST56722.2022.00010](https://sc22.supercomputing.org/session/index-34.htm?p=3480&post_type=page&sess=sess464) |
| [Scaling Podman on Perlmutter: Embracing a community-supported container ecosystem](papers/batch-stephey-2022-podman.md) | 2022 | 11 | [10.1109/CANOPIE-HPC56864.2022.00008](https://doi.org/10.1109/CANOPIE-HPC56864.2022.00008) |
| [Architecture of the Slurm Workload Manager](papers/batch-jette-2023-slurm-architecture.md) | 2023 | 22 | [10.1007/978-3-031-43943-8_1](https://www.jsspp.org/papers23/JSSPP_2023_keynote_SLURM.pdf) |
| [Containers Everywhere: Towards a Fully Containerized HPC Platform](papers/batch-fulton-2023-containers-everywhere.md) | 2023 | 10 | [full-text source](https://cug.org/proceedings/cug2023_proceedings/includes/files/pap145s2-file1.pdf) |
| [Improving Accuracy of Walltime Estimates in PBS Professional Using Soft Walltimes](papers/walltime-pbs-soft-limits.md) | 2023 | 18 | [10.1007/978-3-031-22698-4_10](https://jsspp.org/papers22/3.pdf) |
| [Jobstats: A Slurm-Compatible Job Monitoring Platform for CPU and GPU Clusters](papers/resources-jobstats.md) | 2023 | 7 | [10.1145/3569951.3604396](https://doi.org/10.1145/3569951.3604396) |
| [ZeroSum: User Space Monitoring of Resource Utilization and Contention on Heterogeneous HPC Systems](papers/resources-zerosum.md) | 2023 | 11 | [10.1145/3624062.3624145](https://www.nic.uoregon.edu/~khuck/zerosum/zerosum.pdf) |
| [Command Lines vs. Requested Resources: How Well Do They Align?](papers/batch-fulton-2024-command-lines-requested-resources.md) | 2024 | 7 | [full-text source](https://cug.org/proceedings/cug2024_proceedings/includes/files/pap129s2-file1.pdf) |
| [Containers-first user environments on HPE Cray EX](papers/batch-cruz-2024-containers-first.md) | 2024 | 11 | [full-text source](https://cug.org/proceedings/cug2024_proceedings/includes/files/pap107s2-file1.pdf) |
| [Full-stack Approach to HPC testing](papers/batch-elahi-2024-full-stack-testing.md) | 2024 | 9 | [full-text source](https://www.cug.org/proceedings/cug2024_proceedings/includes/files/pap104s2-file1.pdf) |
| [HPC Jobs Classification and Resource Prediction to Minimize Job Failures](papers/resources-job-failure-prediction.md) | 2024 | 7 | [10.1145/3674912.3674914](https://doi.org/10.1145/3674912.3674914) |
| [Performance and Power: Systematic Evaluation of AI Workloads on Accelerators with CARAML](papers/placement-caraml.md) | 2024 | 13 | [10.1109/SCW63240.2024.00158; arXiv:2409.12994v2](https://arxiv.org/abs/2409.12994v2) |
| [A Performance Analysis of Task Scheduling for UQ Workflows on HPC Systems](papers/workflows-uq-task-scheduling.md) | 2025 | 14 | [arXiv:2503.22645v2](https://arxiv.org/abs/2503.22645v2) |
| [Modern Software Deployment on a Multi-Tenant Cray-EX System](papers/batch-biddiscombe-2025-user-environments.md) | 2025 | 12 | [full-text source](https://cug.org/proceedings/cug2025_proceedings/includes/files/pap138s2-file1.pdf) |
| [Anvil: executable verification of LLM-generated HPC operational artifacts](papers/batch-rotundo-2026-anvil.md) | 2026 | 8 | [full-text source](https://github.com/antoniorotundo2/anvil/blob/main/paper/anvil.pdf) |
| [Balancing Workload Performance and Slurm Stress: Four Nextflow Deployment Strategies](papers/workflows-nextflow-deployment.md) | 2026 | 8 | [arXiv:2608.13824v2](https://arxiv.org/abs/2608.13824v2) |
| [Getting the Most Out of Your GPUs: Automatic Cancellation of Low Efficiency Jobs, GPU Fractionalization, Detailed Metrics, and GPU Sharing](papers/resources-jobstats-gpu-interventions.md) | 2026 | 5 | [10.1145/3785462.3815871](https://researchcomputing.princeton.edu/sites/g/files/toruqf7796/files/documents/maximizing_gpus_pearc_2026.pdf) |
| [NBI-Slurm: Simplified submission of Slurm jobs with energy saving mode](papers/batch-telatin-2026-nbi-slurm.md) | 2026 | 7 | [arXiv:2604.04558v1](https://arxiv.org/abs/2604.04558v1) |
| [Sarus Suite: Cloud-native Containers for HPC](papers/batch-madonna-2026-sarus-suite.md) | 2026 | 26 | [arXiv:2604.17064v1](https://arxiv.org/abs/2604.17064) |

## Supporting HPC evidence

| Paper and completed extraction | Year | Pages | Primary source |
| --- | ---: | ---: | --- |
| [MPIPP: An Automatic Profile-guided Parallel Process Placement Toolset for SMP Clusters and Multiclusters](papers/placement-mpipp.md) | 2006 | 8 | [10.1145/1183401.1183451](https://pacman.cs.tsinghua.edu.cn/~cwg/papers_cwg/mpipp.pdf) |
| [Falkon: a Fast and Light-weight tasK executiON framework](papers/workflows-falkon.md) | 2007 | 12 | [10.1145/1362622.1362680](https://www.cs.iit.edu/~iraicu/research/publications/2007_SC07_Falkon.pdf) |
| [Towards Loosely-Coupled Programming on Petascale Systems](papers/workflows-loosely-coupled.md) | 2008 | 12 | [10.1109/SC.2008.5219768; arXiv:0808.3540v2](https://arxiv.org/abs/0808.3540v2) |
| [Workflow Task Clustering for Best Effort Systems with Pegasus](papers/workflows-pegasus-clustering.md) | 2008 | 8 | [10.1145/1341811.1341822](https://scitech.group/files/publications/singh2008clustering.pdf) |
| [Communication Characteristics and Hybrid MPI/OpenMP Parallel Programming on Clusters of Multi-core SMP Nodes](papers/placement-hybrid-cug.md) | 2009 | 13 | [full-text source](https://blogs.fau.de/hager/files/2010/07/cug09_hager_jost_rabenseifner.pdf) |
| [Towards an Efficient Process Placement Policy for MPI Applications in Multicore Environments](papers/placement-efficient-mpi-placement.md) | 2009 | 13 | [10.1007/978-3-642-03770-2_17; HAL inria-00392581v2](https://inria.hal.science/inria-00392581) |
| [Near-Optimal Placement of MPI Processes on Hierarchical NUMA Architectures](papers/placement-near-optimal-numa.md) | 2010 | 12 | [10.1007/978-3-642-15291-7_20](https://www.labri.fr/perso/ejeannot/publications/europar10.pdf) |
| [Parameterized Specification, Configuration and Execution of Data-Intensive Scientific Workflows](papers/workflows-parameterized-workflows.md) | 2010 | 19 | [10.1007/s10586-010-0133-8](https://scitech.group/files/publications/kumar2010ccj.pdf) |
| [hwloc: A Generic Framework for Managing Hardware Affinities in HPC Applications](papers/placement-hwloc.md) | 2010 | 7 | [full-text source](https://www.open-mpi.org/papers/pdp-2010/hwloc-pdp-2010.pdf) |
| [LIKWID: Lightweight Performance Tools](papers/placement-likwid.md) | 2011 | 12 | [10.1109/ICPPW.2010.38; arXiv:1104.4874v2](https://arxiv.org/abs/1104.4874v2) |
| [Performance Evaluation and Analysis of Thread Pinning Strategies on Multi-Core Platforms: Case Study of SPEC OMP Applications on Intel Architectures](papers/placement-thread-pinning.md) | 2011 | 8 | [10.1109/HPCSim.2011.5999834](https://www.labri.fr/perso/barthou/ps/inria-00636845.pdf) |
| [An Analysis of GPU Utilization Trends on the Keeneland Initial Delivery System](papers/resources-keeneland-gpu.md) | 2012 | 6 | [10.1145/2335755.2335793](https://doi.org/10.1145/2335755.2335793) |
| [Enabling Large-scale Scientific Workflows on Petascale Resources Using MPI Master/Worker](papers/workflows-pegasus-mpi.md) | 2012 | 8 | [10.1145/2335755.2335846](https://scitech.group/files/publications/rynge2012pmc.pdf) |
| [Mixed-mode implementation of PETSc for scalable linear algebra on multi-core processors](papers/placement-petsc-mixed-mode.md) | 2012 | 19 | [arXiv:1205.2005v2](https://arxiv.org/abs/1205.2005v2) |
| [Comprehensive job level resource usage measurement and analysis for XSEDE HPC systems](papers/resources-xdmod-measurement.md) | 2013 | 8 | [10.1145/2484762.2484781](https://par.nsf.gov/servlets/purl/10404074) |
| [Optimized Process Placement for Collective I/O Operations](papers/placement-collective-io-placement.md) | 2013 | 6 | [full-text source](https://www.open-mpi.org/papers/euro-mpi-2013-iopp/euro-mpi-2013-iopp.pdf) |
| [An Analysis of Node Sharing on HPC Clusters using XDMoD/TACC_Stats](papers/resources-node-sharing.md) | 2014 | 8 | [10.1145/2616498.2616533](https://par.nsf.gov/servlets/purl/10404011) |
| [CP2K Performance from Cray XT3 to XC30](papers/placement-cp2k-cray.md) | 2014 | 11 | [full-text source](https://cug.org/proceedings/cug2014_proceedings/includes/files/pap127.pdf) |
| [Performance metrics in a hybrid MPI-OpenMP based molecular dynamics simulation with short-range interactions](papers/placement-md-rank-thread-mix.md) | 2014 | 27 | [10.1016/j.jpdc.2013.12.008; arXiv:1507.07068v1 (2015 deposit)](https://arxiv.org/abs/1507.07068v1) |
| [Open XDMoD: A Tool for the Comprehensive Management of High-Performance Computing Resources](papers/resources-open-xdmod.md) | 2015 | 11 | [10.1109/MCSE.2015.68](https://par.nsf.gov/servlets/purl/10403090) |
| [The Impact of Process Placement and Oversubscription on Application Performance: A Case Study for Exascale Computing](papers/placement-oversubscription-wende.md) | 2015 | 6 | [full-text source](https://www.easc2015.ed.ac.uk/sites/default/files/attachments/EASC15Proceedings.pdf) |
| [Accommodating Thread-Level Heterogeneity in Coupled Parallel Applications](papers/placement-thread-heterogeneity.md) | 2017 | 10 | [10.1109/IPDPS.2017.13](https://www.compphys.de/publications/2017b.pdf) |
| [Portable, high-performance containers for HPC](papers/batch-benedicic-2017-portable-containers.md) | 2017 | 11 | [arXiv:1704.03383v1](https://arxiv.org/abs/1704.03383) |
| [Supporting Task-level Fault-Tolerance in HPC Workflows by Launching MPI Jobs inside MPI Jobs](papers/workflows-mpi-fault-tolerance.md) | 2017 | 12 | [10.1145/3150994.3151001](https://www.mcs.anl.gov/~wozniak/papers/Launch_2017.pdf) |
| [mpibind: A Memory-Centric Affinity Algorithm for Hybrid Applications](papers/placement-mpibind.md) | 2017 | 5 | [10.1145/3132402.3132415](https://www.osti.gov/servlets/purl/1404834) |
| [A survey of application memory usage on a national supercomputer: An analysis of memory requirements on ARCHER](papers/resources-archer-memory.md) | 2018 | 10 | [10.1007/978-3-319-72971-8_13](https://www.dcs.warwick.ac.uk/pmbs/pmbs17/PMBS/papers/paper7.pdf) |
| [Achieving Transparency Mapping Parallel Applications: A Memory Hierarchy Affair](papers/placement-memory-hierarchy-mapping.md) | 2018 | 5 | [10.1145/3240302.3240316](https://doi.org/10.1145/3240302.3240316) |
| [Balsam: Automated Scheduling and Execution of Dynamic, Data-Intensive HPC Workflows](papers/workflows-balsam-dynamic.md) | 2018 | 12 | [arXiv:1909.08704v1](https://arxiv.org/abs/1909.08704v1) |
| [Container solutions for HPC Systems: A Case Study of Using Shifter on Blue Waters](papers/batch-belkin-2018-blue-waters.md) | 2018 | 8 | [10.1145/3219104.3219145; arXiv:1808.00556v1](https://arxiv.org/abs/1808.00556) |
| [GPU Usage Reporting](papers/resources-cscs-gpu.md) | 2018 | 4 | [full-text source](https://cug.org/proceedings/cug2018_proceedings/includes/files/pap152s2-file1.pdf) |
| [Towards understanding HPC users and systems: A NERSC case study](papers/resources-nersc-users.md) | 2018 | 19 | [10.1016/j.jpdc.2017.09.002](https://www.osti.gov/servlets/purl/1439236) |
| [Using Pilot Systems to Execute Many Task Workloads on Supercomputers](papers/workflows-pilot-systems.md) | 2018 | 24 | [arXiv:1512.08194v4](https://arxiv.org/abs/1512.08194v4) |
| [Characterizing the Performance of Executing Many-tasks on Summit](papers/workflows-many-tasks-summit.md) | 2019 | 9 | [arXiv:1909.03057v1](https://arxiv.org/abs/1909.03057v1) |
| [Learning from Five-year Resource-Utilization Data of Titan System](papers/resources-titan-utilization.md) | 2019 | 6 | [10.1109/CLUSTER.2019.8891001](https://www.osti.gov/servlets/purl/1606979) |
| [Parsl: Pervasive Parallel Programming in Python](papers/workflows-parsl.md) | 2019 | 12 | [10.1145/3307681.3325400](https://parsl-project.org/publications/babuji19parsl.pdf) |
| [Quantifying Memory Underutilization in HPC Systems and Using it to Improve Performance via Architecture Support](papers/resources-quantifying-memory.md) | 2019 | 15 | [10.1145/3352460.3358267](https://www.ssrg.ece.vt.edu/papers/micro19.pdf) |
| [Study on progress threads placement and dedicated cores for overlapping MPI nonblocking collectives on manycore processor](papers/placement-progress-threads.md) | 2019 | 15 | [10.1177/1094342019860184](https://hal.science/hal-02400422/document) |
| [Educating and engaging new communities of practice with high performance computing through the integration of teaching and research](papers/batch-townsend-nicholson-2020-education.md) | 2020 | 30 | [10.1098/rsfs.2020.0003](https://discovery.ucl.ac.uk/id/eprint/10114243) |
| [Flux: Overcoming Scheduling Challenges for Exascale Workflows](papers/workflows-flux-exascale.md) | 2020 | 12 | [10.1016/j.future.2020.04.006](https://flux-framework.org/publications/Flux-FGCS-2020.pdf) |
| [On the Memory Underutilization: Exploring Disaggregated Memory on HPC Systems](papers/resources-memory-underutilization.md) | 2020 | 8 | [10.1109/SBAC-PAD49847.2020.00034](https://web.cels.anl.gov/projects/argo/publications/2020-sbacpad-peng.pdf) |
| [A Holistic View of Memory Utilization on HPC Systems: Current and Future Trends](papers/resources-holistic-memory.md) | 2021 | 13 | [10.1145/3488423.3519336](https://www.osti.gov/servlets/purl/1830495) |
| [Design and Performance Characterization of RADICAL-Pilot on Leadership-class Platforms](papers/workflows-radical-leadership.md) | 2021 | 12 | [arXiv:2103.00091v2](https://arxiv.org/abs/2103.00091v2) |
| [Performance Analysis of CP2K Code for Ab Initio Molecular Dynamics](papers/placement-cp2k-affinity.md) | 2021 | 9 | [arXiv:2109.04536v1](https://arxiv.org/abs/2109.04536v1) |
| [Performance Optimizations of Recursive Electronic Structure Solvers targeting Multi-Core Architectures (LA-UR-20-26665)](papers/placement-bml-affinity.md) | 2021 | 21 | [arXiv:2102.08505](https://arxiv.org/abs/2102.08505) |
| [Three Practical Workflow Schedulers for Easy Maximum Parallelism](papers/workflows-practical-schedulers.md) | 2021 | 11 | [10.1002/spe.3047; arXiv:2110.11461v1](https://arxiv.org/abs/2110.11461v1) |
| [A Case For Intra-rack Resource Disaggregation in HPC](papers/resources-cori-disaggregation.md) | 2022 | 26 | [10.1145/3514245](https://lightwave.ee.columbia.edu/sites/lightwave.ee.columbia.edu/files/content/publications/2022/Michelogiannakis%20et%20al.%20-%202022%20-%20A%20Case%20For%20Intra-rack%20Resource%20Disaggregation%20in%20H.pdf) |
| [RADICAL-Pilot and Parsl: Executing Heterogeneous Workflows on HPC Platforms](papers/workflows-radical-parsl.md) | 2022 | 8 | [arXiv:2105.13185v2](https://arxiv.org/abs/2105.13185v2) |
| [Analyzing Resource Utilization in an HPC System: A Case Study of NERSC’s Perlmutter](papers/resources-perlmutter-utilization.md) | 2023 | 20 | [10.1007/978-3-031-32041-5_16; arXiv:2301.05145v3](https://arxiv.org/abs/2301.05145v3) |
| [Monitoring and characterizing GPU Usage](papers/resources-iu-gpu.md) | 2023 | 8 | [full-text source](https://cug.org/proceedings/cug2023_proceedings/includes/files/pap139s2-file1.pdf) |
| [RADICAL-Pilot and PMIx/PRRTE: Executing Heterogeneous Workloads at Large Scale on Partitioned HPC Resources](papers/workflows-radical-pmix.md) | 2023 | 20 | [full-text source](https://www.ornl.gov/publication/radical-pilot-and-pmixprrte-executing-heterogeneous-workloads-large-scale-partitioned) |
| [Analyzing HPC Monitoring Data With a View Towards Efficient Resource Utilization](papers/resources-juwels-utilization.md) | 2024 | 12 | [10.1109/SBAC-PAD63648.2024.00023](https://doi.org/10.1109/SBAC-PAD63648.2024.00023) |
| [Analyzing GPU Utilization in HPC Workloads: Insights from Large-Scale Systems](papers/resources-gpu-utilization-2025.md) | 2025 | 8 | [10.1145/3708035.3736010](https://www.bu.edu/peaclab/files/2025/07/GPU_Utilization_Analysis_PEARC25.pdf) |

## Transferable analysis method

| Paper and completed extraction | Year | Pages | Primary source |
| --- | ---: | ---: | --- |
| [ABASH: Finding Bugs in Bash Scripts](papers/methods-abash.md) | 2007 | 10 | [10.1145/1255329.1255347](https://www.cis.upenn.edu/~stevez/papers/MZ07.pdf) |
| [Rehearsal: A Configuration Verification Tool for Puppet](papers/methods-rehearsal.md) | 2016 | 15 | [10.1145/2908080.2908083; arXiv:1509.05100](https://weiss.city/pubs/pldi16-rehearsal.pdf) |
| [A regression framework for checking the health of large HPC systems](papers/batch-karakasis-2017-reframe.md) | 2017 | 15 | [full-text source](https://cug.org/proceedings/cug2017_proceedings/includes/files/pap122s2-file1.pdf) |
| [An Empirical Analysis of the Docker Container Ecosystem on GitHub](papers/methods-docker-ecosystem.md) | 2017 | 11 | [10.1109/MSR.2017.67](https://ieeexplore.ieee.org/document/7962382/) |
| [Synthesizing Configuration File Specifications with Association Rule Learning](papers/methods-configv.md) | 2017 | 20 | [10.1145/3133888](https://www.cs.yale.edu/homes/zhai-ennan/configv-oopsla17.pdf) |
| [RUDSEA: Recommending Updates of Dockerfiles via Software Environment Analysis](papers/methods-rudsea.md) | 2018 | 6 | [10.1145/3238147.3240470](https://foyzulhassan.github.io/files/ASE_2018.pdf) |
| [An Empirical Case Study on the Temporary File Smell in Dockerfiles](papers/methods-temporary-file-study.md) | 2019 | 10 | [10.1109/ACCESS.2019.2905424](https://doi.org/10.1109/ACCESS.2019.2905424) |
| [Detecting Incorrect Build Rules](papers/methods-incorrect-build-rules.md) | 2019 | 11 | [10.1109/ICSE.2019.00125](https://www.cl.cam.ac.uk/~acr31/pubs/licker-buildrules.pdf) |
| [Dockerfile TF Smell Detection Based on Dynamic and Static Analysis Methods](papers/methods-temporary-file-detection.md) | 2019 | 6 | [10.1109/COMPSAC.2019.00033](https://doi.org/10.1109/COMPSAC.2019.00033) |
| [A Model for Detecting Faults in Build Specifications](papers/methods-buildfs.md) | 2020 | 29 | [10.1145/3428212](https://zenodo.org/records/4064035/files/SCMS20.pdf) |
| [Characterizing the Occurrence of Dockerfile Smells in Open-Source Software: An Empirical Study](papers/methods-docker-smell-occurrence.md) | 2020 | 13 | [10.1109/ACCESS.2020.2973750](https://doi.org/10.1109/ACCESS.2020.2973750) |
| [Escaping Dependency Hell: Finding Build Dependency Errors with the Unified Dependency Graph](papers/methods-veribuild.md) | 2020 | 12 | [10.1145/3395363.3397388](https://chengpeng-wang.github.io/publications/issta20.pdf) |
| [Learning from, Understanding, and Supporting DevOps Artifacts for Docker](papers/methods-binnacle.md) | 2020 | 12 | [10.1145/3377811.3380406; arXiv:2002.03064](https://www.microsoft.com/en-us/research/uploads/prod/2020/03/icse2020-docker.pdf) |
| [Practical Fault Detection in Puppet Programs](papers/methods-puppet-faults.md) | 2020 | 12 | [10.1145/3377811.3380384](https://dimitro.gr/assets/pdf/SMS20.pdf) |
| [DockerMock: Pre-Build Detection of Dockerfile Faults through Mocking Instruction Execution](papers/methods-dockermock.md) | 2021 | 12 | [arXiv:2104.05490v1](https://arxiv.org/abs/2104.05490v1) |
| [Refactorings and Technical Debt in Docker Projects: An Empirical Study](papers/methods-docker-refactoring.md) | 2021 | 11 | [10.1109/ASE51524.2021.9678585](https://doi.org/10.1109/ASE51524.2021.9678585) |
| [Revisiting Dockerfiles in Open Source Software Over Time](papers/methods-docker-over-time.md) | 2021 | 11 | [arXiv:2103.12298v1](https://arxiv.org/abs/2103.12298v1) |
| [Shipwright: A Human-in-the-Loop System for Dockerfile Repair](papers/methods-shipwright.md) | 2021 | 13 | [10.1109/ICSE43902.2021.00106; arXiv:2103.02591](https://pages.cs.wisc.edu/~jjhenkel/papers/icse21-shipwright.pdf) |
| [BuildSonic: Detecting and Repairing Performance-Related Configuration Smells for Continuous Integration Builds](papers/methods-buildsonic.md) | 2022 | 13 | [10.1145/3551349.3556923](https://chenbihuan.github.io/paper/ase22-zhang-buildsonic.pdf) |
| [GLITCH: Automated Polyglot Security Smell Detection in Infrastructure as Code](papers/methods-glitch.md) | 2022 | 12 | [10.1145/3551349.3556945; arXiv:2205.14371v3](https://arxiv.org/abs/2205.14371v3) |
| [Smelly Variables in Ansible Infrastructure Code: Detection, Prevalence, and Lifetime](papers/methods-smelly-variables.md) | 2022 | 12 | [10.1145/3524842.3527964](https://soft.vub.ac.be/Publications/2022/vub-tr-soft-22-09.pdf) |
| [Bash in the Wild: Language Usage, Code Smells, and Bugs](papers/methods-bash-wild.md) | 2023 | 22 | [10.1145/3517193](https://cs.uwaterloo.ca/~cnsun/public/publication/tosem22/tosem22.pdf) |
| [Control and Data Flow in Security Smell Detection for Infrastructure as Code: Is It Worth the Effort?](papers/methods-gasel-control-dataflow.md) | 2023 | 14 | [10.1109/MSR59073.2023.00079](https://cris.vub.be/ws/portalfiles/portal/95081933/vub_tr_soft_23_09.pdf) |
| [DRIVE: Dockerfile Rule Mining and Violation Detection](papers/methods-drive.md) | 2023 | 23 | [10.1145/3617173; arXiv:2212.05648v3](https://arxiv.org/abs/2212.05648v3) |
| [Do Experts Agree About Smelly Infrastructure?](papers/methods-oracle-agreement.md) | 2025 | 14 | [10.1109/TSE.2025.3553383](https://rebels.cs.uwaterloo.ca/papers/tse2025_masoumzadeh.pdf) |
| [Your Build Scripts Stink: The State of Code Smells in Build Scripts](papers/methods-build-script-smells.md) | 2025 | 13 | [arXiv:2506.17948v4](https://arxiv.org/abs/2506.17948v4) |

## Remaining candidates and exclusions

The following were not used as completed evidence. Availability is detailed in the lane register; a public link is not a reading receipt.

| Paper | Status | Reason or reading boundary |
| --- | --- | --- |
| [Accelerating Large-scale Data Exploration through Data Diffusion](https://arxiv.org/abs/0808.3546v1) | candidate | Public arXiv PDF linked; not retrieved/read in this batch. |
| [An Empirical Study of Complexity, Heterogeneity, and Compliance of GitHub Actions Workflows](https://arxiv.org/abs/2507.18062v2) | candidate | Full author text retrieved but not yet fully read; candidate only, not a missing-main-text access gap. |
| [Asserting Reliable Convergence for Configuration Management Scripts](https://www.infosys.tuwien.ac.at/team/sd/papers/OOPSLA_2016_O_Hanappi.pdf) | candidate | Complete 16-page author-hosted PDF retrieved on 2026-10-03; only first page screened to verify identity. Candidate, not fully read, and not a missing-main-text access gap. |
| [Backfilling Using System-Generated Predictions Rather Than User Runtime Estimates](https://yoav.net.technion.ac.il/files/2016/05/Pred07TPDS.pdf) | candidate | Candidate only; full reading and final eligibility not completed. See lane index for retrieval state. |
| [Breadth First Search Vectorization on the Intel Xeon Phi](https://arxiv.org/abs/1604.02844v1) | candidate | Candidate only; full reading and final eligibility not completed. See lane index for retrieval state. |
| [DeepOps & SLURM: Your GPU Cluster Guide](https://arxiv.org/abs/2405.00030v1) | candidate | arXiv metadata and abstract only |
| [Fixing Dockerfile smells: an empirical study](https://link.springer.com/article/10.1007/s10664-024-10471-7) | candidate | Full author-hosted text retrieved but not read; candidate only, not a missing-main-text access gap. |
| [Job Management and Task Bundling](https://arxiv.org/abs/1710.01986v1) | candidate | Public arXiv full-text link present; full-text retrieval/reading not attempted in this batch. Not counted as read. |
| [Job Management with mpi_jm](https://link.springer.com/chapter/10.1007/978-3-030-02465-9_30) | candidate | Publisher PDF successfully retrieved but unread; no access request currently needed. |
| [Modeling User Runtime Estimates](https://yoav.net.technion.ac.il/files/2016/05/Est05JSSPP.pdf) | candidate | Candidate only; full reading and final eligibility not completed. See lane index for retrieval state. |
| [Optimising CP2K for the Intel Xeon Phi](https://www.cp2k.org/docs) | candidate | Candidate only; full reading and final eligibility not completed. See lane index for retrieval state. |
| [Performance assessment of ensembles of in situ workflows under resource constraints](https://onlinelibrary.wiley.com/doi/abs/10.1002/cpe.7111) | candidate | Author manuscript link available; neither manuscript nor complete publisher text read. |
| [Process Placement in Multicore Clusters: Algorithmic Issues and Practical Techniques](https://www.francoistessier.info/documents/RR-8269.pdf) | candidate | Candidate only; full reading and final eligibility not completed. See lane index for retrieval state. |
| [Realizing Fast, Scalable and Reliable Scientific Computations in Grid Environments](https://arxiv.org/abs/0808.3548v1) | candidate | Public arXiv full-text link present; full-text retrieval/reading not attempted in this batch. Not counted as read. |
| [Scheduling Many-Task Workloads on Supercomputers: Dealing with Trailing Tasks](https://experts.illinois.edu/en/publications/scheduling-many-task-workloads-on-supercomputers-dealing-with-tra/) | candidate | Primary institutional abstract inspected; main-text retrieval not attempted. Do not label inaccessible. |
| [The Design of OpenMP Thread Affinity](https://link.springer.com/book/10.1007/978-3-642-30961-8) | candidate | Publisher proceedings contents accessible; individual chapter full text not yet attempted. |
| [Why Do GitHub Actions Workflows Fail? An Empirical Study](https://doi.org/10.1145/3749371) | candidate | Full author text retrieved but not yet fully read; candidate only, not a missing-main-text access gap. |
| [An Empirical Study of High Performance Computing (HPC) Performance Bugs](https://foyzulhassan.github.io/files/MSR23_HPC.pdf) | excluded | Methods-lane initial screening found no concrete job-script/configuration connection beyond generic commit taxonomy. Parent notified for possible supporting-HPC reassessment. Not fully read; not included solely because HPC appears in title. |
| [Improving the Performance and Resilience of MPI Parallel Jobs with Topology and Fault-Aware Process Placement](https://arxiv.org/abs/2012.14757) | excluded | Excluded at abstract screen as scheduler policy optimization without verified user-configuration link. Reopen only if specific evidence emerges. |
| [Outcomes of HPC User Support using a Science Gateway AI Assistant](https://inldigitallibrary.inl.gov/sites/sti/sti/Sort_93465.pdf) | excluded | Excluded after complete reading: no defensible job-configuration finding or transferable configuration-analysis method. Does not count toward eligible full reads. |
| [Polyglot Code Smell Detection for Infrastructure as Code with GLITCH](https://arxiv.org/abs/2308.09458) | excluded | Do not count separately in this bounded queue: abstract and author tool page identify companion demonstration; no distinct independent empirical study established. Can revisit if full paper adds a substantive new study. |
| [Security smells in infrastructure as code: a taxonomy update beyond the seven sins](https://arxiv.org/abs/2509.18761) | excluded | Initial abstract screening: no performance/job-configuration connection or additional necessary analysis-method transfer established beyond already queued IaC methods. Excluded from bounded methods queue; not fully read. |
| [Task Packing: Efficient task scheduling in unbalanced parallel programs to maximize CPU utilization](https://www.sciencedirect.com/science/article/abs/pii/S0743731519305623) | excluded | Paper focuses within-application parallel-program scheduling/oversubscription; publisher abstract says job-level co-scheduling integration is outside scope. No concrete workflow job-configuration connection established. |
| [PAP: Performance Analysis Portal for HPC Applications](https://hpc.dmi.unibas.ch/wp-content/uploads/sites/87/2020/10/2020_thomas_jakobsche_ma_thesisfebruary2020.pdf) | partial | Available but incomplete prior-art follow-up, not an access failure; parent authorized retaining if no uniquely close evaluated checker identified in screening. |

## Ownership aliases

The resource lane transferred five walltime candidates to the parent. Their transferred entries remain in the lane log for continuity but are omitted from the aggregate corpus and all full-read totals.

- User Estimates Inaccuracy Study in HPC Scheduler — canonical [walltime-inaccuracy-study](papers/walltime-inaccuracy-study.md), current status **full_read**. Earlier alias access notes are historical, not its present availability.
- Correcting Job Walltime in a Resource-Constrained Environment — canonical [walltime-correction](papers/walltime-correction.md), current status **full_read**. Earlier alias access notes are historical, not its present availability.
- Machine Learning Predictions for Underestimation of Job Runtime on HPC System — canonical [walltime-underestimation-ml](papers/walltime-underestimation-ml.md), current status **full_read**. Earlier alias access notes are historical, not its present availability.
- The Impact of More Accurate Requested Runtimes on Production Job Scheduling Performance — canonical [walltime-impact](papers/walltime-impact.md), current status **full_read**. Earlier alias access notes are historical, not its present availability.
- On the User–Scheduler Dialogue: Studies of User-Provided Runtime Estimates and Utility Functions — canonical [walltime-user-dialogue](papers/walltime-user-dialogue.md), current status **full_read**. Earlier alias access notes are historical, not its present availability.
