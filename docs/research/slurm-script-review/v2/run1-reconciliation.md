# Run-1 reconciliation (S5)

Generated from `synthesis/run1-reconciliation.json` on 2026-10-06. For each run-1 inventory record, the table gives the protocol-v2 outcome and its basis:

- **S4:** an Opus deep read.
- **S3:** a full re-read by Sonnet under the v2 prompt.
- **S5a:** a prediction from the run-1 record only. These records were not re-read.
- **Protocol rule:** E7, transfer method moved to related work.

## Summary

| Run-1 class | v2 A | v2 B | v2 C | v2 X | Other |
| --- | ---: | ---: | ---: | ---: | --- |
| Direct | 13 | 22 | 10 | 3 |  |
| Supporting HPC evidence | 1 | 21 | 36 | 3 |  |
| Transferable analysis method | 0 | 0 | 0 | 0 | 32 → related work (E7) |
| Excluded | 0 | 0 | 0 | 0 | 5 kept excluded |

Only **57 of the 141 run-1 eligible full reads (40%) remain primary evidence (tier A/B) under v2.** Run 1's "Direct" class holds up best: 35 of 48 papers (73%) stay A/B. "Supporting HPC evidence" mostly falls to context (C), with 22 of 61 (36%) staying A/B. Every "Transferable analysis method" paper moves to the related-work set. This confirms the run-1 problem recorded in protocol v2, §1: the primary-study count was inflated by papers with no job-script practice content.

## Run-1 "Direct" papers that v2 demotes to C or X

| ID | v2 outcome | Basis | Title |
| --- | --- | --- | --- |
| batch-cruz-2024-containers-first | C predicted (not re-read) | S5a pre-class | Containers-first user environments on HPE Cray EX |
| batch-biddiscombe-2025-user-environments | C predicted (not re-read) | S5a pre-class | Modern Software Deployment on a Multi-Tenant Cray-EX System |
| batch-fulton-2023-containers-everywhere | C predicted (not re-read) | S5a pre-class | Containers Everywhere: Towards a Fully Containerized HPC Platform |
| batch-yoo-2003-slurm | C predicted (not re-read) | S5a pre-class | SLURM: Simple Linux Utility for Resource Management |
| batch-jette-2023-slurm-architecture | C predicted (not re-read) | S5a pre-class | Architecture of the Slurm Workload Manager |
| batch-shao-2022-job-script-generator | C (include I1) | S3 Sonnet full re-read | NERSC Job Script Generator |
| batch-benedicic-2019-sarus | C (include I1) | S3 Sonnet full re-read | Sarus: Highly Scalable Docker Containers for HPC Systems |
| batch-jakobsche-2020-pap | X (exclude E2) | S3 Sonnet full re-read | PAP: Performance Analysis Portal for HPC Applications |
| batch-telatin-2026-nbi-slurm | C (include I1) | S3 Sonnet full re-read | NBI-Slurm: Simplified submission of Slurm jobs with energy saving mode |
| placement-hemelb-variability | C predicted (not re-read) | S5a pre-class | Exascale potholes for HPC: Execution performance and variability analysis of the flagship  |
| resources-memory-prediction | C (include I1) | S3 Sonnet full re-read | Helping HPC Users Specify Job Memory Requirements via Machine Learning |
| walltime-predictions | X predicted (not re-read) | S5a pre-class | Backfilling Using System-Generated Predictions Rather Than User Runtime Estimates |
| workflows-insitu-workflows | X (exclude E2) | S3 Sonnet full re-read | Accelerating Scientific Workflows on HPC Platforms with In Situ Processing |

## Run-1 "Supporting" papers that v2 promotes to A

| ID | v2 outcome | Basis | Title |
| --- | --- | --- | --- |
| workflows-pegasus-clustering | A (include I1) | S4 Opus | Workflow Task Clustering for Best Effort Systems with Pegasus |

## Corrections found later

- **`workflows-mpi-jm`** was predicted C without a re-read. The snowball record W2912160038 is the same publication (same DOI). Its full S3 read plus S4 deep read classifies it as **tier A**. This shows the limit of the S5a prediction for papers that were not re-read.

## Caveats

- The C and X outcomes marked *predicted (not re-read)* rest on the run-1 record alone (protocol amendment, 2026-10-06). They are not full-text decisions.
- Agreement between run 1 and v2 is AI–AI: two different pipelines and models (Codex readers and Sonnet/Opus). It shows how stable the classifications are under the sharper v2 criteria. It is not human-validated accuracy.
