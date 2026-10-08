# Proposed mining rule list (gate H-M1, draft 2026-10-07)

Ranked selection from `rule-candidates.json` (178 eligible T1/T2 in-scope entries) after detection waves 1 and 2, the safe-check batch and the shell analyzer (2026-10-08). `Scan` marks rules that `hpc-compose scan` detects in plain scripts (35 of 38). Order: (1) five or more source families and covered by a baseline linter; (2) five or more families, by family count, up to 36 rules; (3) top-up to two rules per element. `S13` is the coverage class before the waves, `Now` after them (P prevented, L detected, S feasible spec check, R raw-script only). Rows marked *driver* are visible only in a submission driver script (protocol §2, criterion 4).

| Rank | Entry | Name | Element | Tier | Families | Baseline | S13 | Now | Scan | Selection |
| ---: | --- | --- | --- | --- | ---: | --- | --- | --- | --- | --- |
| 1 | AP-D35 | Multiple tasks or nodes for a non-MPI program | D | T2 | 28 | yes | S | L | yes | evidence+baseline |
| 2 | AP-D27 | Thread or worker count not tied to --cpus-per-task | D | T2 | 23 | yes | L | L | yes | evidence+baseline |
| 3 | AP-B01 | No explicit memory request (site default applies), or a memory option where the site's convention forbids it | B | T1 | 20 | yes | S | S | yes | evidence+baseline |
| 4 | AP-C12 | Long run without checkpoint/restart | C | T1 | 19 | yes | S | L | yes | evidence+baseline |
| 5 | AP-B15 | Whole node or --exclusive for a job that needs only part of a node | B | T2 | 16 | yes | S | L | yes | evidence+baseline |
| 6 | AP-D01 | Multi-task or multi-node allocation whose parallel work is started without srun or an MPI launcher | D | T2 | 15 | yes | S | L | yes | evidence+baseline |
| 7 | AP-H01 | Required modules or environment not set up inside the job script | H | T2 | 15 | yes | R | R | yes | evidence+baseline |
| 8 | AP-A10 | Core resource directives omitted so that silent site defaults apply | A | T1 | 14 | yes | S | S | yes | evidence+baseline |
| 9 | AP-C03 | No --time in the script, relying on the partition default time limit | C | T1 | 13 | yes | S | L | yes | evidence+baseline |
| 10 | AP-B03 | GPU work without an explicit GPU request, or a GPU request without a count | B | T1 | 12 | yes | S | L | yes | evidence+baseline |
| 11 | AP-D28 | Threaded (OpenMP) program run without OMP_NUM_THREADS set in the job script | D | T2 | 12 | yes | S | P | yes | evidence+baseline |
| 12 | AP-F08 | No pre-timeout warning signal or handler before the time limit | F | T2 | 12 | yes | S | L | yes | evidence+baseline |
| 13 | AP-A05 | Option value in a form Slurm rejects or misreads | A | T1 | 8 | yes | L | L | yes | evidence+baseline |
| 14 | AP-D09 | MPI rank count hard-coded on the launch line instead of taken from the Slurm task count | D | T2 | 8 | yes | L | L | yes | evidence+baseline |
| 15 | AP-D11 | Task layout without an explicit per-node task count | D | T1 | 7 | yes | S | L | yes | evidence+baseline |
| 16 | AP-E18 | Multi-rank GPU job without per-rank GPU assignment | E | T2 | 6 | yes | S | L | yes | evidence+baseline |
| 17 | AP-A03 | Missing, malformed or unsuitable interpreter (shebang) line | A | T1 | 5 | yes | P | P | yes | evidence+baseline |
| 18 | AP-G06 | Large job array without a limit on concurrently running tasks | G | T1 | 5 | yes | S | L | yes | evidence+baseline |
| 19 | AP-G08 | Array job output and error file names without the array task index | G | T1 | 5 | yes | S | L | yes | evidence+baseline |
| 20 | AP-H37 | Docker containers run directly in batch jobs | H | T1 | 5 | yes | R | L | yes | evidence+baseline |
| 21 | AP-A01 | #SBATCH directive after the first executable command | A | T1 | 18 |  | P | P | yes | evidence |
| 22 | AP-D30 | More threads or processes than allocated cores | D | T2 | 18 |  | L | L |  | evidence |
| 23 | AP-D22 | Concurrent srun steps without per-step CPU and task limits | D | T2 | 14 |  | L | L | yes | evidence |
| 24 | AP-G01 | Many similar jobs submitted one by one instead of as a job array (*driver*) | G | T2 | 14 |  | S | S | yes | evidence |
| 25 | AP-A04 | Shell variables, script arguments or command substitution inside #SBATCH lines | A | T1 | 13 |  | S | L | yes | evidence |
| 26 | AP-G02 | Hundreds to thousands of jobs submitted in a burst (*driver*) | G | T2 | 12 |  | L | L | yes | evidence |
| 27 | AP-G19 | Polling Slurm commands in a tight loop (*driver*) | G | T2 | 12 |  | R | L | yes | evidence |
| 28 | AP-E10 | OpenMP threads left unpinned within the task's CPU set | E | T2 | 11 |  | S | L | yes | evidence |
| 29 | AP-G40 | One short job step or launcher call per work item inside an allocation (*driver*) | G | T2 | 11 |  | R | L | yes | evidence |
| 30 | AP-F01 | Backgrounded steps or child processes without a final `wait` | F | T1 | 10 |  | R | L | yes | evidence |
| 31 | AP-J02 | Job script submitted without a pre-submission check (shell syntax, setup or site policy) | J | T1 | 10 |  | L | L |  | evidence |
| 32 | AP-D02 | Commands run directly in the batch script instead of as srun job steps | D | T1 | 9 |  | R | R | yes | evidence |
| 33 | AP-J23 | Relying on live job output while stdout is block-buffered | J | T1 | 9 |  | S | P | yes | evidence |
| 34 | AP-A36 | Files read by a queued job edited after submission | A | T2 | 8 |  | S | L |  | evidence |
| 35 | AP-D25 | Concurrent steps or sub-launches without node count or placement | D | T2 | 8 |  | L | L | yes | evidence |
| 36 | AP-D29 | Threaded tasks without --cpus-per-task covering their threads | D | T2 | 8 |  | S | L | yes | evidence |
| 37 | AP-I05 | Framework, tool and container caches left at default home or shared locations | I | T2 | 3 | yes | S | L | yes | element balance |
| 38 | AP-I33 | Concurrent jobs, tasks, ranks or background processes writing to the same file path | I | T2 | 7 |  | S | L | yes | element balance |
