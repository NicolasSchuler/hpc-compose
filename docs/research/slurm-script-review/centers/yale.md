# Yale Center for Research Computing Run Jobs with Slurm

## Source and full reading

- Source: [Run Jobs with Slurm](https://docs.ycrc.yale.edu/clusters-at-yale/job-scheduling/), retrieved/read 2026-10-03. Displayed last update: 2026-09-30. Official YCRC guidance; partition-specific defaults apply.
- Discovery query: `site:docs.ycrc.yale.edu job efficiency Slurm`. The main job page is the selected boundary; linked resource requests, jobstats and arrays pages remain unread.
- Source files: `/private/tmp/icpe-slr-corpus/centers/yale-jobs.html`, `.txt`, `.structure.json`.
- Parent Codex AI read all 128 extracted article lines (1,254 words), including the complete options table, scripts, directive warnings and final launch-time section. The only article `img` is a width spacer without a source, confirmed in HTML; substantive figures/expanders were absent.
- Status: full read, include. Human eligibility, claim verification and full-source completeness checking: pending.

## Passage records

**Synthesis use.** Operational warnings about execution location, request sizing, submissions, allocation release and ignored directives, plus a qualified prior-tool comparison.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Heavy login-node computation; opening citizenship advice | Heavy work disrupts other users; operator prescription | Distinguish lightweight setup/testing from production work | Execution location and workload scale are needed | Job Scheduling | Preparation and runtime environment (preparation location and repetition) | Advice |
| Requested versus used resources; opening advice | Match requests to measured use; operator prescription | Defaults differ among partitions; missing flags may intentionally use defaults | Requires runtime/accounting evidence | Job Scheduling | Capacity and scaling; Effective submission semantics (valid resolution context) | Advice: Capacity and scaling; Qualification: Effective submission semantics (valid resolution context) |
| Repeated submissions; opening and Batch Jobs | Use arrays for many similar jobs; submission limits enforced | Suitability depends on workload/task similarity | No universal safe submission rate is supplied | Job Scheduling | Task granularity and scheduler load | Advice; Qualification |
| Stranded interactive allocations; Interactive Jobs | Stop interactive jobs when no longer needed, including with tmux | Persistent sessions may be intentional | Runtime state and user intent are needed | Job Scheduling | Steps and lifecycle | Advice; Qualification |
| Ignored resource directives; Batch Jobs / No Space After SBATCH | Directives after commands, or with a space between `#` and `SBATCH`, are ignored; syntax explanation | Command-line options override script options; defaults still apply | Script syntax is observable, resulting allocation needs submission context | Job Scheduling | Effective submission semantics (interpretation fault); Effective submission semantics (valid resolution context) | Advice: Effective submission semantics (interpretation fault); Qualification: Effective submission semantics (valid resolution context) |
| Queue-time estimation; Estimating Job Launch Time | `sbatch --test-only` gives an estimated start for a resource request | This page presents estimation, not performance validation | It cannot certify efficient application execution | Job Scheduling | Time requests | Method; Qualification |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Supported official operational guide | Evidence of YCRC practice |
| Context and currency | Recent displayed update; defaults explicitly vary by cluster | Retain partition and date context |
| Basis of assertions | Mechanisms, examples and policy | No measured slowdown or prevalence |
| Completeness | Directive precedence/defaults and tmux tradeoff stated | Avoid treating every omission as a failure |
| Dependence and interests | References Slurm manuals; origin of advice not traced | Not independent empirical support |
| Empirical credibility | Not applicable to controlled estimates | Later detector must test effective requests |

Include as conditional advice. Scheduling/start-time validation and application-efficiency validation are separate tasks. The final study should preserve this distinction when comparing existing tools.
