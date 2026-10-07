# KAUST Ibex policies

## Source and full reading

- Source: [Ibex policies](https://docs.hpc.kaust.edu.sa/policy/ibex.html), retrieved/read 2026-10-03. Official KAUST HPC documentation.
- Discovery: `KAUST Ibex Slurm best practices jobs`. Linked quickstart, training and broader storage guides remain unread.
- Source stem: `/private/tmp/icpe-slr-corpus/centers/kaust-ibex` (`.html`, `.txt`, `.structure.json`). Parent Codex AI read all 36 lines (638 words), including resource-limit table and storage notes. No substantive images or expandable content.
- Status: full read; include for storage and policy context. Human eligibility, completeness and claim checks pending.

## Passage records

**Synthesis use.** Storage performance and lifetime advice; administrative resource limits remain background outside performance-defect counts.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Parallel I/O on home storage; Filesystem | Home NFS is unsuitable for demanding job I/O and can affect others | Use the designated HPC user filesystem | Need filesystem identity and I/O workload | Ibex policies | Storage and staging | Advice |
| Temporary storage lifetime; Filesystem | Local temporary storage offers a scratch option but is removed after the job | Stage durable output before completion | Performance and data lifetime must be considered together | Ibex policies | Storage and staging | Advice |
| Account-dependent limits; policies table | Resource limits depend on allocation affiliation | Administrative eligibility differs from resource efficiency | Keep these limits outside performance-defect counts | Ibex policies | Not assigned | Background: administrative eligibility, outside performance-defect coding |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Official operator policy | Establishes local rules |
| Context and currency | Ibex paths and limits explicit, mutable | Recheck before implementation |
| Basis of assertions | Policy and storage explanation | No measured effect |
| Completeness | Clear lifetime condition; no workload detail | Insufficient for a numeric slowdown rule |
| Dependence and interests | One center's operational advice | Not an independent benchmark |
| Empirical credibility | No experiment or sample | No prevalence/savings claim |

Include as guidance. LUMI's RAM-backed temporary storage and Ibex's local scratch advice must not be flattened into a universal recommendation about `/tmp`.
