# White-literature search: string development log

Database: OpenAlex `/works`, filter `title_and_abstract.search` (Boolean; quoted phrases are stemmed, so singular and plural match). Facet definitions are in [`strings.sh`](strings.sh). Raw results are in `raw/`, and per-run metadata is in [`log.jsonl`](log.jsonl). arXiv, DBLP, Crossref and Semantic Scholar were unreachable from the execution sandbox on 2026-10-06. The search therefore uses OpenAlex alone as the representative database (Mourão et al. 2020). OpenAlex indexes arXiv.

## Quasi-gold standard (QGS)

QGS construction follows Zhang, Ali Babar & Tell (2011) and the "existing review on the same topic" option from Kitchenham et al.

- **QGS-run1.** 42 run-1 papers, found in run 1 through web search, citation chasing and Zotero, so independently of this string. They were split by title and abstract, before any string was run, into **core** (21: the paper is about job-script, submission or request practice itself) and **extended** (21: consequence or mechanism evidence). 36 of the 42 resolve in OpenAlex. The 6 that don't are CUG papers, a thesis and recent preprints; they show where OpenAlex coverage ends and are excluded from the sensitivity denominators. See [`qgs-candidates.jsonl`](qgs-candidates.jsonl) and [`qgs-run1.jsonl`](qgs-run1.jsonl).
- **QGS-venue.** A venue scan screens all OpenAlex-indexed works from PEARC (467), the SC conference source (339) and Supercomputing Frontiers and Innovations (400) with the S1 criteria. OpenAlex indexes PEARC only partially. JSSPP, CUG and the SC workshops have no usable OpenAlex venue identity, which limits the venue scan.

Target: quasi-sensitivity ≥ 80% on QGS-core. Extended QGS items are expected to enter through snowballing and are reported separately.

## Iterations

| Version | String | Reported hits | QGS-core | QGS-extended | Decision |
| --- | --- | ---: | ---: | ---: | --- |
| v0-abc | A ∧ B ∧ C (protocol draft) | 378 | 4/18 | 3/18 | Rejected: facet B (problem terms) excludes most relevant papers, whose abstracts describe tools or studies without problem vocabulary |
| v0-ab | A ∧ B | 841 | 6/18 | 4/18 | Rejected for the same reason |
| v1 | A ∧ C | 2,808 (count only) | — | — | Facet C also drops older walltime papers with no HPC terms in their title or abstract |
| v1b | A1 ∧ C1 (broad usage terms) | 13,948 (count only) | — | — | Rejected: generic utilization and placement terms flood the results |
| v3 | AS3 ∨ (AG3 ∧ C1) | 4,800 | 16/23 (70%) | 11/25 | Specific terms (Slurm and script vocabulary) stand alone; generic job and request phrases require the HPC/batch context. The first fetch hit the anonymous OpenAlex credit limit; it was re-run with an API key. Three venue-scan core papers (practice guidelines, job bundling) are missed |
| v4 | Q3 ∨ (AP4 ∧ C2) | 6,563 (count only) | — | — | Practice and guideline vocabulary without a job anchor adds about 2,000 generic "best practices in HPC software" records. Rejected |
| **v5 (final)** | **AS3 ∨ (AG3 ∧ C1) ∨ (AP5 ∧ C2)** | **4,997** | **19/23 (83%)** | **12/25 (48%)** | Practice/guideline terms count only when tied to *job(s)/workload(s)*, plus bundling and array terms, in a strict HPC context C2. Meets the ≥80% target. **Frozen 2026-10-06** |

**Remaining core misses (v5).** Townsend-Nicholson 2020, Cori user preparation 2017, TACC Stats 2014 and TACC system-wide monitoring 2016 describe script problems only in their body text (see the diagnosis below). They are expected via snowballing. If snowballing doesn't find them, the run-1 supplementary route records them. Extended QGS items (utilization and placement evidence) are deliberately left to snowballing: covering them in the string would need generic utilization terms (v1b: 13,948 hits).

Facet-level diagnosis of the v0 misses (title and abstract, local regex): 12 of the 14 missed core papers lacked any facet-B term, 5 lacked facet C, and 4 contained no facet-A term at all (Townsend-Nicholson 2020, Cori user preparation, TACC Stats 2014, TACC system-wide monitoring). Those four describe job-script problems only in their body text, so no title/abstract string recovers them without very broad terms. They are expected to enter through snowballing or the run-1 supplementary route.

Per-term counts (2026-10-06): `slurm` 2,396; `"job submission"` 1,361; `"wall time"` 1,297 (a measurement term, dropped); `"resource request"` 1,277; `"batch job"` 1,226; `"job efficiency"` 561; `"user estimates"` 524; `"job failure"` 441; `"batch script"` 232; `"job script"` 225; `"job runtime"` 229; `"submission script"` 213; `sbatch` 198; `walltime` 173; `"failed jobs"` 153; `"runtime estimate"` 135; `"user runtime"` 73; `srun` 58; `"job memory"` 45; `"requested runtime"` 20; `jobscript` 16; `"requested walltime"` 4.
