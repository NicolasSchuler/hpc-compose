# `scan` development trial (2026-10-08)

Purpose: measure how often `scan` cannot decide, and find false positives, on real scripts before the H-M1 cut. This is a development sample, not evaluation data. Its 100 repositories are listed in `dev-trial-repositories.json` and are excluded from the evaluation corpus.

## Sample

- Collected with `scripts/repository_mining.py` (read-only, bounded) into `target/repository-mining/dev-trial` (query `SBATCH in:file`, 40 repositories) and `dev-trial-2` (`SBATCH` with extensions `sh`, `slurm`, `sbatch`, `job`; 60 repositories).
- Scanned with `tools/scan_trial.py`: shell scripts only (shell shebang, or a shell-like extension with `#SBATCH` lines), one scan per unique content, `--kind auto`.
- dev-trial-2: 157 unique scripts, 118 batch scripts from 55 repositories and 39 driver scripts from 21. dev-trial: 7 batch scripts and 12 drivers (mostly CI and template files, so it was too small to count).
- Per-finding output stays in `target/` and is not committed.

## Changes driven by the first run

The first run left 72 of 157 scripts with some undetermined outcome. Manual review of the findings showed these causes and fixes:

| Cause | Fix |
| --- | --- |
| `source activate`, `source venv/bin/activate` and `eval "$(conda shell.bash hook)"` counted as unread code | Treated as transparent: they only activate an environment. |
| Option values of launchers (`srun -n 4 prog`) read as the program | `program_of` skips options and their separate values. |
| AP-D35, AP-E18, AP-C12, AP-G05 and AP-D28 claim something about the launched program (no rank handling, no GPU selection, no checkpoint, no thread count), but for `python train.py` that code is not read | New opacity `Program`: these outcomes are undetermined for interpreter programs. AP-D28 also fires only for compiled programs (`./x`, `bin/`, `build/`, `.x`, `.exe`). |
| AP-E18 anchored on a helper step (`srun hostname`) | Helper steps are skipped. |
| AP-D02 on `python --version` and `python -c "import torch; ..."` probes | Version queries and inline one-liners are skipped. |
| AP-F01 on helper processes started before the main foreground work | Exempt when foreground launch work follows. |
| A driver that writes a batch script through a heredoc read as a batch script (AP-G23) | Auto kind needs a directive that sbatch reads (before the first command). |
| AP-H04 (conda without initialization) after `module load anaconda3`: many sites' conda modules initialize conda | New opacity `Module` (conda, mamba, miniforge modules) makes AP-H04 undetermined. |

**Undetermined semantics.** Unread code can supply the missing mitigation, or bring in the problem itself (a sourced file can `set +e`). So when a rule's listed kind of unread code is present, its outcome is undetermined whether or not it fired. AP-F01 lists only `eval`: a backgrounded command held in a variable cannot be the missing `wait`.

## Result after the fixes (dev-trial-2, 118 batch scripts)

- 7.2% of the rule × script outcomes are undetermined (89 rules checked per batch script).
- 21 of 118 scripts (18%) source a file that is not an environment activation. These scripts make all `Sourced` rules undetermined.
- The program-claim rules are mostly undetermined on this Python-heavy sample: AP-C12, AP-E18 and AP-G05 at 61%, AP-D28 at 58%, AP-D35 at 51%. Mining rates for them will rest on the non-interpreted subset.

Highest detection counts (detected / undetermined / not detected):

| Rule | Det. | Und. | Not det. | Note |
| --- | --- | --- | --- | --- |
| AP-J06 | 50 | 21 | 47 | Unchecked `cd` (25) and `source` (23) without `set -e`; sampled hits correct. |
| AP-B01 | 47 | 0 | 71 | No memory request. |
| AP-J23 | 38 | 28 | 52 | Python without unbuffered output. |
| AP-D02 | 32 | 32 | 54 | Program runs in the batch shell (mostly `python`). |
| AP-H13 | 21 | 0 | 97 | Unversioned `module load`. |
| AP-C12 | 18 | 72 | 28 | Long job without checkpoint (all non-interpreted). |
| AP-C03 | 15 | 0 | 103 | No time limit. |
| AP-H12 | 14 | 0 | 104 | Unpinned installs in the job. |
| AP-H15 | 12 | 0 | 106 | |
| AP-D01 | 8 | 32 | 78 | Several tasks, program without launcher. |
| AP-H04 | 6 | 48 | 64 | After the `Module` fix. |

Drivers (39): AP-G01, AP-G02 and AP-G12 at 3 each; AP-J07 1 (6 undetermined).

## Changes after the Codex review (2026-10-08)

A review of the uncommitted work (Codex, gpt-6-astra) led to further analyzer fixes, rerun above: `set -e` is tracked in order (`set +e` turns it off; a function's `set -e` does not count), `set -u` no longer counts as a guard for `rm -r $VAR` (an empty value still deletes the parent), `case` arms and inline `bash -c '...'` scripts are read, a single-quoted or escaped `$` is not a variable, attached option values (`srun -n8`) and `--` are parsed, and a non-ASCII comment no longer stops the scan. `tools/scan_trial.py` now selects by the repository file name and the `roles` list (no change on these samples).

## Open points for H-M1

- The sample is small and opportunistic (GitHub code search ranking), so these numbers do not estimate prevalence. They only show which rules are decidable.
- Precision was checked informally on sampled hits. The evaluation needs the planned blind labeling (mining-protocol §6).
