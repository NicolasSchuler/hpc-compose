# Plans index

Working plans and design notes for maintainers. They record what was decided at
the time and are not user documentation, so check the code before relying on a
detail. For released behavior, read the [manual](../src/SUMMARY.md).

| Status | Meaning |
| --- | --- |
| `active` | Has open work, or is kept up to date. |
| `reference` | Design or background that still explains current choices. |
| `historical` | The work is done. Kept as a record. |

"Last updated" is the date of the file's last commit. Update it, and the status,
when you change a plan.

| Plan | Topic | Status | Last updated |
| --- | --- | --- | --- |
| [icpe2027-artifact-plan.md](icpe2027-artifact-plan.md) | ICPE 2027 tool artifact: track rules, dates, milestones, paper and video. **Current priority.** | `active` | 2026-12-16 |
| [benchmark-pilot-and-harness-plan.md](benchmark-pilot-and-harness-plan.md) | Pilot pre-check, benchmark campaign and analysis scripts in `scripts/benchmark/` | `active` | 2026-12-17 |
| [implementation-progress.md](implementation-progress.md) | Checklist of implementation stages. The release, campaign and paper stage is still open. | `active` | 2026-12-12 |
| [2026-07-feature-brainstorm.md](2026-07-feature-brainstorm.md) | Product backlog with stable IDs, evidence and next conditions. Summarized in [Feature status and backlog](../src/backlog.md). | `active` | 2026-12-19 |
| [icpe2027-consolidated-assessment.md](icpe2027-consolidated-assessment.md) | Decisions drawn from eight audits, and the reasons behind them | `reference` | 2026-12-12 |
| [icpe2027-ideas-and-improvements.md](icpe2027-ideas-and-improvements.md) | Idea log for features, architecture and evaluation | `reference` | 2026-12-12 |
| [ui-architecture-and-design-spec.md](ui-architecture-and-design-spec.md) | Visual design system, `watch` screen, menu bar and offline HTML report | `reference` | 2026-12-12 |
| [provenance-and-signing-design.md](provenance-and-signing-design.md) | Provenance, signing and container trust. Options 1 and 2 shipped; option 3 is deferred. | `reference` | 2026-12-16 |
| [gpu-server-slurm-setup.md](gpu-server-slurm-setup.md) | Setting up a single-node Slurm test server with Enroot/Pyxis and Apptainer | `reference` | 2026-12-16 |
| [verified-references.bib](verified-references.bib) | Checked bibliography for related work and GPU power measurement | `reference` | 2026-12-12 |
| [architecture-and-reliability.md](architecture-and-reliability.md) | Architecture review: 38 items passed local checks. Its live-cluster, GPU and GUI checks were left open. | `historical` | 2026-12-12 |
| [documentation-redesign.md](documentation-redesign.md) | First redesign of the README and manual | `historical` | 2026-12-13 |
| [documentation-usability.md](documentation-usability.md) | Follow-up that made the manual task-based, with its verification record | `historical` | 2026-12-13 |
