### Group A — Fault-Time Measurement Validity (Bound / Disclosure / Pipeline-Gated)

| Scenario | Tier | n | Naive (B/D/G) | Careful (B/D/G) | `hpc-compose` (B/D/G) |
| :--- | :--- | :---: | :---: | :---: | :---: |
| RTX 4090 30s undersampled (6-7 samples) | replay, real RTX 4090 | 11 | — / 0/11 / 0/11 | — / 0/11 / 0/11 | — / 11/11 / 11/11 |
| RTX 4090 30s load-transition blackout | replay, real RTX 4090 | 5 | 0/5 / 0/5 / 0/5 | 5/5 / 5/5 / 5/5 | 5/5 / 5/5 / 5/5 |
| RTX 4090 120s load-transition blackout | replay, real RTX 4090 | 5 | 0/5 / 0/5 / 0/5 | 5/5 / 5/5 / 5/5 | 5/5 / 5/5 / 5/5 |

### Portability — Backend Comparison (Pyxis − Apptainer)

| Scenario | Tier | n | Startup vs. Eval Delta |
| :--- | :--- | :---: | :--- |
| Pyxis vs. Apptainer (Pyxis - Apptainer) | replay, real RTX 4090 | 2x2 | model_load: +14.5 s (+2520 J); eval: -1.5 s (-140 J, -1.0%) |

### Audits — Provenance & Redaction Verification

| Verification Check | Result |
| :--- | :--- |
| 1-byte bundle tamper | rejected |
| Single-field spec drift (`slurm.time`) | detected |
| RO-Crate 1.1 (Process Run Crate 0.5) + SHA256SUMS | valid |
| Redaction canaries (in-policy / boundaries) | 15/15 caught; 2/2 documented boundaries verified |
