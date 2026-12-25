| Arm | p99 Δ (%) (95% CI) | Steady Err (%) | Bursty Err (%) | Step RPCs |
| :--- | :---: | :---: | :---: | :---: |
| `off` | +0.0 ± 0.0 | — | — | 4 ± 0 |
| `manual_loop` | -0.0 ± 0.6 | +0.9 ± 0.3 | +0.6 ± 1.0 | 4 ± 0 |
| `30s` | -0.0 ± 0.4 | -6.4 ± 0.7† | -30.8 ± 6.9† | 18 ± 0 |
| `5s` | +0.1 ± 0.6 | +1.4 ± 3.2 | +3.4 ± 5.1‡ | 74 ± 0 |
| `1s` | +0.0 ± 0.5 | +1.3 ± 1.3 | +1.0 ± 2.4 | 321 ± 1 |

Notes: † Flagged undersampled (<=10 samples; energy comparison blocked by hpc-compose). ‡ Flagged rapid-swing bursty aliasing warning (>=6 reversals, rate >=35%, interval >1s); recommend 1s.
