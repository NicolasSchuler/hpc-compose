# Center guidance by conditional practice

The denominator is **17 completely read documents from 14 producers**, selected by the bounded [center method](centers/method.md). Documents have very different purposes and lengths. A cell shows whether the selected document supplies a warning or performance prescription for a [catalog family](catalog.md), not whether a center has that problem.

**W** = documented warning or prescription, linked to the passage record. **N** = none found in this completely read, selected document; the rest of the producer's website was not searched exhaustively. **S** would mean not searched/read; **U** would mean selected material unavailable. No S or U occurs in this completed document subset. A contextual explanation or safe exception alone does not generate W; those qualifications remain in the linked record. The table is an AI synthesis awaiting human coding/completeness review.

| Producer and selected document | Concurrency | Placement | Capacity/scaling | Time limits | Task grouping/load | Steps/lifecycle | Storage/staging | Environment | Effective options |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| NERSC: Best Practices | N | [W](centers/nersc.md#passage-records) | N | [W](centers/nersc.md#passage-records) | [W](centers/nersc.md#passage-records) | [W](centers/nersc.md#passage-records) | [W](centers/nersc.md#passage-records) | [W](centers/nersc.md#passage-records) | [W](centers/nersc.md#passage-records) |
| OSC: Thread Usage Best Practices | [W](centers/osc.md#passage-records) | N | N | N | N | N | N | N | N |
| Princeton: Scaling Analysis | [W](centers/princeton.md#passage-records) | N | [W](centers/princeton.md#passage-records) | N | N | N | N | N | N |
| Yale: Job Scheduling | N | N | [W](centers/yale.md#passage-records) | N | [W](centers/yale.md#passage-records) | [W](centers/yale.md#passage-records) | N | [W](centers/yale.md#passage-records) | [W](centers/yale.md#passage-records) |
| TACC: Stampede3 Job Management | N | N | N | N | N | [W](centers/tacc.md#passage-records) | N | N | N |
| OLCF: PyTorch on Frontier | N | [W](centers/olcf.md#passage-records) | N | N | N | N | [W](centers/olcf.md#passage-records) | [W](centers/olcf.md#passage-records) | N |
| ARCHER2: Running Jobs | [W](centers/archer2.md#passage-records) | [W](centers/archer2.md#passage-records) | [W](centers/archer2.md#passage-records) | [W](centers/archer2.md#passage-records) | [W](centers/archer2.md#passage-records) | [W](centers/archer2.md#passage-records) | [W](centers/archer2.md#passage-records) | [W](centers/archer2.md#passage-records) | [W](centers/archer2.md#passage-records) |
| JSC: JUSUF Processor Affinity | [W](centers/jsc.md#passage-records) | [W](centers/jsc.md#passage-records) | N | N | N | N | N | N | [W](centers/jsc.md#passage-records) |
| CSCS: Slurm | N | [W](centers/cscs.md#passage-records) | [W](centers/cscs.md#passage-records) | N | N | [W](centers/cscs.md#passage-records) | N | [W](centers/cscs.md#passage-records) | [W](centers/cscs.md#passage-records) |
| CSCS: Fair Usage of Shared Resources | N | N | N | N | [W](centers/cscs.md#passage-records) | N | N | [W](centers/cscs.md#passage-records) | N |
| LUMI: Batch jobs | N | N | [W](centers/lumi.md#passage-records) | N | N | [W](centers/lumi.md#passage-records) | [W](centers/lumi.md#passage-records) | N | [W](centers/lumi.md#passage-records) |
| LUMI: Partitions | N | N | [W](centers/lumi.md#passage-records) | N | N | N | N | N | N |
| SURF: Example job scripts | N | N | N | N | [W](centers/surf.md#passage-records) | [W](centers/surf.md#passage-records) | [W](centers/surf.md#passage-records) | N | N |
| DelftBlue: Submit Batch Jobs | [W](centers/delft.md#passage-records) | [W](centers/delft.md#passage-records) | [W](centers/delft.md#passage-records) | N | N | N | [W](centers/delft.md#passage-records) | [W](centers/delft.md#passage-records) | [W](centers/delft.md#passage-records) |
| Pawsey: Job Scheduling | [W](centers/pawsey.md#passage-records) | N | [W](centers/pawsey.md#passage-records) | [W](centers/pawsey.md#passage-records) | N | [W](centers/pawsey.md#passage-records) | N | [W](centers/pawsey.md#passage-records) | [W](centers/pawsey.md#passage-records) |
| Pawsey: Slurm 25.11.7 changes | N | N | N | N | N | N | N | N | [W](centers/pawsey.md#passage-records) |
| KAUST: Ibex policies | N | N | N | N | N | N | [W](centers/kaust.md#passage-records) | N | N |

## Interpretation and dependence

ARCHER2 explicitly adapts its Best Practices subsection from NERSC. Count two disseminating producers but only one known origin for the copied advice. Its separately documented local step/affinity semantics should not be collapsed into that copied block. CSCS, LUMI and Pawsey each contribute two documents but remain one producer each.

Concurrence does not establish a universal rule. ARCHER2 and JUSUF have different hint recommendations; SURF's allocation minimum and DelftBlue's memory-driven core requests are explicit qualifications to “unused cores are waste”; LUMI and KAUST give different temporary-storage conditions. N cells can contain these useful qualifications even without a warning/prescription. In particular, SURF's minimum allocation and TACC's benign idling/phase-size illustration are capacity context rather than evidence of an excessive request.

If tabulating dissemination, count each producer at most once per family and retain the 14-producer denominator; a document-level tabulation instead uses 17. Do not treat the matrix as 153 independent observations or use its frequency to rank performance severity. Unequal document selection, copied advice, uncertain currency and purposive geographic coverage prevent a representative estimate of center practice. No exhaustive number of distinct warnings is claimed: a single matrix cell can cover several source passages, and a single passage can map to more than one family.
