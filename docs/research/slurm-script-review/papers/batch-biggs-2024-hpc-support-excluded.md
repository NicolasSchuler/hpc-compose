# Outcomes of HPC User Support using a Science Gateway AI Assistant

## Identity and relevance

- Brandon Biggs and Kaylee Dalton, 2024; institutional manuscript `INL/CON-24-76939-Revision-0`, with a May 2024 report cover titled *Supplementing HPC Support with a Science Gateway AI Assistant*. The inner paper title is used above. Conference programme discovery connects it to CONVOHPC; publisher edition/DOI not verified.
- [Primary INL report](https://inldigitallibrary.inl.gov/sites/sti/sti/Sort_93465.pdf), retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/biggs-2024-hpc-support.pdf`.
- Reader/lane: review_batch_configuration, AI; followed Anvil reference 1.
- **Excluded after full reading:** evaluates a general HPC information chatbot without concrete job-configuration defect evidence, script analysis, generated-script evaluation or a transferable configuration-analysis method. Scheduling questions alone do not satisfy the protocol.
- Report covers and inner paper form one document, not two studies.

## Full-reading receipt

- All **15 PDF pages** read, comprising three report front-matter pages and twelve numbered paper pages. Consecutive untruncated ranges: **1–4, 5–7, 8–10, 11–13, 14–15**.
- Covered sections 1–6, acknowledgements, all 21 references and all nine figures. Rendered PDF pp.5–7 and 9–13 to inspect every figure, including axes, interface illustration and retrieval-category chart. No tables or appendices.
- Beyond-abstract observations: support-ticket ingestion initially produced unhelpful retrieval because of conversational/user-specific content (paper p.6); feedback is optional and lacks a response denominator (p.9); the topic chart classifies retrieved documents rather than verified user mistakes (p.10).
- Documentation corpus, chat transcripts and implementation code were not supplied with the paper; interface code was still being prepared for release. No experiment was reproduced.
- Main paper fully read, but **not included in the eligible full-read count**. Human validation: **pending; AI-produced record**.

## Research question, design, and context

An INL Open OnDemand deployment combines Vicuna 13B version 1.5, Qdrant retrieval over cleaned site documentation and FastChat APIs. The study follows voluntary use from 13 September 2023 to 31 January 2024. It reports 124 unique users and 1,493 exchanged messages, monthly adoption and affiliation, thumbs-up/down feedback and retrieved-document topics. This is an observational deployment, without a no-chatbot comparison, objective answer-correctness assessment or support-resolution experiment.

The institution's earlier support load motivates the work, but historical account/ticket plots are not a controlled counterfactual. Questions about waiting time, pip and PBS queues illustrate interest in site information. No actual resource-request values, submission scripts, command-error cases, execution failures or measured changes in resource use are analyzed. Model inference hardware is described only as fitting on one GPU; exact compute budget, embedding model and chunking/retrieval evaluation are not given. These reporting limits matter for chatbot replication, but scope mismatch is the exclusion reason.

## Extracted evidence

| Claim/practice | Locator, numbered paper pages | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind |
| --- | --- | --- | --- | --- |
| Observed chatbot uptake | §5, p.7; Figs.7–8, pp.8–9 | 124 users exchanged 1,493 messages over the study window. | Self-selected engagement, not demonstrated support benefit or resolved jobs. | Measurement |
| Optional feedback | §5, p.9 | Approximately two-thirds of submitted feedback was positive; some negative feedback concerned loops/connectivity. | Total rated responses and representative sampling are absent; not an answer-accuracy estimate. | Measurement/author attribution |
| Scheduling information is retrieved | Fig.9, p.10 | Scheduling comprises 13.1% of the displayed retrieved-document categories. | Retrieved documents are not independent questions, error counts or defective scripts. | Descriptive measurement |
| Support transcripts need curation | §3–4, pp.5–6 | Documentation was cleaned, and raw ticket conversations produced convoluted retrieval results. | No formal comparison or configuration-specific extraction method is evaluated. | Author observation |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Self-selected users of one gateway; no concrete configuration evidence. | Exclude from this review's domain count. |
| Measurement and comparison | Usage and optional preference feedback, without objective resolution/correctness measures. | No claim of fewer script errors or reduced support effort. |
| Dependence and uncertainty | Repeat messages/users and retrieved documents; no uncertainty analysis. | Counts cannot be interpreted as independent task outcomes. |
| Transparency and reproducibility | Architecture described; dataset and implementation not available with paper. | No independent reproduction from supplied material. |
| Context and transferability | One site's nuclear-energy users and curated documentation. | Generic helpdesk relevance does not establish a Slurm detector connection. |

## Implication for the Slurm review

- No supported catalog entry or detector result extracted. The paper supplies background about information needs only.
- Does not establish generated-script validity, resource-configuration quality, failure reduction or measured support savings.
- Information requirement: not applicable to a retained configuration claim.
- Preserve that document-retrieval categories and likes are distinct from execution outcomes.
- Follow-up candidates: Kousha et al. *SAI: AI-enabled Speech Assistant Interface for Science Gateways in HPC* (2023) and *Hey CAI—Conversational AI Enabled User Interface for HPC Tools* (2022), which the authors distinguish as focusing on workload submission/profiling. Eligibility remains unverified.
- Final decision: **exclude**, with complete reading retained for audit. Do not broaden the corpus to count this paper merely because it was read.
