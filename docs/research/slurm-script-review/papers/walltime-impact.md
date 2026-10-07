# The Impact of More Accurate Requested Runtimes on Production Job Scheduling Performance

## Identity and relevance

- Su-Hui Chiang, Andrea Arpaci-Dusseau and Mary K. Vernon, JSSPP 2002, published pp. 103–127. DOI: [10.1007/3-540-36180-4_7](https://doi.org/10.1007/3-540-36180-4_7).
- Edition read: complete 24-page [author manuscript](https://pages.cs.wisc.edu/~vernon/papers/hpjs.02jsspp.pdf), retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/walltime/impact-2002.pdf`. The publisher pagination spans 25 pages; final-edition comparison has not been performed.
- Reader: parent Codex AI, walltime lane. **Direct:** evaluates consequences of more accurate user-requested batch-job durations, with explicit priority-policy and test-run assumptions.
- Family: NCSA Origin 2000 workload and scheduler studies by Chiang/Vernon; earlier characterization and policy papers reuse portions of the same system history.

## Full-reading receipt

- All 24 pages read sequentially from plain-flow extraction, lines 1–230, 231–570, 571–915, 916–1330, 1331–1770, 1771–2220 and 2221–end. Includes sections 1–6 and all fifteen references. No appendix or missing main-text pages.
- All eleven figures and four tables covered. Visual inspection of pages 5–6, 9–13, 15–16, 18–19 and 22–23 repaired fragmented table/plot extraction; Table 4's notation is readable in text.
- Specific observations: §2 includes data-setup time in occupied-resource runtime; §3 balances maximum wait against average/tail wait; §4 uses oracle-derived estimates capped at original requests; §5 includes test-run waiting and overhead but assumes the resulting estimate's accuracy.
- No artifact execution or trace retrieval performed. Human validation pending; full AI read and extraction only.

## Research question, design, and context

How much can better duration requests help batch schedulers, particularly those that use requested length in priority as well as backfilling? The study simulates ten monthly NCSA Origin 2000 traces from October 2000 through July 2001, displaying five representative months. The system has 960 processors and 336 GB memory across eight hosts and a ported Maui scheduler. Processor demand ranges from 78% to 102% of available processor time. Demand is requested processors multiplied by actual occupied runtime, not observed CPU utilization. The scheduler described permits one hour beyond a request before eviction.

Experiments vary reservation counts, fixed/dynamic reservations and priority functions, then replace requests with perfect runtime or `min(original request, 2 × actual runtime)`. Hybrid scenarios give approximately accurate requests to random subsets of jobs. Test-run simulations add a run of at most one hour or 10% of the original request, then assume a sufficiently accurate full-run request. They include the extra run and its waiting time. They do not demonstrate a predictor that achieves the assumed accuracy or users adopting it.

Outcomes are mean, 95th-percentile and maximum waiting time and average slowdown, including runtime/resource subgroups. The read edition does not provide a clear bounded-slowdown threshold, repeated random-assignment count, uncertainty intervals or a modern reproducible artifact package. Months share a system and user population and are not independent-site replications.

## Extracted evidence

**Synthesis use.** The historical traces and simulations support policy-dependent consequences of time requests while retaining defaults, safety margins and fairness tradeoffs. Oracle-derived accuracy and assumed test-run predictions make these conditional scheduling comparisons and evaluation lessons, not realized gains from a validated predictor or a portable shortening rule. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Defaults can produce coarse requests | §4, p. 13; §2, pp. 5–6, Fig. 1 | Many requests use defaults of 5, 50, 200 or 400 hours; requests and realized durations differ substantially | Old single-site traces; early termination may include failure | Observation and author explanation | Time requests; Effective submission semantics (valid resolution context) | Support; Qualification — historical request/default observations do not separate every early failure |
| Benefits depend on priority policy and load | §4.2–4.3, pp. 14–18, Figs. 6–8 | More accurate requests benefit short-job-favoring policies more than FCFS backfilling; improvements vary across months and metrics | Controlled simulated requests, not a deployable prediction intervention | Simulation | Time requests | Support; Qualification — simulated gains vary with policy and load under assumed improved accuracy |
| Safety margins need not remove every scheduling benefit | §4.1 and Fig. 7, pp. 14–17 | The assumed factor-two requests retain much of the perfect-information benefit in these configurations | No basis for recommending a universal factor-two margin | Simulation | Time requests | Qualification — conditional margin results do not establish a universally safe factor |
| Mean improvement does not imply every job benefits | §3 and Figs. 3–5; §4, Figs. 7–9 | Reservation/priority choices trade average and tail behavior against maximum waits; largest jobs can differ | Preserve runtime subgroups and fairness outcomes | Simulation | Time requests | Qualification — mean, tail and subgroup outcomes retain fairness tradeoffs |
| Test runs have a cost and an unverified accuracy premise | §5, pp. 19–23, Figs. 10–11 | Under assumed improved accuracy, selected test runs retain much scheduling benefit despite added work/waiting | User selection and prediction quality are assumed, not measured; some conditions regress | Simulation and stated assumptions | Time requests | Method; Qualification — simulated profiling costs and assumed accuracy do not validate a predictor |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Real monthly batch traces with explicit request inaccuracies | Relevant mechanism; not current Slurm prevalence |
| Measurement and comparison | Separates policies, loads, margins and overhead; accuracy is oracle-derived | Treat gains as conditional potential, not realized intervention effectiveness |
| Dependence and uncertainty | Single machine history; no reported seed/repetition uncertainty | Months/plot points are not independent populations |
| Transparency and reproducibility | Detailed definitions and plots; omitted results and incomplete artifact/metric details | Reproduction needs additional evidence |
| Context and transferability | Maui/Origin 2000 with particular priorities, reservations and eviction grace | Modern site policy and application behavior must be checked |

## Implication for the Slurm review

- Resource-time warnings need effective scheduler priorities, request defaults, workload history and failure/completion status. Measure queue time separately from execution efficiency and useful work.
- Qualifies, rather than cancels, the [backfilling dynamics paper](walltime-dynamics.md): the policies, inaccuracy models, loads and outcome distributions differ.
- This paper does not show a static checker identifying an unnecessarily long request, a validated runtime predictor, or a portable percentage improvement for shortening Slurm limits.
- Follow-up references: earlier NCSA workload characterization and production scheduling, Mu'alem/Feitelson backfilling, and historical application profiling. They are discovery leads until separately read.
- Included as direct evidence; optional final-edition comparison, artifact reproduction and human validation remain pending.
