# Critical research review and revision log

This is an internal adversarial self-review, **not** a review by an independent agent, venue reviewer, or domain expert. No independent agent delegation is available in this environment. Verdict: **reject as a top-tier systems paper in its present form**. The current artifact is an honest preliminary benchmark and feasibility study, not a substantiated production system. Publication quality depends on missing data and system work, not on more polished prose.

## Round 1 — fatal issues

1. **The main design is not evaluated in Aura.** Local Python indexes provide neither global identifiers nor distributed reference counts. There is no native integration, failure recovery, distributed transfer, or cluster study. All comparative conclusions must be restricted to the adapter. **Status: disclosed; still a publication blocker.**
2. **The original byte chart was a formula, not an observation.** A difference in Python references does not prove a network or storage reduction. **Revision:** added a distinct local Arrow IPC microbenchmark that actually writes and reads the intermediate and reports file sizes and equivalence. **Residual:** this is a cache-influenced local file, with a separately retained store, not a distributed or physical-I/O result.
3. **The paper could conflate a small local benchmark with an engine ranking.** The baseline programs do not share the same operator implementation; optimizer pushdown, runtime startup, task planning, partitioning and driver decoding differ substantially. **Revision:** abstract, methodology and results explicitly state these differences and report that DuckDB is fastest in these observations. **Residual:** performance comparisons cannot isolate system effects.
4. **Project goals are missing.** The SOW asks for resource elasticity, batch adaptation, heterogeneous execution and model workloads. None are implemented. **Revision:** mapped in paper and README, no completion or acceptance claim. **Residual:** complete algorithms and access to hardware/native Aura remain mandatory.
5. **Small synthetic media do not establish representativeness.** Sixty rows, one node, 3 repeats and a fixed run order are insufficient, with cache and startup effects. **Revision:** documented these limits and planned public datasets, randomized trials and confidence intervals. **Residual:** empirical validity is inadequate for submission.

## Round 2 — technical and reproducibility issues

6. **The eager comparator is not a faithful eager shuffle.** Python sorting rearranges references, not binary copies. **Revision:** separated the local IPC experiment and explicitly described both designs; neither is described as production shuffle. **Residual:** a fair native eager-versus-pointer shuffle requires real serialization and network instrumentation.
7. **Reported RSS excludes Ray workers and decoder subprocesses.** Cross-engine memory comparisons would be misleading. **Revision:** no aggregate memory claim or memory figure; driver RSS remains in CSV marked as such. **Residual:** collect process-tree and device memory on target infrastructure.
8. **Equivalence is incomplete.** Hashes cover IDs and encoded payloads; decoded byte counts alone are not semantic validation of model results. **Revision:** limitations state that no inference or result-level validation exists. **Residual:** compare decoded tensors, model outputs and tolerances on representative datasets.
9. **The draft is not actually compiled with ACM's package.** **Revision:** label PDF as ReportLab preview, provide acmart source and build instructions. **Residual:** compile the official current template, verify venue rules, bibliography, accessibility and author metadata before submission.
10. **The novelty claim is underdeveloped.** Late materialization and indirection predate this study; the existence or exclusivity of Aura's global pointer mechanism is not independently verified. **Revision:** qualify the Aura premise as reported and avoid exclusivity. **Residual:** obtain architectural evidence and position a tested distributed contribution against related work.

## Round 3 — go/no-go gate

Do not submit as a full paper until native Aura and at least three baselines have comparable end-to-end runs; required multimodal public datasets and meaningful model UDFs are evaluated; actor elasticity and adaptive batching are implemented and separately ablated; cluster-wide telemetry and reproducibility controls are captured; and a genuinely independent domain reviewer audits claims and methodology. Then rewrite around the strongest **measured** contribution, even if the measurements do not favor Aura. A conference submission within ten days may be feasible only if the native system, cluster, datasets, models and researchers are immediately available; acceptance cannot be promised.

## Requested inputs

- Exact conference, year, submission timezone, page limit, anonymization rules and deadline; author list and permission to disclose Aura internals.
- Aura 26.6 source or supported runtime/API, baseline commit and access instructions; eligible CPU/NPU/GPU cluster and resource prices.
- Dataset access and licenses; model checkpoints and inference semantics; reference Daft AI benchmark/version; measurement and acceptance definitions.
- Contacts for an actual independent reviewer and Huawei internal publication approval.
