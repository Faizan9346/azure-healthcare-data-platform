# 5-minute walkthrough (say only what is true)
1. **Problem**: eight related clinical tables arrive as files; they need preserving, validating, and reshaping for reporting.
2. **Bronze**: verbatim strings + lineage, files tracked in a control table -> reruns skip them. *"I built this and ran it locally; the ADF landing copy is a template I haven't deployed."*
3. **Silver**: show `CFG` in `silver.py`; explain `try_*` parsing, reason codes, in-batch duplicate vs superseded, FK checks against Silver parents (hence the load order).
4. **Demo of defects**: `tools/make_batch2.py` -> `report_rejects_by_reason.csv`.
5. **Idempotence**: `rerun` -> 0 inserts/updates; batch 2 -> 1 update, 22 inserts (MERGE with newer-row predicate).
6. **Trust**: `reconcile.py` re-derives counts without Spark; 63 checks.
7. **Story of the medication-key bug** (docs/decisions.md) - shows profiling real data matters.
8. **What I'd do next**: deploy ADF + Databricks, run the native-Delta path, incremental Gold, GitHub Actions, Azure SQL layer.
Likely Qs map to plan section 10: HNS vs Blob, linked service/dataset/pipeline, watermark design, MERGE, schema drift, managed identity.
