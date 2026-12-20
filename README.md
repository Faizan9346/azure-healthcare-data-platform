# Healthcare Data Integration Platform (Azure-targeted lakehouse, built & tested locally)

A batch lakehouse over **synthetic** healthcare data (Synthea): incremental Bronze ingestion, a validated and
deduplicated Silver layer with a quarantine, Gold dimensions/facts/KPIs, SQL reports, and an automated test +
reconciliation suite. Transformations are PySpark; tables are Delta Lake.

> **Honest status.** The data pipeline below was built and run end to end **locally** (PySpark 4 + Delta tables via
> delta-rs). The Azure pieces - ADLS Gen2, Data Factory, Databricks - are provided as **templates that have not been
> deployed or run** (no Azure subscription access during the build). See [Verification status](#verification-status).
> All data is synthetic; nothing here is production or real-patient data.

![architecture](docs/architecture.png)

## Verification status

| Area | Status | Evidence |
|---|---|---|
| Synthea data generation (Java, 105 + 22 patients) | Done, run | `docs/data_dictionary.md`, row counts below |
| Bronze incremental ingestion with file-arrival watermark | **Built, tested locally** | `docs/test_evidence/ingestion_watermarks.csv`, rerun skipped all 8 entities |
| Silver: typing, trimming, dedupe, validation, quarantine, MERGE | **Built, tested locally** | `report_rejects_by_reason.csv`, 8 pytest tests |
| Gold dims/facts/KPIs (Delta) | **Built, tested locally** | `reconciliation.csv` (63/63 checks pass) |
| 7 SQL reports (Spark SQL) | **Run locally** | `docs/test_evidence/report_*.csv` |
| Idempotent rerun / MERGE update | **Demonstrated** | rerun: 0 inserted, 0 updated; batch 2: 1 update, 22 inserts |
| ADLS Gen2 storage, private filesystem, RBAC | **Not done** | needs your subscription |
| Azure Data Factory pipeline | **Template only, untested** | `adf/` |
| Azure Databricks notebooks + OAuth to ADLS | **Template only, untested** | `databricks/` (same `src/` code) |
| Native Spark-Delta code path (`delta_io.py` Databricks branch) | **Untested** | local runs use delta-rs |
| Azure SQL serving layer, Power BI | Not built (optional in plan) | - |
| CI/CD, IaC, streaming, CDC, SCD2 | Out of scope | - |

## Results (local run, synthetic data)

Two landing batches: Synthea run A (105 patients) then run B (22 patients + injected defects, see `tools/make_batch2.py`).

| Entity | Source rows | Silver rows | Rejected | Superseded |
|---|---:|---:|---:|---:|
| patients | 132 | 127 | 4 | 1 |
| encounters | 6,553 | 6,550 | 3 | 0 |
| observations | 61,462 | 61,446 | 16 | 0 |
| conditions / medications / procedures | 3,769 / 3,614 / 16,901 | same | 0 | 0 |
| organizations / providers | 324 / 324 | 277 / 324 | 0 | 47 / 0 |

Reject reasons (`report_rejects_by_reason.csv`): 15 observation rows rejected as exact in-batch duplicates (all 15 occur
in the raw Synthea output itself, not injected), 1 observation with an unknown encounter, 4 patient rejects (1 duplicate +
3 rule violations) and 3 encounter rejects. Every defect injected by `tools/make_batch2.py` was caught with the expected
reason code. `reconciliation.csv`: 63 independent checks (source vs Bronze counts, `Bronze >= rejected + Silver` with
log cross-checks, key uniqueness, 12 FK relationships, date rules, Gold vs Silver) - all pass. `pytest`: 8/8 pass on a
hand-built fixture.

Local runtime on a 1-core / 3 GB sandbox: Bronze ~35 s, Silver ~2 min, Gold + reports ~30 s.

## Run it

```bash
python -m venv .venv && source .venv/bin/activate        # Windows: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt                          # needs Java 17+ for Spark
# 1) generate data (Synthea release jar; see https://github.com/synthetichealth/synthea)
java -jar synthea-with-dependencies.jar -p 100 -s 42 --exporter.csv.export=true Massachusetts
# 2) stage as batch 1:  data/landing/<entity>/<entity>_batch1.csv   (entities: patients, encounters, ...)
python -m src.run_pipeline                               # bronze -> silver -> gold -> reports
python -m src.validation.reconcile                       # independent reconciliation (exit 1 on failure)
pytest tests -q                                          # fixture-based tests
# optional incremental demo: second Synthea run + injected defects
python tools/make_batch2.py <synthea_csv_dir> data/landing && python -m src.run_pipeline --stages bronze,silver,gold,reports
```
Set `LAKE_ROOT` / `LANDING_ROOT` (env) to point at `abfss://...` paths on Databricks.

## Design in one page

* **Bronze** keeps source columns verbatim as strings plus `_source_file`, `_ingestion_ts`, `_batch_id`; the original
  CSV is also copied byte-for-byte. A file is ingested once per `(path, size, mtime)` (control table), so reruns are no-ops.
* **Silver** trims/nulls blanks, parses types with `try_*` functions (bad values become rejects, not crashes),
  validates, dedupes, then **MERGEs** on `record_key` (source `Id`, or a SHA-256 of the business key for child
  tables that have none). Direct identifiers (SSN, names, address...) are dropped here. Details: `docs/decisions.md`.
* **Quarantine** keeps the rejected row's original values + `reject_reason` (`;`-joined codes).
* **Gold** is rebuilt from Silver each run (deterministic overwrite) into 2 dimensions, 3 facts and a KPI table.
* **Control**: `ingestion_watermarks` and `pipeline_run_logs` (in / accepted / rejected / superseded / out per entity).

## Known limitations
See `docs/decisions.md` (section "Limitations"). Main ones: not deployed to Azure; Gold is a full rebuild, not
incremental; Delta schema-evolution policy is documented but only append-with-new-columns on Bronze was exercised in code;
the dataset is tiny (~100k rows), so no performance claims are made.
## Results (Windows laptop, 8 GB RAM, synthetic data)

Two landing batches: Synthea run A (123 patients) and run B (20 patients) with deliberately injected defects
(`tools/make_batch2.py`).

| Entity | Rows loaded (both batches) | Rejected | Superseded | Silver rows |
|---|---:|---:|---:|---:|
| conditions | 4,788 | 0 | 0 | 4,788 |
| encounters | 8,336 | 3 | 0 | 8,333 |
| medications | 6,049 | 0 | 0 | 6,049 |
| observations | 95,882 | 36 | 0 | 95,846 |
| organizations | 364 | 0 | 50 | 314 |
| patients | 148 | 4 | 1 | 143 |
| procedures | 17,399 | 0 | 0 | 17,399 |
| providers | 364 | 0 | 0 | 364 |

- **43 rejected rows** across 9 reason types (`docs/test_evidence/report_rejects_by_reason.csv`). 35 are exact-duplicate
  observations already present in the raw Synthea output (confirmed independently with pandas). The rest are the
  defects injected into batch 2: every one was caught with the expected reason code.
- **Incremental load:** batch 2 ingested only the new files; 1 existing patient (re-sent with a changed city) was
  updated by MERGE and 20 new patients were inserted.
- **Reconciliation:** 63 of 63 independent checks pass (`docs/test_evidence/reconciliation.csv`).
- **Tests:** 8 of 8 pass.