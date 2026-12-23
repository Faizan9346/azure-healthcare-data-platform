# Healthcare Data Integration Platform (Azure lakehouse MVP, synthetic data)

A batch data-engineering project over **synthetic** healthcare data generated with [Synthea](https://github.com/synthetichealth/synthea).
It ingests eight related clinical tables, preserves the raw files, validates and deduplicates them into typed
Delta tables, quarantines bad rows with reason codes, builds reporting tables, and proves its own correctness
with automated tests and an independent reconciliation script.

> **Scope statement (please read).** This is a portfolio project built over a few days, not a production system and not
> commercial experience. All data is synthetic. The **Azure ingestion layer (ADLS Gen2 + Azure Data Factory) was
> deployed and run**. The **PySpark / Delta transformations (Bronze, Silver, Gold) were built and tested on a
> local Windows laptop**, and have **not yet been run on Azure Databricks**. The status table below says exactly which is which.

![architecture](docs/architecture.png)

*Diagram legend note: the diagram was drawn before the Azure run. Since then the ADLS Gen2 account and the ADF
landing-to-bronze copy have been deployed and verified (see below); Databricks compute has not.*

---

## Verification status

| Area | Status | Evidence |
|---|---|---|
| Synthea data generation (two runs: 123 + 20 patients) | Done | `docs/data_dictionary.md`, row counts below |
| Bronze: incremental, file-arrival-tracked ingestion | **Built and tested locally** | `docs/test_evidence/ingestion_watermarks.csv`; rerun ingested 0 files |
| Silver: typing, trimming, dedupe, validation, quarantine, MERGE | **Built and tested locally** | `report_rejects_by_reason.csv`, 8 passing tests |
| Gold: 2 dimensions, 3 facts, KPI table (Delta) | **Built and tested locally** | `reconciliation.csv` (63/63 checks pass) |
| 7 SQL reports (Spark SQL) | **Run locally** | `docs/test_evidence/report_*.csv` |
| Idempotent rerun and MERGE update | **Demonstrated locally** | rerun: 0 inserts, 0 updates; batch 2: 1 update |
| **ADLS Gen2 storage account** (UAE North, LRS, hierarchical namespace on, private container) | **Deployed** | `docs/test_evidence/azure_*` screenshots |
| **Azure Data Factory** managed-identity linked service + parameterised copy pipeline | **Deployed and run: 8/8 copies succeeded** | ADF Monitor screenshots |
| Azure Databricks (PySpark on Azure, OAuth to ADLS, native Delta) | **Not run yet** | notebooks in `databricks/` are untested templates |
| Native Spark-Delta code path (`src/delta_io.py` Databricks branch) | **Untested** | local runs use delta-rs |
| Azure SQL serving layer, Power BI | Not built (optional in the plan) | n/a |
| CI/CD, IaC, streaming, CDC, SCD2 | Out of scope | n/a |

**What is and isn't connected today:** ADF copies the CSVs from `landing/` to `bronze/<entity>/raw/<runId>/` in ADLS Gen2.
The Bronze/Silver/Gold processing was run against local files and tables, not against that storage account.

---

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

- **43 rejected rows across 9 reason types** (`docs/test_evidence/report_rejects_by_reason.csv`).
  - 35 are exact-duplicate observation rows that already exist in the raw Synthea output (confirmed independently with pandas: 35 rows share a key with an earlier row, and all 35 are fully identical).
  - The remaining 8 are the defects injected into batch 2, and every one was caught with the expected reason code:

| Entity | Reason code | Rows |
|---|---|---:|
| patients | `DUPLICATE_IN_BATCH` | 1 |
| patients | `NULL_REQUIRED:BIRTHDATE` | 1 |
| patients | `INVALID_DATE:BIRTHDATE` | 1 |
| patients | `DATE_ORDER:DEATHDATE<BIRTHDATE` | 1 |
| encounters | `ORPHAN_REF:PATIENT->patients` | 1 |
| encounters | `NULL_REQUIRED:PATIENT` | 1 |
| encounters | `DATE_ORDER:STOP<START` | 1 |
| observations | `ORPHAN_REF:ENCOUNTER->encounters` | 1 |

- **Incremental load:** batch 2 ingested only the new files. One existing patient re-sent with a changed city was
  **updated by MERGE**; 20 new patients were inserted. Organizations re-sent in batch 2 superseded their older rows (50).
- **Rerun with no new files:** Bronze ingested 0 rows for all 8 tables; Silver reported 0 inserts and 0 updates for all 8
  tables, with identical row, reject and superseded counts. Quarantine is rebuilt each run, so it does not grow.
- **Reconciliation:** 63 of 63 independent checks pass (`docs/test_evidence/reconciliation.csv`).
- **Tests:** 8 of 8 pass (about 5 min 48 s on my laptop).

### Azure results

- **Storage:** account `healthcaredefaizan01` in `rg-healthcare-de` (UAE North), Standard, locally-redundant storage,
  **hierarchical namespace enabled**, anonymous blob access disabled, private container `healthcare`
  with `landing/`, `bronze/`, `silver/`, `gold/`, `quarantine/`, `control/`.
- **Ingestion:** Azure Data Factory `adf-healthcare-faizan01`. The linked service uses the factory's **system-assigned
  managed identity** (no account keys in the pipeline; connection test passed, including a file-path test on the container)
  with the *Storage Blob Data Contributor* role on the account.
- **Pipeline `pl_ingest_landing_to_bronze`:** a ForEach over 8 entities running parameterised Binary copies
  (`landing/<entity>` to `bronze/<entity>/raw/<runId>`). The run on 12/23/2026 succeeded: ForEach 35 s, all 8 copy
  activities succeeded (about 15 s each). Output verified in storage; for example `observations_batch1.csv` arrived at 14.93 MiB, matching the source file.
- **Cost control:** a monthly budget alert is set on the subscription, resources live in one resource group,
  and the resource group is deleted after evidence is captured.

---

## Architecture and design

* **Landing to Bronze (Azure):** ADF copies the original CSV files unchanged. Each run writes to its own run-ID folder, so
  files are traceable and never overwritten.
* **Bronze (local, PySpark + Delta):** source columns verbatim as strings plus `_source_file`, `_ingestion_ts`, `_batch_id`.
  A file is ingested once per (path, size, modified time), tracked in `control/ingestion_watermarks`, so reruns are no-ops.
  The original CSV is also kept byte-for-byte under `bronze/<entity>/raw/<batch>/`.
* **Silver:** trims and nulls blanks, parses types with safe `try_*` functions (bad values become rejects, not crashes),
  validates required fields, date order, future dates and foreign keys against already-loaded parent tables (hence the load order), then
  **MERGEs** on `record_key`. Child tables with no source ID get a SHA-256 hash of their business key. Direct identifiers
  (SSN, names, address and similar) are dropped here as data minimisation.
* **Two kinds of "duplicate":** the same key twice in one batch is rejected (`DUPLICATE_IN_BATCH`); the same key in a later
  batch supersedes the older row (counted, not rejected).
* **Quarantine:** rejected rows keep their original values plus `reject_reason`.
* **Gold:** rebuilt deterministically from Silver each run: `dim_patient`, `dim_provider`, `fact_encounter`,
  `fact_observation`, `fact_medication`, `healthcare_kpis`. This is a **full rebuild, not incremental**.
* **Control tables:** `ingestion_watermarks` and `pipeline_run_logs` (rows in / accepted / rejected / superseded / out per entity).
* **Independent verification:** `src/validation/reconcile.py` re-reads the source CSVs with pandas and the tables with delta-rs
  (no Spark) and checks counts, key uniqueness, 12 foreign-key relationships, date rules and Gold-vs-Silver counts.

Why delta-rs locally: the Delta Lake Spark jars are downloaded from Maven, which was not always reachable, so local runs use PySpark for all
transformations and the `deltalake` package for table reads, writes and MERGE behind `src/delta_io.py`. On Databricks that module is
designed to switch to native Spark Delta; that branch has **not been executed**.

---

## Run it locally (Windows / PowerShell)

Requirements: Python 3.11+, **Java 17** (e.g. Eclipse Temurin), Git.

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt

# make Spark use the venv Python (avoids the Microsoft Store "python" shortcut)
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON

# 1) generate synthetic data (download the Synthea jar from its GitHub releases into tools\)
java -jar tools\synthea-with-dependencies.jar -p 100 -s 42 --exporter.csv.export=true --exporter.fhir.export=false --exporter.baseDirectory=.\synthea_out Massachusetts

# 2) stage as batch 1: data\landing\<entity>\<entity>_batch1.csv
foreach ($e in "patients","encounters","conditions","observations","medications","procedures","providers","organizations") {
  New-Item -ItemType Directory -Force "data\landing\$e" | Out-Null
  Copy-Item "synthea_out\csv\$e.csv" "data\landing\$e\${e}_batch1.csv"
}

# 3) run the pipeline and the checks
python -m src.run_pipeline                      # bronze -> silver -> gold -> reports
python -W ignore -m src.validation.reconcile    # independent reconciliation (exit code 1 on failure)
python -W ignore -m pytest tests -q             # fixture-based tests
```

Incremental demo (second batch with injected defects):

```powershell
java -jar tools\synthea-with-dependencies.jar -p 20 -s 7 --exporter.csv.export=true --exporter.fhir.export=false --exporter.baseDirectory=.\synthea_out2 Massachusetts
python tools\make_batch2.py synthea_out2\csv data\landing
python -m src.run_pipeline --stages bronze,silver,gold,reports
```

Reset the local lake with `Remove-Item data\lake -Recurse -Force`.

### Windows notes
- If Spark reports "Python was not found", set `PYSPARK_PYTHON` as shown above.
- Spark 4.3 bundles Hadoop 3.5, which needs Windows native libraries (`winutils`) for its file API. Bronze therefore lists and reads local
  files with plain Python/pandas, while `abfss://` paths still use Hadoop. See `docs/decisions.md`.
- The `winutils.exe` and `NativeCodeLoader` warnings on startup are harmless.

---

## Repository layout

```
src/                ingestion (bronze), transformation (silver, gold), validation (reconcile), reporting, delta_io, control
tests/              fixture-based end-to-end tests with known defects
sql/                reporting_queries.sql (Spark SQL)
adf/                ADF linked service / dataset / pipeline definitions (pipeline and dataset were deployed and run)
databricks/         notebooks that call the same src/ code (NOT yet run on Databricks)
tools/              make_batch2.py (defect injection), gen_data_dictionary.py
docs/               architecture, data dictionary, design decisions, operations notes, test_evidence/
data/sample/        tiny labelled synthetic samples (no direct identifiers)
```

## Evidence

`docs/test_evidence/` contains the report CSVs, `reconciliation.csv`, `pipeline_run_logs.csv`, `ingestion_watermarks.csv`
and screenshots of the test run, the rerun, the Azure storage account, the ADF linked service and the ADF pipeline run.

## Security and privacy

- Synthetic data only; nothing real was used. No credentials, keys or tokens are in this repository.
- ADF reaches storage through its managed identity (role-based access), not an account key.
- Blob anonymous access is disabled and the container is private.
- Silver and Gold exclude direct identifiers (SSN, driver's licence, passport, names, address).
- Known gaps: **public network access is enabled** on the storage account (no private endpoints) and **account-key
  access has not been turned off**. Network isolation is not claimed.

## Known limitations

- Databricks has not been run. The notebooks in `databricks/` and the native-Delta branch of `src/delta_io.py` are untested.
- The Azure pipeline only copies files. Transformations did not run on Azure; the Bronze file-tracking table is separate
  from ADF and exists only in the local lake.
- Rerunning the ADF pipeline creates a new run-ID folder of the same files (traceable, but not deduplicated in storage).
- Gold is a full rebuild from Silver, not incremental.
- Local table reads go through Arrow; that is fine at about 130k rows and not a scalability pattern.
- Schema-evolution policy (Bronze additive, Silver/Gold contract-controlled) is documented in `docs/decisions.md`; only additive
  Bronze behaviour exists in code.
- About 150 synthetic patients: no performance, throughput or cost claims are made.
- No CI/CD, infrastructure-as-code, streaming, change-data-capture, SCD Type 2, lineage or alerting.
- Reporting uses Spark SQL; an Azure SQL serving layer and Power BI dashboard were not built.

## Possible next steps

1. Run the Databricks notebooks against the ADLS account (service principal with a Key Vault-backed secret scope) and re-run the tests there.
2. Add an incremental Gold build and a GitHub Actions workflow for tests.
3. Add an Azure SQL reporting layer and a Power BI report.
4. Lock down networking (private endpoints) and disable storage account key access.

## Credits

Data generated with [Synthea](https://github.com/synthetichealth/synthea) (open source, synthetic). Nothing in this repository represents real patients or a real hospital.
