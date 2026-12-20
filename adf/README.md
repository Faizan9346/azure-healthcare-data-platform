# ADF assets (TEMPLATES - NOT DEPLOYED OR TESTED)

These JSON files follow ADF's source-control (Git integration) format, but **were authored without access to an
Azure subscription and have never been run**. Before claiming ADF ingestion:

1. Create the factory; enable system-assigned managed identity; grant it *Storage Blob Data Contributor* on the account.
2. Import the three files (or connect the factory to this repo with `adf/` as root folder) and replace `<storage-account>`.
3. Put the CSVs in `healthcare/landing/<entity>/`, run `pl_ingest_landing_to_bronze`, and verify files appear in
   `bronze/<entity>/raw/<runId>/`.
4. Capture the Monitor screenshot into `docs/test_evidence/` and only then describe ADF ingestion as implemented.

Source note: ADF cannot read your laptop directly without a self-hosted integration runtime; upload to `landing/` first
(Storage Explorer / `azcopy`) - that is the ADLS-to-ADLS path recommended in the project plan.
Run metadata (run ID, file counts) is captured by ADF Monitor and by the Databricks Bronze job (`pipeline_run_logs`).
