# Operations notes

**Rerun safety.** Bronze skips files already marked `SUCCESS` in `control/ingestion_watermarks`; a failed file is *not*
marked, so the next run retries it. Silver MERGE and quarantine rebuild are idempotent (verified: second run = 0 inserts, 0 updates).
**Failure handling.** Bronze logs `FAILED` + file + truncated error to `pipeline_run_logs` then re-raises (job fails, orchestrator retries).
**Monitoring.** Query `pipeline_run_logs` (`report_data_quality_summary`); run `python -m src.validation.reconcile` after each run - non-zero exit = failed check.
**Backfill / key change.** Delete `silver/<entity>` and rerun Silver (all history is in Bronze). Gold: rerun.
**Secrets.** None in the repo. Databricks: service principal secrets from a Key Vault-backed secret scope (see notebook). ADF: managed identity.
**Cost guardrails (when deploying).** Single-node job cluster with auto-terminate, LRS storage, budget alert (alerts do not stop spend), delete resources after capturing evidence.
