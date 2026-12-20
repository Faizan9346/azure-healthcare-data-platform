# Design decisions, findings and limitations

## Decisions
1. **Local-first, Azure-ready.** `src/delta_io.py` is the only module that knows how Delta is read/written/merged.
   Local: delta-rs (Delta Spark jars come from Maven, which was unreachable in the build environment). Databricks:
   native Spark Delta. All transformations are plain PySpark and identical in both modes. *The Databricks branch has not been executed.*
2. **Bronze stays untyped (all strings).** Nothing can fail on load; schema drift appends new columns (`mergeSchema`).
3. **Silver schema is a contract.** Columns are selected explicitly; new upstream columns are ignored until added to
   `CFG` (strict policy). A column that disappears upstream is filled with NULL and then fails `NULL_REQUIRED` if mandatory.
4. **Business keys for child tables.** Synthea's conditions/observations/medications/procedures have no ID. Keys:
   `PATIENT|ENCOUNTER|CODE|START|STOP` (conditions, medications, procedures) and
   `PATIENT|ENCOUNTER|CODE|DATE|VALUE` (observations), hashed with SHA-256.
5. **Two kinds of "duplicate".** Same key twice in one batch = reject (`DUPLICATE_IN_BATCH`). Same key in a later batch =
   the newer row **supersedes** the old one (counted, not rejected) - this is what makes MERGE updates meaningful.
6. **MERGE only rewrites when the incoming row is newer** (`s._ingestion_ts > t._ingestion_ts`) so identical reruns touch nothing.
7. **Null `ENCOUNTER` is legal** (3,243 of 52,615 Synthea observations have none); referential check applies only when present.
8. **Quarantine is rebuilt each Silver run** from all of Bronze, so reruns cannot grow it.
9. **Data minimisation.** Even though the data is synthetic, SSN/driver/passport/name/address fields stop at Bronze.
10. **Gold = full rebuild from Silver.** Deliberately *not* called incremental.

## Findings worth mentioning in an interview
* My first medication key (`PATIENT|ENCOUNTER|CODE|START`) wrongly flagged 5 genuine records as duplicates: Synthea
  emits a 1-dispense record and a later full-course record with the same start. Adding `STOP` fixed it. (Tests on tiny
  fixtures would not have caught this - profiling the real file did.)
* All 15 duplicate observation rows (8 in run A, 7 in run B) are exact duplicates in the raw Synthea output, so the dedupe rule is exercised by real data, not only by injected defects.
* Changing a hashed key orphans rows written under the old key - the Silver table had to be rebuilt. In production this needs a migration plan.

## Schema-evolution policy (documented behaviour)
Bronze: additive columns allowed. Silver/Gold: explicit contract, change via code review + backfill. Type changes: rejected as `INVALID_*` rows, never silently coerced.

## Limitations
* No Azure deployment was performed; ADF/Databricks assets are unverified templates. No private endpoints/RBAC/Key Vault were exercised.
* Local Delta writes use delta-rs; behaviour on Databricks (e.g. MERGE predicates, `mergeSchema`) should be re-tested there.
* `read_delta` locally materialises through Arrow - fine for ~100k rows, not a scalability pattern.
* No streaming, CDC, SCD Type 2, CI/CD, IaC, lineage or alerting. Retry policy exists only in the ADF template.
* ~130 synthetic patients; no throughput or cost claims can be made.
* SQL reports are Spark SQL; an Azure SQL serving layer (T-SQL DDL/loads) was not built.
