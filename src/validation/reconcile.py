"""Independent reconciliation: re-reads source CSVs (pandas) and lake tables (delta-rs, no Spark) and checks
count identities, key uniqueness and referential integrity. Writes docs/test_evidence/reconciliation.csv.
Exit code 1 if any check fails.   usage: python -m src.validation.reconcile"""
import sys
from pathlib import Path
import pandas as pd
from deltalake import DeltaTable
from ..common import LAKE_ROOT, LANDING_ROOT, ENTITIES, REPO


def tbl(*p):
    path = "/".join([LAKE_ROOT, *p])
    return DeltaTable(path).to_pyarrow_table().to_pandas()


def source_rows(entity):
    return sum(len(pd.read_csv(f, dtype=str, keep_default_na=False)) for f in sorted(Path(LANDING_ROOT, entity).glob("*.csv")))


def main():
    checks = []
    add = lambda area, name, expected, actual: checks.append(
        dict(area=area, check=name, expected=expected, actual=actual, status="PASS" if expected == actual else "FAIL"))
    silver, bronze = {}, {}
    for e in ENTITIES:
        src, br, sv = source_rows(e), len(tbl("bronze", e, "delta")), tbl("silver", e)
        try:
            rej = len(tbl("quarantine", "invalid_records", e))
        except Exception:
            rej = 0
        silver[e], bronze[e] = sv, br
        add("source->bronze", f"{e}: source rows == bronze rows", src, br)
        sup = br - rej - len(sv)
        add("bronze->silver", f"{e}: bronze = rejected + superseded + silver (superseded >= 0)", True, sup >= 0)
        add("silver", f"{e}: record_key unique", 0, int(sv.record_key.duplicated().sum()))
    logs = tbl("control", "pipeline_run_logs")
    last = logs[(logs.layer == "silver") & (logs.status == "SUCCESS")].sort_values("logged_at").groupby("entity").tail(1)
    for _, r in last.iterrows():
        rej = len(tbl("quarantine", "invalid_records", r.entity))
        add("log-vs-lake", f"{r.entity}: logged rejected/silver_rows == lake", (int(r.rows_rejected), int(r.rows_out)),
            (rej, len(silver[r.entity])))
        add("log-vs-lake", f"{r.entity}: logged in == accepted + rejected + superseded", int(r.rows_in),
            int(r.rows_accepted + r.rows_rejected + r.rows_superseded))
    # referential integrity on the accepted data
    ids = {e: set(silver[e].record_key) for e in ENTITIES}
    for child, col, parent in [("encounters", "patient", "patients"), ("encounters", "provider", "providers"),
                               ("encounters", "organization", "organizations"), ("providers", "organization", "organizations"),
                               ("conditions", "patient", "patients"), ("conditions", "encounter", "encounters"),
                               ("observations", "patient", "patients"), ("observations", "encounter", "encounters"),
                               ("medications", "patient", "patients"), ("medications", "encounter", "encounters"),
                               ("procedures", "patient", "patients"), ("procedures", "encounter", "encounters")]:
        s = silver[child][col].dropna()
        add("referential", f"{child}.{col} -> {parent}: orphans", 0, int((~s.isin(ids[parent])).sum()))
    p = silver["patients"]
    add("rules", "patients: null birthdate", 0, int(p.birthdate.isna().sum()))
    add("rules", "patients: deathdate < birthdate", 0, int((p.deathdate < p.birthdate).sum()))
    e = silver["encounters"]
    add("rules", "encounters: stop < start", 0, int((e.stop < e.start).sum()))
    add("privacy", "silver.patients has no direct-identifier columns", [],
        [c for c in ["ssn", "drivers", "passport", "first", "last", "address"] if c in p.columns])
    # gold vs silver
    for g, s in [("dim_patient", "patients"), ("fact_encounter", "encounters"), ("fact_observation", "observations"),
                 ("fact_medication", "medications"), ("dim_provider", "providers")]:
        add("silver->gold", f"{g} rows == silver.{s} rows", len(silver[s]), len(tbl("gold", g)))
    fe, dp = tbl("gold", "fact_encounter"), tbl("gold", "dim_patient")
    add("gold", "fact_encounter.patient_id all in dim_patient", 0, int((~fe.patient_id.isin(dp.patient_id)).sum()))
    add("gold", "healthcare_kpis encounter_count sum == fact_encounter rows", len(fe),
        int(tbl("gold", "healthcare_kpis").encounter_count.sum()))
    df = pd.DataFrame(checks)
    out = REPO / "docs" / "test_evidence" / "reconciliation.csv"
    df.to_csv(out, index=False)
    print(df.groupby("status").size().to_string())
    print(df[df.status == "FAIL"].to_string() if (df.status == "FAIL").any() else "ALL CHECKS PASSED")
    sys.exit(1 if (df.status == "FAIL").any() else 0)


if __name__ == "__main__":
    main()
