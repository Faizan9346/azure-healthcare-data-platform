"""End-to-end tests on a tiny hand-made fixture with KNOWN defects (all values synthetic).
Tests run in file order and share one lake: first load -> rerun -> second incremental batch."""
import os
import pandas as pd
import pytest
from deltalake import DeltaTable
from src.common import get_spark, LAKE_ROOT, LANDING_ROOT
from src.ingestion import bronze
from src.transformation import silver, gold

H = dict(
    organizations="Id,NAME,ADDRESS,CITY,STATE,ZIP,LAT,LON,PHONE,REVENUE,UTILIZATION,NPI",
    providers="Id,ORGANIZATION,NAME,GENDER,SPECIALITY,ADDRESS,CITY,STATE,ZIP,LAT,LON,ENCOUNTERS,PROCEDURES,NPI",
    patients="Id,BIRTHDATE,DEATHDATE,SSN,DRIVERS,PASSPORT,PREFIX,FIRST,MIDDLE,LAST,SUFFIX,MAIDEN,MARITAL,RACE,ETHNICITY,GENDER,BIRTHPLACE,ADDRESS,CITY,STATE,COUNTY,FIPS,ZIP,LAT,LON,HEALTHCARE_EXPENSES,HEALTHCARE_COVERAGE,INCOME",
    encounters="Id,START,STOP,PATIENT,ORGANIZATION,PROVIDER,PAYER,ENCOUNTERCLASS,CODE,DESCRIPTION,BASE_ENCOUNTER_COST,TOTAL_CLAIM_COST,PAYER_COVERAGE,REASONCODE,REASONDESCRIPTION",
    conditions="START,STOP,PATIENT,ENCOUNTER,SYSTEM,CODE,DESCRIPTION",
    observations="DATE,PATIENT,ENCOUNTER,CATEGORY,CODE,DESCRIPTION,VALUE,UNITS,TYPE",
    medications="START,STOP,PATIENT,PAYER,ENCOUNTER,CODE,DESCRIPTION,BASE_COST,PAYER_COVERAGE,DISPENSES,TOTALCOST,REASONCODE,REASONDESCRIPTION",
    procedures="START,STOP,PATIENT,ENCOUNTER,SYSTEM,CODE,DESCRIPTION,BASE_COST,REASONCODE,REASONDESCRIPTION",
)


def write(entity, fname, rows):
    cols = H[entity].split(",")
    d = Path_dir = os.path.join(LANDING_ROOT, entity); os.makedirs(d, exist_ok=True)
    pd.DataFrame([{**{c: "" for c in cols}, **r} for r in rows], columns=cols).to_csv(os.path.join(d, fname), index=False)


def patient(i, **kw):
    return {"Id": f"p{i}", "BIRTHDATE": "1980-05-01", "GENDER": "F", "RACE": "white", "CITY": "Boston", "SSN": "999-00-0000",
            "FIRST": "Test", "LAST": "Person", "ADDRESS": "1 Fake St", **kw}


def enc(i, p, **kw):
    return {"Id": f"e{i}", "START": "2023-01-10T10:00:00Z", "STOP": "2023-01-10T10:30:00Z", "PATIENT": p,
            "ORGANIZATION": "o1", "PROVIDER": "d1", "ENCOUNTERCLASS": "ambulatory", "TOTAL_CLAIM_COST": "100",
            "PAYER_COVERAGE": "60", "BASE_ENCOUNTER_COST": "50", **kw}


@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests"); yield s; s.stop()


def read(*p):
    return DeltaTable("/".join([LAKE_ROOT, *p])).to_pyarrow_table().to_pandas()


def quarantine(e):
    return read("quarantine", "invalid_records", e)


def run_all(spark, rid):
    b = bronze.run(spark, rid); s = {r["entity"]: r for r in silver.run(spark, rid)}; return b, s


def test_first_load(spark):
    write("organizations", "o_1.csv", [{"Id": "o1", "NAME": "Org One"}])
    write("providers", "d_1.csv", [{"Id": "d1", "ORGANIZATION": "o1", "NAME": "Dr A", "SPECIALITY": "GP"}])
    write("patients", "p_1.csv", [
        patient(1), patient(2), patient(2),                              # exact duplicate id in same batch
        patient(3, BIRTHDATE=""),                                        # null required
        patient(4, BIRTHDATE="not-a-date"),                              # invalid date
        patient(5, DEATHDATE="1900-01-01"),                              # death before birth
        patient(6, BIRTHDATE="2999-01-01"),                              # future birthdate
        patient(7, GENDER="  M  "),                                      # whitespace to be trimmed
    ])
    write("encounters", "e_1.csv", [enc(1, "p1"), enc(2, "p-missing"), enc(3, ""),
                                    enc(4, "p1", START="2023-02-01T10:00:00Z", STOP="2023-01-01T10:00:00Z"), enc(5, "p7")])
    write("observations", "o_1.csv", [
        {"DATE": "2023-01-10T10:00:00Z", "PATIENT": "p1", "ENCOUNTER": "e1", "CODE": "8302-2", "VALUE": "170", "UNITS": "cm"},
        {"DATE": "2023-01-10T10:00:00Z", "PATIENT": "p1", "ENCOUNTER": "", "CODE": "8302-2", "VALUE": "171", "UNITS": "cm"},  # null encounter allowed
        {"DATE": "2023-01-10T10:00:00Z", "PATIENT": "p1", "ENCOUNTER": "e-missing", "CODE": "8302-2", "VALUE": "172"},        # orphan encounter
        {"DATE": "2023-01-10T10:00:00Z", "PATIENT": "p-missing", "ENCOUNTER": "e1", "CODE": "8302-2", "VALUE": "173"},        # orphan patient
    ])
    for e in ["conditions", "medications", "procedures"]:
        write(e, f"{e}_1.csv", [])
    b, s = run_all(spark, "run1")
    assert b["patients"] == 8 and b["encounters"] == 5
    assert s["patients"]["silver_rows"] == 3                              # p1, p2 (first copy), p7
    assert s["encounters"]["silver_rows"] == 2                            # e1, e5


def test_quarantine_has_expected_reasons():
    qp = quarantine("patients").set_index("Id")["reject_reason"].to_dict()
    assert qp["p3"] == "NULL_REQUIRED:BIRTHDATE"
    assert qp["p4"] == "INVALID_DATE:BIRTHDATE"
    assert qp["p5"] == "DATE_ORDER:DEATHDATE<BIRTHDATE"
    assert qp["p6"] == "FUTURE_DATE:BIRTHDATE"
    assert (quarantine("patients").reject_reason == "DUPLICATE_IN_BATCH").sum() == 1
    qe = quarantine("encounters").set_index("Id")["reject_reason"].to_dict()
    assert qe["e2"] == "ORPHAN_REF:PATIENT->patients"
    assert qe["e3"] == "NULL_REQUIRED:PATIENT"
    assert qe["e4"] == "DATE_ORDER:STOP<START"
    assert (quarantine("observations").reject_reason.str.contains("ORPHAN_REF")).sum() == 2


def test_null_encounter_reference_is_accepted_and_whitespace_trimmed():
    assert len(read("silver", "observations")) == 2                       # valid + null-encounter
    assert read("silver", "patients").set_index("id").loc["p7", "gender"] == "M"


PII = {"ssn", "drivers", "passport", "first", "last", "address"}


def test_no_direct_identifiers_in_silver():
    assert not set(read("silver", "patients").columns) & PII


def test_row_count_reconciliation():
    for e in ["patients", "encounters", "observations"]:
        b = len(read("bronze", e, "delta")); q = len(quarantine(e)); s = len(read("silver", e))
        assert b == q + s                                                 # nothing superseded yet


def test_rerun_is_idempotent(spark):
    before = {e: len(read("silver", e)) for e in ["patients", "encounters", "observations"]}
    b, s = run_all(spark, "run2")
    assert all(v == 0 for v in b.values())                                # no new files -> nothing re-ingested
    assert all(r["inserted"] == 0 and r["updated"] == 0 for r in s.values())
    assert before == {e: len(read("silver", e)) for e in before}
    assert len(quarantine("patients")) == 5                               # quarantine rebuilt, not appended


def test_incremental_batch_merges_update_and_new_rows(spark):
    write("patients", "p_2.csv", [patient(1, CITY="Cambridge"), patient(8)])   # p1 changed, p8 new
    b, s = run_all(spark, "run3")
    assert b["patients"] == 2 and b["encounters"] == 0
    assert s["patients"]["inserted"] == 1 and s["patients"]["updated"] == 1 and s["patients"]["superseded"] == 1
    p = read("silver", "patients").set_index("id")
    assert p.loc["p1", "city"] == "Cambridge" and len(p) == 4
    assert p.loc["p1", "_batch_id"] == "run3"


def test_gold_outputs(spark):
    r = gold.build(spark, "run4", as_of="2024-01-01")
    assert r["dim_patient"] == 4 and r["fact_encounter"] == 2 and r["fact_observation"] == 2
    assert not set(read("gold", "dim_patient").columns) & PII
    dp = read("gold", "dim_patient").set_index("patient_id")
    assert dp.loc["p1", "age"] == 43 and dp.loc["p1", "age_group"] == "35-49"
    fe = read("gold", "fact_encounter").set_index("encounter_id")
    assert fe.loc["e1", "duration_minutes"] == 30 and fe.loc["e1", "patient_cost"] == 40
    assert read("gold", "healthcare_kpis").encounter_count.sum() == 2
