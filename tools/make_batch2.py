"""Builds landing batch 2 from a second (clean) Synthea run and injects KNOWN defects so the pipeline's
incremental + validation behaviour can be demonstrated. Everything here is synthetic.

usage: python tools/make_batch2.py <synthea_csv_dir> <landing_dir>
Injected defects (expected silver outcome in brackets):
  patients     : 1 re-sent existing patient with changed CITY [UPDATE via MERGE]
                 1 exact duplicate of a new patient [DUPLICATE_IN_BATCH]; 1 null BIRTHDATE [NULL_REQUIRED:BIRTHDATE]
                 1 unparseable BIRTHDATE [INVALID_DATE:BIRTHDATE]; 1 DEATHDATE before BIRTHDATE [DATE_ORDER]
  encounters   : 1 unknown PATIENT [ORPHAN_REF:PATIENT->patients]; 1 null PATIENT [NULL_REQUIRED:PATIENT]
                 1 STOP before START [DATE_ORDER:STOP<START]
  observations : 1 unknown ENCOUNTER [ORPHAN_REF:ENCOUNTER->encounters]
  providers/organizations: whole files re-sent with same Ids [rows SUPERSEDED, not rejected]
"""
import sys, uuid, pandas as pd

src, dst = sys.argv[1], sys.argv[2]
rd = lambda n: pd.read_csv(f"{src}/{n}.csv", dtype=str, keep_default_na=False)
out = lambda n, df: (__import__("os").makedirs(f"{dst}/{n}", exist_ok=True), df.to_csv(f"{dst}/{n}/{n}_batch2.csv", index=False))

pat = rd("patients")
old = pd.read_csv(f"{dst}/patients/patients_batch1.csv", dtype=str, keep_default_na=False).iloc[[0]].copy()
old["CITY"] = "RELOCATED CITY"
dup = pat.iloc[[0]].copy()
nb = pat.iloc[[1]].copy(); nb["Id"] = str(uuid.uuid4()); nb["BIRTHDATE"] = ""
bd = pat.iloc[[2]].copy(); bd["Id"] = str(uuid.uuid4()); bd["BIRTHDATE"] = "31/02/2020"
do = pat.iloc[[3]].copy(); do["Id"] = str(uuid.uuid4()); do["DEATHDATE"] = "1900-01-01"
out("patients", pd.concat([pat, old, dup, nb, bd, do]))

enc = rd("encounters")
orphan = enc.iloc[[0]].copy(); orphan["Id"] = str(uuid.uuid4()); orphan["PATIENT"] = str(uuid.uuid4())
nullp = enc.iloc[[1]].copy(); nullp["Id"] = str(uuid.uuid4()); nullp["PATIENT"] = ""
rev = enc.iloc[[2]].copy(); rev["Id"] = str(uuid.uuid4()); rev["START"], rev["STOP"] = rev["STOP"].iloc[0], "1990-01-01T00:00:00Z"
out("encounters", pd.concat([enc, orphan, nullp, rev]))

obs = rd("observations")
bo = obs.iloc[[0]].copy(); bo["ENCOUNTER"] = str(uuid.uuid4()); bo["VALUE"] = "999.9"
out("observations", pd.concat([obs, bo]))
for n in ["conditions", "medications", "procedures", "providers", "organizations"]:
    out(n, rd(n))
print("batch2 written")
