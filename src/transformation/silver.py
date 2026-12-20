"""Silver: clean, type, validate, deduplicate, quarantine, MERGE (upsert) into Delta.

Rule codes written to quarantine.reject_reason (';'-joined):
  NULL_REQUIRED:<col>  INVALID_DATE:<col>  INVALID_NUMBER:<col>  DATE_ORDER:<stop><<start>
  FUTURE_DATE:<col>    ORPHAN_REF:<col>-><parent>   DUPLICATE_IN_BATCH
Rows superseded by a newer batch for the same key are NOT rejects; they are counted as `rows_superseded`.
"""
from pyspark.sql import functions as F, Window
from .. import delta_io, control
from ..common import lp, ENTITIES

# key: "Id" or list of columns hashed into record_key (Synthea child tables have no ID column).
CFG = {
    "organizations": dict(key="Id", required=["Id", "NAME"], ts=[], dates=[],
                          nums={"LAT": "double", "LON": "double", "REVENUE": "double", "UTILIZATION": "int"}, refs=[], drop=[]),
    "providers": dict(key="Id", required=["Id", "NAME"], ts=[], dates=[],
                      nums={"LAT": "double", "LON": "double", "ENCOUNTERS": "int", "PROCEDURES": "int"},
                      refs=[("ORGANIZATION", "organizations")], drop=[]),
    "patients": dict(key="Id", required=["Id", "BIRTHDATE"], ts=[], dates=["BIRTHDATE", "DEATHDATE"],
                     nums={"LAT": "double", "LON": "double", "HEALTHCARE_EXPENSES": "double",
                           "HEALTHCARE_COVERAGE": "double", "INCOME": "double"},
                     refs=[], order=[("BIRTHDATE", "DEATHDATE")], future=["BIRTHDATE"],
                     # data minimisation: direct identifiers are not carried past Bronze (even though synthetic)
                     drop=["SSN", "DRIVERS", "PASSPORT", "PREFIX", "FIRST", "MIDDLE", "LAST", "SUFFIX", "MAIDEN",
                           "BIRTHPLACE", "ADDRESS"]),
    "encounters": dict(key="Id", required=["Id", "PATIENT", "START"], ts=["START", "STOP"], dates=[],
                       nums={"BASE_ENCOUNTER_COST": "double", "TOTAL_CLAIM_COST": "double", "PAYER_COVERAGE": "double"},
                       refs=[("PATIENT", "patients"), ("PROVIDER", "providers"), ("ORGANIZATION", "organizations")],
                       order=[("START", "STOP")], future=["START"], drop=[]),
    "conditions": dict(key=["PATIENT", "ENCOUNTER", "CODE", "START", "STOP"], required=["PATIENT", "CODE", "START"],
                       ts=[], dates=["START", "STOP"], nums={},
                       refs=[("PATIENT", "patients"), ("ENCOUNTER", "encounters")], order=[("START", "STOP")],
                       future=["START"], drop=[]),
    "observations": dict(key=["PATIENT", "ENCOUNTER", "CODE", "DATE", "VALUE"], required=["PATIENT", "CODE", "DATE"],
                         ts=["DATE"], dates=[], nums={},
                         refs=[("PATIENT", "patients"), ("ENCOUNTER", "encounters")], future=["DATE"], drop=[]),
    "medications": dict(key=["PATIENT", "ENCOUNTER", "CODE", "START", "STOP"], required=["PATIENT", "CODE", "START"],
                        ts=["START", "STOP"], dates=[],
                        nums={"BASE_COST": "double", "PAYER_COVERAGE": "double", "DISPENSES": "int", "TOTALCOST": "double"},
                        refs=[("PATIENT", "patients"), ("ENCOUNTER", "encounters")], order=[("START", "STOP")],
                        future=["START"], drop=[]),
    "procedures": dict(key=["PATIENT", "ENCOUNTER", "CODE", "START", "STOP"], required=["PATIENT", "CODE", "START"],
                       ts=["START", "STOP"], dates=[], nums={"BASE_COST": "double"},
                       refs=[("PATIENT", "patients"), ("ENCOUNTER", "encounters")], order=[("START", "STOP")],
                       future=["START"], drop=[]),
}
META = ["_source_file", "_batch_id", "_ingestion_ts"]


def process_entity(spark, entity, run_id):
    c = CFG[entity]
    b = delta_io.read_delta(spark, lp("bronze", entity, "delta"))
    if b is None:
        control.log(spark, run_id, "silver", entity, status="SKIPPED", detail="no bronze data")
        return
    src_cols = [x for x in b.columns if x not in META]
    wanted = set(c["required"]) | set(c["ts"]) | set(c["dates"]) | set(c["nums"]) | {r[0] for r in c["refs"]} \
        | (set(c["key"]) if isinstance(c["key"], list) else {c["key"]})
    for m in wanted - set(src_cols):                       # schema drift guard: column vanished upstream
        b = b.withColumn(m, F.lit(None).cast("string")); src_cols.append(m)
    n_in = b.count()

    # 1. standardise: trim, blank -> NULL
    d = b
    for col in src_cols:
        d = d.withColumn(col, F.expr(f"nullif(trim(`{col}`), '')"))
    # 2. key
    if c["key"] == "Id":
        d = d.withColumn("record_key", F.col("Id"))
    else:
        d = d.withColumn("record_key", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(k), F.lit("")) for k in c["key"]]), 256))
    # 3. typed copies
    for col in c["ts"]:
        d = d.withColumn(f"_p_{col}", F.expr(f"try_to_timestamp(`{col}`)"))
    for col in c["dates"]:
        d = d.withColumn(f"_p_{col}", F.expr(f"try_to_timestamp(`{col}`)").cast("date"))
    for col, t in c["nums"].items():
        d = d.withColumn(f"_p_{col}", F.expr(f"try_cast(`{col}` as {t})"))
    # 4. referential lookups against already-merged Silver parents
    orphan_flags = []
    for i, (col, parent) in enumerate(c["refs"]):
        pk = delta_io.read_delta(spark, lp("silver", parent))
        pk = (pk.select(F.col("record_key").alias(f"_pk{i}")).distinct() if pk is not None
              else spark.createDataFrame([], f"_pk{i} string"))
        d = d.join(pk, d[col] == pk[f"_pk{i}"], "left")
        orphan_flags.append(F.when(F.col(col).isNotNull() & F.col(f"_pk{i}").isNull(),
                                   F.lit(f"ORPHAN_REF:{col}->{parent}")))
    # 5. rule evaluation
    r = [F.when(F.col(x).isNull(), F.lit(f"NULL_REQUIRED:{x}")) for x in c["required"]]
    for x in c["ts"] + c["dates"]:
        r.append(F.when(F.col(x).isNotNull() & F.col(f"_p_{x}").isNull(), F.lit(f"INVALID_DATE:{x}")))
    for x in c["nums"]:
        r.append(F.when(F.col(x).isNotNull() & F.col(f"_p_{x}").isNull(), F.lit(f"INVALID_NUMBER:{x}")))
    for a, z in c.get("order", []):
        r.append(F.when(F.col(f"_p_{a}").isNotNull() & F.col(f"_p_{z}").isNotNull() & (F.col(f"_p_{z}") < F.col(f"_p_{a}")),
                        F.lit(f"DATE_ORDER:{z}<{a}")))
    for x in c.get("future", []):
        r.append(F.when(F.col(f"_p_{x}") > F.current_timestamp(), F.lit(f"FUTURE_DATE:{x}")))
    d = d.withColumn("reject_reason", F.nullif(F.concat_ws(";", *(r + orphan_flags)), F.lit("")))
    # 6. duplicates (only among otherwise-valid rows)
    ok = d.where(F.col("reject_reason").isNull())
    bad = d.where(F.col("reject_reason").isNotNull())
    w1 = Window.partitionBy("record_key", "_batch_id").orderBy("_source_file")
    ok = ok.withColumn("_rn1", F.row_number().over(w1))
    dup = ok.where("_rn1 > 1").withColumn("reject_reason", F.lit("DUPLICATE_IN_BATCH"))
    ok = ok.where("_rn1 = 1")
    w2 = Window.partitionBy("record_key").orderBy(F.col("_ingestion_ts").desc(), F.col("_batch_id").desc())
    ok = ok.withColumn("_rn2", F.row_number().over(w2))
    accepted = ok.where("_rn2 = 1")
    n_sup = ok.where("_rn2 > 1").count()

    # 7. quarantine (rebuilt every run from all Bronze -> no duplicate growth on rerun)
    qcols = src_cols + META + ["reject_reason"]
    q = bad.select(*qcols).unionByName(dup.select(*qcols)).withColumn("_entity", F.lit(entity)) \
        .withColumn("_quarantined_at", F.current_timestamp())
    n_rej = q.count()
    delta_io.write_delta(spark, q, lp("quarantine", "invalid_records", entity), mode="overwrite", schema_policy="overwrite")

    # 8. typed Silver output + MERGE
    typed = []
    for col in src_cols:
        if col in c["drop"]:
            continue
        typed.append(F.col(f"_p_{col}").alias(col.lower()) if (col in c["ts"] or col in c["dates"] or col in c["nums"])
                     else F.col(col).alias(col.lower()))
    s = accepted.select("record_key", *typed, *[F.col(m) for m in META]).withColumn("_silver_ts", F.current_timestamp())
    n_acc = s.count()
    ins, upd = delta_io.merge_delta(spark, s, lp("silver", entity), "record_key")
    n_out = delta_io.count(spark, lp("silver", entity))
    control.log(spark, run_id, "silver", entity, n_in, n_acc, n_rej, n_sup, n_out,
                "SUCCESS", f"merge inserted={ins} updated={upd}")
    return dict(entity=entity, rows_in=n_in, accepted=n_acc, rejected=n_rej, superseded=n_sup, silver_rows=n_out,
                inserted=ins, updated=upd)


def run(spark, run_id):
    return [process_entity(spark, e, run_id) for e in ENTITIES]
