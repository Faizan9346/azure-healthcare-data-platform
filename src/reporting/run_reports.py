"""Executes sql/reporting_queries.sql against Gold + control tables; writes CSV evidence."""
import re
from pathlib import Path
from pyspark.sql import functions as F
from .. import delta_io
from ..common import REPO, lp, ENTITIES

GOLD = ["dim_patient", "dim_provider", "fact_encounter", "fact_observation", "fact_medication", "healthcare_kpis"]


def run(spark, out_dir=None):
    out = Path(out_dir or REPO / "docs" / "test_evidence"); out.mkdir(parents=True, exist_ok=True)
    for g in GOLD:
        delta_io.read_delta(spark, lp("gold", g)).createOrReplaceTempView(g)
    delta_io.read_delta(spark, lp("control", "pipeline_run_logs")).createOrReplaceTempView("pipeline_run_logs")
    qs = [delta_io.read_delta(spark, lp("quarantine", "invalid_records", e)) for e in ENTITIES]
    qs = [q.select(F.col("_entity").alias("entity"), "reject_reason") for q in qs if q is not None]
    allq = qs[0]
    for q in qs[1:]:
        allq = allq.unionByName(q)
    allq.createOrReplaceTempView("quarantine_all")
    sql = (REPO / "sql" / "reporting_queries.sql").read_text()
    results = {}
    for m in re.finditer(r"-- name: (\w+)\n(.*?);\s*(?=\n-- name:|\Z)", sql, re.S):
        name, body = m.group(1), m.group(2)
        df = spark.sql(body)
        df.toPandas().to_csv(out / f"report_{name}.csv", index=False)
        results[name] = df.count()
    return results
