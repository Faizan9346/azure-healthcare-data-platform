"""Bronze: incremental, file-arrival-tracked ingestion. Source columns kept verbatim (all strings)
plus _source_file, _ingestion_ts, _batch_id. A file is ingested once per (path,size,mtime)."""
import os, shutil
from datetime import datetime, timezone
from pyspark.sql import functions as F
from .. import delta_io, control
from ..common import lp, LANDING_ROOT, ENTITIES


def _is_local(path):
    return "://" not in path


def list_files(spark, folder):
    if _is_local(folder):          # plain Python: avoids Hadoop native libs (winutils) on Windows
        if not os.path.isdir(folder):
            return []
        return sorted((os.path.join(folder, f.name), f.stat().st_size, int(f.stat().st_mtime * 1000))
                      for f in os.scandir(folder) if f.is_file() and f.name.lower().endswith(".csv"))
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(folder)
    fs = p.getFileSystem(conf)
    if not fs.exists(p):
        return []
    return sorted((s.getPath().toString(), s.getLen(), s.getModificationTime())
                  for s in fs.listStatus(p) if s.isFile() and s.getPath().getName().lower().endswith(".csv"))


def read_csv_as_strings(spark, path):
    if _is_local(path):            # pandas reader: verbatim strings, no Hadoop file API involved
        import pandas as pd
        from pyspark.sql import types as T
        pdf = pd.read_csv(path, dtype=str, keep_default_na=False)
        schema = T.StructType([T.StructField(c, T.StringType()) for c in pdf.columns])
        return spark.createDataFrame(pdf.values.tolist(), schema)
    return (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
            .option("inferSchema", False).csv(path))


def ingest_entity(spark, entity, run_id):
    seen = control.seen_files(spark)
    new = [f for f in list_files(spark, f"{LANDING_ROOT}/{entity}") if f not in seen]
    if not new:
        control.log(spark, run_id, "bronze", entity, 0, 0, 0, 0, delta_io.count(spark, lp("bronze", entity, "delta")),
                    "SKIPPED", "no new files")
        return 0
    wm, total = [], 0
    for path, size, mtime in new:
        try:
            df = read_csv_as_strings(spark, path)                    # everything stays a string
            df = (df.withColumn("_source_file", F.lit(path)).withColumn("_ingestion_ts", F.current_timestamp())
                  .withColumn("_batch_id", F.lit(run_id)))
            n = df.count()
            delta_io.write_delta(spark, df, lp("bronze", entity, "delta"), mode="append", schema_policy="merge")
            local = path
            if os.path.exists(local) and "://" not in lp("bronze"):   # preserve original file (local mode)
                dst = os.path.join(lp("bronze", entity, "raw", run_id)); os.makedirs(dst, exist_ok=True)
                shutil.copy2(local, dst)
            wm.append((entity, path, size, mtime, run_id, n, "SUCCESS", datetime.now(timezone.utc)))
            total += n
        except Exception as e:                       # failure path: log, do NOT mark file as ingested
            control.log(spark, run_id, "bronze", entity, status="FAILED", detail=f"{path}: {str(e)[:300]}")
            raise
    control.record_files(spark, wm)
    control.log(spark, run_id, "bronze", entity, total, total, 0, 0,
                delta_io.count(spark, lp("bronze", entity, "delta")), "SUCCESS", f"{len(new)} file(s)")
    return total


def run(spark, run_id):
    return {e: ingest_entity(spark, e, run_id) for e in ENTITIES}
