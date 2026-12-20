"""Delta I/O abstraction.

* On Databricks  -> native Spark Delta (df.write.format("delta"), DeltaTable.merge).
* Locally        -> delta-rs (`deltalake` package) behind the same function signatures. Used because the
                    Delta Spark jars are fetched from Maven, which is not always reachable.
Transformations are always PySpark; only the table read/write/merge calls differ.
"""
import os
from pyspark.sql import DataFrame, SparkSession

ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ


def _local(path):
    return "://" not in path


def exists(spark, path):
    if _local(path):
        return os.path.isdir(os.path.join(path, "_delta_log"))
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, path)


def read_delta(spark: SparkSession, path: str):
    """Return a Spark DataFrame, or None if the table does not exist yet."""
    if not exists(spark, path):
        return None
    if ON_DATABRICKS or not _local(path):
        return spark.read.format("delta").load(path)
    from deltalake import DeltaTable
    return spark.createDataFrame(DeltaTable(path).to_pyarrow_table())   # Arrow keeps the schema, even for 0 rows


def write_delta(spark, df: DataFrame, path: str, mode="overwrite", schema_policy=None):
    """schema_policy: None (strict) | 'merge' (add new columns on append) | 'overwrite' (replace schema)."""
    if ON_DATABRICKS or not _local(path):
        w = df.write.format("delta").mode(mode)
        if schema_policy == "merge":
            w = w.option("mergeSchema", "true")
        if schema_policy == "overwrite":
            w = w.option("overwriteSchema", "true")
        w.save(path)
        return
    from deltalake import write_deltalake
    if _local(path):
        os.makedirs(path, exist_ok=True)
    kw = {"schema_mode": schema_policy} if schema_policy else {}
    write_deltalake(path, df.toArrow(), mode=mode, **kw)


def merge_delta(spark, df: DataFrame, path: str, key: str):
    """Idempotent upsert on `key`; matched rows are only rewritten if the incoming row is newer. Creates the table on first call. Returns (inserted, updated)."""
    if not exists(spark, path):
        write_delta(spark, df, path, mode="overwrite")
        return df.count(), 0
    cols = df.columns
    if ON_DATABRICKS or not _local(path):
        from delta.tables import DeltaTable
        (DeltaTable.forPath(spark, path).alias("t")
         .merge(df.alias("s"), f"t.{key} = s.{key}")
         .whenMatchedUpdateAll("s._ingestion_ts > t._ingestion_ts").whenNotMatchedInsertAll().execute())
        return None, None
    from deltalake import DeltaTable
    m = (DeltaTable(path).merge(df.toArrow(), f"t.{key} = s.{key}", source_alias="s", target_alias="t")
         .when_matched_update({c: f"s.{c}" for c in cols}, predicate="s._ingestion_ts > t._ingestion_ts")
         .when_not_matched_insert({c: f"s.{c}" for c in cols}).execute())
    return m.get("num_target_rows_inserted"), m.get("num_target_rows_updated")


def count(spark, path):
    df = read_delta(spark, path)
    return 0 if df is None else df.count()
