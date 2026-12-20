"""Control-plane tables: ingestion watermarks and pipeline run logs (Delta, under control/)."""
from datetime import datetime, timezone
from pyspark.sql import types as T
from . import delta_io
from .common import lp

WM_PATH = lambda: lp("control", "ingestion_watermarks")
LOG_PATH = lambda: lp("control", "pipeline_run_logs")

WM_SCHEMA = T.StructType([T.StructField(n, t) for n, t in [
    ("entity", T.StringType()), ("file_path", T.StringType()), ("file_size", T.LongType()),
    ("file_mtime", T.LongType()), ("batch_id", T.StringType()), ("rows", T.LongType()),
    ("status", T.StringType()), ("ingested_at", T.TimestampType())]])

LOG_SCHEMA = T.StructType([T.StructField(n, t) for n, t in [
    ("run_id", T.StringType()), ("logged_at", T.TimestampType()), ("layer", T.StringType()),
    ("entity", T.StringType()), ("rows_in", T.LongType()), ("rows_accepted", T.LongType()),
    ("rows_rejected", T.LongType()), ("rows_superseded", T.LongType()), ("rows_out", T.LongType()),
    ("status", T.StringType()), ("detail", T.StringType())]])


def seen_files(spark):
    df = delta_io.read_delta(spark, WM_PATH())
    if df is None:
        return set()
    return {(r.file_path, r.file_size, r.file_mtime) for r in df.where("status = 'SUCCESS'").collect()}


def record_files(spark, rows):
    if rows:
        delta_io.write_delta(spark, spark.createDataFrame(rows, WM_SCHEMA), WM_PATH(), mode="append")


def log(spark, run_id, layer, entity, rows_in=None, accepted=None, rejected=None, superseded=None,
        rows_out=None, status="SUCCESS", detail=""):
    row = (run_id, datetime.now(timezone.utc), layer, entity, rows_in, accepted, rejected,
           superseded, rows_out, status, detail)
    delta_io.write_delta(spark, spark.createDataFrame([row], LOG_SCHEMA), LOG_PATH(), mode="append")
