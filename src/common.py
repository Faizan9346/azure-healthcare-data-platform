"""Shared config + Spark session. Local mode by default; set LAKE_ROOT to an abfss:// path on Databricks."""
import os
from pathlib import Path
from pyspark.sql import SparkSession

REPO = Path(__file__).resolve().parents[1]
LAKE_ROOT = os.environ.get("LAKE_ROOT", str(REPO / "data" / "lake"))
LANDING_ROOT = os.environ.get("LANDING_ROOT", str(REPO / "data" / "landing"))

# Load order matters: parents before children (referential checks read Silver parents).
ENTITIES = ["organizations", "providers", "patients", "encounters",
            "conditions", "observations", "medications", "procedures"]


def lp(*parts):
    """Lake path helper: lp('silver','patients')"""
    return "/".join([LAKE_ROOT.rstrip("/"), *parts])


def get_spark(app="healthcare-platform"):
    """Databricks: reuse the cluster session (Delta built in). Local: plain Spark; Delta tables go through
    delta-rs in src/delta_io.py (no Maven download needed)."""
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return SparkSession.builder.getOrCreate()
    spark = (SparkSession.builder.appName(app).master("local[2]")
             .config("spark.sql.shuffle.partitions", "4").config("spark.driver.memory", "2g")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
