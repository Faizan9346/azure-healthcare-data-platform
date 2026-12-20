"""Entry point:  python -m src.run_pipeline --stages bronze,silver,gold,reports"""
import argparse, json, uuid
from datetime import datetime, timezone
from .common import get_spark, LAKE_ROOT


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stages", default="bronze,silver,gold,reports")
    ap.add_argument("--run-id", default=None)
    a = ap.parse_args()
    run_id = a.run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    spark = get_spark()
    stages = a.stages.split(",")
    print(f"run_id={run_id} lake={LAKE_ROOT} stages={stages}")
    if "bronze" in stages:
        from .ingestion import bronze
        print("bronze rows ingested:", json.dumps(bronze.run(spark, run_id)))
    if "silver" in stages:
        from .transformation import silver
        for r in silver.run(spark, run_id):
            print("silver", r)
    if "gold" in stages:
        from .transformation import gold
        print("gold", gold.build(spark, run_id))
    if "reports" in stages:
        from .reporting import run_reports
        print("reports", run_reports.run(spark))


if __name__ == "__main__":
    main()
