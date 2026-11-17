"""Assert week-two HDFS outputs reconcile with their inputs."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from casamove.batch.spatial import load_zones
from casamove.config import load_config


def run(config_path: str) -> dict:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    config = load_config(config_path)
    hdfs = config["hdfs"]
    spark = SparkSession.builder.appName("casamove-week2-verify").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        bronze = spark.read.parquet(hdfs["bronze_trips"])
        silver = spark.read.parquet(hdfs["silver_trips"])
        rejected = spark.read.parquet(hdfs["silver_rejections"])
        totals = spark.read.parquet(hdfs["gold_kpis"].rstrip("/") + "/zone_totals")
        root = Path(config_path).resolve().parent.parent
        zones, _ = load_zones(root / config["sources"]["arrondissement_boundaries"])
        expected_codes = {zone["code"] for zone in zones}
        bronze_count = bronze.count()
        silver_count = silver.count()
        rejected_count = rejected.count()
        distinct_trips = silver.select("trip_id").distinct().count()
        observed_codes = {row["zone_id"] for row in silver.select("zone_id").distinct().collect()}
        gold_total = totals.agg(F.sum("trip_count").alias("n")).first()["n"]
        if bronze_count == 0 or silver_count == 0:
            raise AssertionError("Bronze and Silver must contain trips")
        if bronze_count != silver_count + rejected_count:
            raise AssertionError("Silver and rejection totals do not reconcile with Bronze")
        if silver_count != distinct_trips:
            raise AssertionError("Silver contains duplicate TRIP_ID values")
        if not observed_codes.issubset(expected_codes):
            raise AssertionError("Silver contains an unknown arrondissement code")
        if gold_total != silver_count:
            raise AssertionError("Gold zone totals do not reconcile with Silver")
        result = {
            "status": "passed", "bronze_rows": bronze_count, "silver_rows": silver_count,
            "rejected_rows": rejected_count, "distinct_silver_trips": distinct_trips,
            "reference_zones": len(expected_codes), "observed_zones": len(observed_codes),
            "gold_zone_total": gold_total,
        }
        print(json.dumps(result, sort_keys=True), flush=True)
        return result
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description="Vérifier le jalon semaine 2")
    parser.add_argument("--config", default="/opt/casamove/config/casamove.yaml")
    run(parser.parse_args().config)


if __name__ == "__main__":
    main()
