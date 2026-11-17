"""Verify persisted Week 3–4 artifacts and print evidence for the handoff."""

import argparse
import json
from pathlib import Path

from casamove.batch.demand import (
    STATIC_FIELDS,
    build_features,
    build_grid,
    demand_settings,
    read_static_attributes,
    reference_codes,
    split_boundaries,
)
from casamove.config import load_config


def require(condition, message):
    if not condition:
        raise ValueError(message)


def verify_silver(spark, hdfs, codes, bounds):
    from pyspark.sql import functions as F

    bronze = spark.read.parquet(hdfs["bronze_trips"])
    silver = spark.read.parquet(hdfs["silver_trips"])
    rejections = spark.read.parquet(hdfs["silver_rejections"])
    bronze_rows = bronze.count()
    start, end, _ = bounds
    stats = silver.agg(
        F.count("*").alias("rows"),
        F.countDistinct("trip_id").alias("distinct_trips"),
        F.collect_set("zone_id").alias("observed_zones"),
        F.count("zone_id").alias("zoned_rows"),
        F.min("event_time").cast("string").alias("first_trip_utc"),
        F.max("event_time").cast("string").alias("last_trip_utc"),
        F.count("event_time").alias("timed_rows"),
    ).first().asDict()
    reject_counts = {row[0]: row[1] for row in rejections.groupBy("rejection_reason").count().collect()}
    require(stats["rows"] > 0 and stats["rows"] == stats["distinct_trips"], "Invalid Silver TRIP_IDs")
    require(stats["rows"] == stats.pop("zoned_rows") and set(stats["observed_zones"]) <= codes,
            "Invalid Silver zone")
    require(stats["rows"] == stats.pop("timed_rows") and
            str(start) <= stats["first_trip_utc"] <= stats["last_trip_utc"] < str(end),
            "Silver period mismatch")
    require(bronze_rows == stats["rows"] + sum(reject_counts.values()), "Bronze/Silver mismatch")

    rejected_path = spark._jvm.org.apache.hadoop.fs.Path(hdfs["rejected_json"])
    fs = rejected_path.getFileSystem(spark._jsc.hadoopConfiguration())
    json_rejects = {}
    if fs.exists(rejected_path):
        invalid = spark.read.parquet(hdfs["rejected_json"])
        json_rejects = {row[0]: row[1] for row in invalid.groupBy("json_error").count().collect()}
    kafka_rows = bronze_rows + sum(json_rejects.values())
    return dict(stats, reference_zones=len(codes), bronze_rows=bronze_rows, archived_kafka_rows=kafka_rows,
                silver_rejections={key: {"count": count, "rate": count / bronze_rows}
                                   for key, count in reject_counts.items()},
                bronze_rejections={key: {"count": count, "rate": count / kafka_rows}
                                   for key, count in json_rejects.items()})


def require_same_rows(actual, expected, message):
    require(set(actual.dtypes) == set(expected.dtypes), f"{message}: schema mismatch")
    actual = actual.select(*expected.columns)
    require(not actual.exceptAll(expected).limit(1).count() and
            not expected.exceptAll(actual).limit(1).count(), message)


def verify_grid(spark, hdfs, codes, bounds):
    from pyspark.sql import functions as F

    grid = spark.read.parquet(hdfs["gold_demand"])
    silver = spark.read.parquet(hdfs["silver_trips"])
    start, end, minutes = bounds
    expected = build_grid(spark, silver, codes, *bounds)
    require_same_rows(grid, expected, "Gold grid does not match reference zone/slot trip counts")
    stats = grid.agg(
        F.count("*").alias("rows"),
        F.sum("demand").alias("trip_total"),
        F.count(F.when(F.col("demand") == 0, 1)).alias("zero_demand_rows"),
    ).first().asDict()
    slots = int((end - start).total_seconds()) // (minutes * 60)
    accepted = silver.where((F.col("slot_start") >= F.lit(str(start))) &
                            (F.col("slot_start") < F.lit(str(end)))).count()
    require(stats["trip_total"] == accepted, "Gold/Silver totals differ")
    require(stats["rows"] == len(codes) * slots and stats["zero_demand_rows"] > 0,
            "Unexpected Gold size or zero-demand count")
    return dict(stats, zones=len(codes), slots=slots, expected_rows=len(codes) * slots,
                duplicate_keys=0, start_utc=start, end_exclusive_utc=end, timezone="UTC")


def verify_features(spark, config, root, codes):
    from pyspark.sql import functions as F

    hdfs = config["hdfs"]
    grid = spark.read.parquet(hdfs["gold_demand"])
    features = spark.read.parquet(hdfs["ml_features"])
    attributes = read_static_attributes(spark, root / config["sources"]["arrondissement_attributes"], codes)
    require_same_rows(features, build_features(grid, attributes, config), "Features differ from contract")
    label = config["project"]["target_column"]
    target_grid = grid.select("zone_id", F.col("slot_start").alias("target_slot_start"),
                              F.col("demand").alias("observed_target"))
    bad_labels = features.join(target_grid, ["zone_id", "target_slot_start"], "left").where(
        F.col("observed_target").isNull() | (F.col(label) != F.col("observed_target"))
    )
    require(not bad_labels.limit(1).count(), "A target does not match its next UTC slot")
    features.printSchema()
    features.select("zone_id", "slot_start", "demand", "lag_1", "mean_4", label).orderBy(
        "zone_id", "slot_start"
    ).show(8, truncate=False)
    stats = features.agg(
        F.count("*").alias("rows"),
        *[F.count(F.when(F.col(name).isNull(), 1)).alias(name)
          for name in ("lag_1", "lag_48", "lag_336", "mean_4", *STATIC_FIELDS)],
    ).first().asDict()
    rows = stats.pop("rows")
    require(rows > 0 and rows == grid.count() - len(codes), "Wrong number of eligible ML rows")
    splits = features.groupBy("split").agg(
        F.count("*").alias("rows"),
        F.min("target_slot_start").cast("string").alias("first_target_utc"),
        F.max("target_slot_start").cast("string").alias("last_target_utc"),
    ).collect()
    require({row["split"] for row in splits} == {"train", "validation", "test"}, "Missing ML split")
    return {"rows": rows, "target_split_boundaries_utc": split_boundaries(config),
            "splits": [row.asDict() for row in sorted(splits, key=lambda row: row["first_target_utc"])],
            "missing_rates": {key: value / rows for key, value in stats.items()}}


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser()
    parser.add_argument("section", choices=("Silver", "Grid", "Features", "All"))
    parser.add_argument("--config", default="config/casamove.yaml")
    args = parser.parse_args()
    config = load_config(args.config)
    root = Path(args.config).resolve().parent.parent
    hdfs = config["hdfs"]
    codes = reference_codes(config, root)
    bounds = demand_settings(config)
    spark = SparkSession.builder.appName("casamove-verify-week3").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        checks = {
            "Silver": lambda: verify_silver(spark, hdfs, codes, bounds),
            "Grid": lambda: verify_grid(spark, hdfs, codes, bounds),
            "Features": lambda: verify_features(spark, config, root, codes),
        }
        for section, check in checks.items():
            if args.section in (section, "All"):
                print(json.dumps({"section": section, "status": "passed", **check()}, default=str), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
