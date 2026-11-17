"""Build the audited Silver trip table from Bronze Parquet."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from casamove.batch.spatial import load_zones, map_origin
from casamove.config import load_config


def classify_trips(bronze, source_bbox, zones, target_bbox, slot_minutes=30):
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    from pyspark.sql.window import Window

    result_type = T.StructType(
        [
            T.StructField("longitude", T.DoubleType()),
            T.StructField("latitude", T.DoubleType()),
            T.StructField("zone_id", T.StringType()),
            T.StructField("error", T.StringType()),
        ]
    )

    @F.udf(result_type)
    def assign(point):
        if point is None or len(point) != 2:
            return None, None, None, "invalid_coordinate"
        return map_origin(point[0], point[1], source_bbox, zones, target_bbox)

    ranked = bronze.withColumn(
        "_rank",
        F.row_number().over(
            Window.partitionBy("trip_id").orderBy("kafka_partition", "kafka_offset")
        ),
    )
    classified = ranked.withColumn("origin", F.element_at("polyline", 1)).withColumn(
        "mapped", assign(F.col("origin"))
    )
    reason = (
        F.when(F.col("trip_id").isNull() | (F.trim("trip_id") == ""), "invalid_trip_id")
        .when(F.col("_rank") > 1, "duplicate_trip_id")
        .when(F.col("missing_data") == True, "missing_data")
        .when(F.col("event_time").isNull(), "invalid_timestamp")
        .when(F.col("polyline").isNull(), "invalid_polyline")
        .when(F.size("polyline") < 2, "short_polyline")
        .when(F.col("mapped.error").isNotNull(), F.col("mapped.error"))
    )
    slot_seconds = slot_minutes * 60
    return classified.withColumn("rejection_reason", reason).withColumn(
        "slot_start",
        F.from_unixtime(
            F.floor(F.col("event_timestamp") / slot_seconds) * slot_seconds
        ).cast("timestamp"),
    )


def run(config_path: str | None = None) -> dict:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    config = load_config(config_path)
    hdfs = config["hdfs"]
    project_root = Path(config_path or "config/casamove.yaml").resolve().parent.parent
    boundaries = project_root / config["sources"]["arrondissement_boundaries"]
    zones, target_bbox = load_zones(
        boundaries, expected_count=config["project"]["expected_zone_count"]
    )
    source_bbox = tuple(config["spatial_mapping"]["porto_bbox"])
    spark = SparkSession.builder.appName("casamove-prepare-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        bronze = spark.read.parquet(hdfs["bronze_trips"])
        classified = classify_trips(
            bronze, source_bbox, zones, target_bbox, config["project"]["slot_minutes"]
        ).cache()
        counts = {row["rejection_reason"] or "accepted": row["count"] for row in
                  classified.groupBy("rejection_reason").count().collect()}
        total = sum(counts.values())
        if not total:
            raise ValueError("Bronze input is empty")
        accepted = classified.filter(F.col("rejection_reason").isNull())
        accepted.select(
            "trip_id", "taxi_id", "call_type", "event_timestamp", "event_time", "slot_start",
            F.col("origin")[0].alias("origin_longitude"),
            F.col("origin")[1].alias("origin_latitude"),
            F.col("mapped.longitude").alias("mapped_longitude"),
            F.col("mapped.latitude").alias("mapped_latitude"),
            F.col("mapped.zone_id").alias("zone_id"),
            F.size("polyline").alias("trajectory_points"),
            ((F.size("polyline") - 1) * 15).alias("duration_estimate_seconds"),
            "kafka_partition", "kafka_offset",
        ).write.mode("overwrite").parquet(hdfs["silver_trips"])
        classified.filter(F.col("rejection_reason").isNotNull()).select(
            "trip_id", "rejection_reason", "kafka_partition", "kafka_offset"
        ).write.mode("overwrite").parquet(hdfs["silver_rejections"])
        report = {"input_rows": total, "accepted_rows": counts.get("accepted", 0),
                  "rejections": {key: {"count": value, "rate": value / total}
                                 for key, value in sorted(counts.items()) if key != "accepted"}}
        print(json.dumps(report, sort_keys=True), flush=True)
        classified.unpersist()
        return report
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description="Préparer les courses Silver")
    parser.add_argument("--config", default="/opt/casamove/config/casamove.yaml")
    args = parser.parse_args()
    if not Path(args.config).is_file():
        parser.error(f"Configuration introuvable: {args.config}")
    run(args.config)


if __name__ == "__main__":
    main()
