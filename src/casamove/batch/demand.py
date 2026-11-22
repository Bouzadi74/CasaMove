"""Build the complete UTC demand grid and the chronologically split ML table."""

from __future__ import annotations

import argparse
import csv
import math
from datetime import datetime, timedelta
from pathlib import Path

from casamove.batch.spatial import load_zones
from casamove.config import load_config
from casamove.data_validation import CASABLANCA_COMMUNE_CODE

STATIC_FIELDS = ("population_2024", "households_2024", "area_km2", "density_per_km2")
STATIC_SOURCE_FIELDS = {
    "population_2024": "population_2024",
    "households_2024": "households_2024",
    "area_km2": "area_km2",
    "density_per_km2": "density_2024",
}


def demand_settings(config):
    project = config["project"]
    start = datetime.fromisoformat(project["demand_start_utc"])
    end = datetime.fromisoformat(project["demand_end_utc"])
    minutes = project["slot_minutes"]
    step = timedelta(minutes=minutes)
    epoch = datetime(1970, 1, 1)
    if minutes != 30 or not epoch <= start < end or (start - epoch) % step or (end - epoch) % step:
        raise ValueError("Expected increasing UTC bounds aligned to 30-minute slots")
    return start, end, minutes


def month_boundary(start, months):
    year, month = divmod(start.month - 1 + months, 12)
    return start.replace(year=start.year + year, month=month + 1)


def split_boundaries(config):
    start, end, _ = demand_settings(config)
    ml = config["ml"]
    months = [ml[name] for name in ("train_months", "validation_months", "test_months")]
    if (
        start.day != 1 or start != datetime.combine(start.date(), datetime.min.time())
        or min(months) < 1 or month_boundary(start, sum(months)) != end
    ):
        raise ValueError("ML splits must cover the configured demand period in whole UTC months")
    return month_boundary(start, months[0]), month_boundary(start, sum(months[:2]))


def reference_codes(config, root):
    zones, _ = load_zones(
        root / config["sources"]["arrondissement_boundaries"],
        expected_count=config["project"]["expected_zone_count"],
    )
    return {zone["code"] for zone in zones}


def build_grid(spark, silver, codes, start, end, minutes):
    from pyspark.sql import functions as F

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    zones = spark.range(1).select(F.explode(F.array(*map(F.lit, sorted(codes)))).alias("zone_id"))
    zones.createOrReplaceTempView("demand_zone_reference")
    silver.createOrReplaceTempView("demand_silver_input")
    return spark.sql(f"""
        WITH slots AS (
            SELECT explode(sequence(
                TIMESTAMP '{start}', TIMESTAMP '{end}' - INTERVAL {minutes} MINUTES,
                INTERVAL {minutes} MINUTES
            )) AS slot_start
        ), trip_counts AS (
            SELECT zone_id, slot_start, count(*) AS demand
            FROM demand_silver_input
            WHERE slot_start >= TIMESTAMP '{start}' AND slot_start < TIMESTAMP '{end}'
            GROUP BY zone_id, slot_start
        )
        SELECT z.zone_id, s.slot_start, coalesce(t.demand, 0L) AS demand
        FROM demand_zone_reference z CROSS JOIN slots s
        LEFT JOIN trip_counts t ON z.zone_id = t.zone_id AND s.slot_start = t.slot_start
    """)


def load_static_values(path, codes):
    """Read the source CSV while preserving the stable ML feature names."""
    rows = {}
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames:
            raise ValueError("Missing arrondissement attribute CSV header")
        key = "zone_id" if "zone_id" in reader.fieldnames else "code"
        required = {key, *STATIC_SOURCE_FIELDS.values()}
        if not required.issubset(reader.fieldnames):
            raise ValueError(f"Missing fields in {path}: {required - set(reader.fieldnames)}")
        for row in reader:
            if "commune_code" in row and row["commune_code"] != CASABLANCA_COMMUNE_CODE:
                continue
            code = row[key].strip()
            if code in rows or code not in codes:
                raise ValueError(f"Duplicate or unknown arrondissement attribute code: {code!r}")
            values = tuple(float(row[STATIC_SOURCE_FIELDS[field]]) for field in STATIC_FIELDS)
            if any(not math.isfinite(value) or value < 0 for value in values):
                raise ValueError(f"Invalid arrondissement attributes for {code}")
            rows[code] = values
    if rows.keys() != codes:
        raise ValueError(f"Missing arrondissement attributes for {codes - rows.keys()}")
    return rows


def read_static_attributes(spark, path, codes):
    from pyspark.sql import functions as F

    rows = load_static_values(path, codes)
    records = [
        F.struct(F.lit(code).alias("zone_id"),
                 *(F.lit(value).alias(field) for field, value in zip(STATIC_FIELDS, values)))
        for code, values in sorted(rows.items())
    ]
    return spark.range(1).select(F.explode(F.array(*records)).alias("record")).select("record.*")


def build_inference_features(grid, attributes, config):
    """Compute causal features, including the newest completed slot without a label."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    project = config["project"]
    minutes = project["slot_minutes"]
    window = Window.partitionBy("zone_id").orderBy("slot_start")
    daily_slots = 24 * 60 // minutes
    local_time = F.from_utc_timestamp("slot_start", project["source_timezone"])
    target_slot = F.expr(f"slot_start + INTERVAL {minutes} MINUTES")
    rolling = window.rowsBetween(-3, 0)

    return (
        grid.withColumn("lag_1", F.lag("demand", 1).over(window))
        .withColumn("lag_48", F.lag("demand", daily_slots).over(window))
        .withColumn("lag_336", F.lag("demand", 7 * daily_slots).over(window))
        .withColumn("mean_4", F.when(F.count("demand").over(rolling) == 4, F.avg("demand").over(rolling)))
        .withColumn("calendar_month", F.month(local_time))
        .withColumn("calendar_day_of_week", F.dayofweek(local_time))
        .withColumn("calendar_slot", F.hour(local_time) * (60 // minutes) + F.floor(F.minute(local_time) / minutes))
        .withColumn("target_slot_start", target_slot)
        .join(F.broadcast(attributes), "zone_id", "left")
    )


def build_features(grid, attributes, config):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    label = config["project"]["target_column"]
    train_end, validation_end = split_boundaries(config)
    window = Window.partitionBy("zone_id").orderBy("slot_start")
    labelled = grid.withColumn(label, F.lead("demand").over(window))
    target_slot = F.col("target_slot_start")
    return (
        build_inference_features(labelled, attributes, config)
        .where(F.col(label).isNotNull())
        .withColumn(
            "split",
            F.when(target_slot < F.lit(str(train_end)).cast("timestamp"), "train")
            .when(target_slot < F.lit(str(validation_end)).cast("timestamp"), "validation")
            .otherwise("test"),
        )
    )


def run(stage, config_path):
    from pyspark.sql import SparkSession

    config = load_config(config_path)
    root = Path(config_path).resolve().parent.parent
    hdfs = config["hdfs"]
    codes = reference_codes(config, root)
    spark = SparkSession.builder.appName(f"casamove-{stage.lower()}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        if stage == "Grid":
            silver = spark.read.parquet(hdfs["silver_trips"])
            grid = build_grid(spark, silver, codes, *demand_settings(config))
            grid.write.mode("overwrite").parquet(hdfs["gold_demand"])
        else:
            grid = spark.read.parquet(hdfs["gold_demand"])
            attributes = read_static_attributes(
                spark, root / config["sources"]["arrondissement_attributes"], codes
            )
            build_features(grid, attributes, config).write.mode("overwrite").parquet(hdfs["ml_features"])
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("Grid", "Features"))
    parser.add_argument("--config", default="config/casamove.yaml")
    args = parser.parse_args()
    run(args.stage, args.config)
