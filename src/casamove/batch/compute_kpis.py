"""Compute reproducible Spark SQL indicators from accepted Silver trips."""

from __future__ import annotations

import argparse
import json

from casamove.config import load_config


def run(config_path: str) -> dict:
    from pyspark.sql import SparkSession

    config = load_config(config_path)
    hdfs = config["hdfs"]
    spark = SparkSession.builder.appName("casamove-week2-kpis").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        trips = spark.read.parquet(hdfs["silver_trips"])
        if not trips.take(1):
            raise ValueError("Silver input is empty")
        trips.createOrReplaceTempView("silver_trips")
        statements = {
            "zone_week": """SELECT zone_id, date_trunc('week', event_time) AS week_start,
                count(*) AS trip_count FROM silver_trips
                GROUP BY zone_id, date_trunc('week', event_time)""",
            "zone_hour_day": """SELECT zone_id, dayofweek(event_time) AS day_of_week,
                hour(event_time) AS hour_of_day, count(*) AS trip_count
                FROM silver_trips GROUP BY zone_id, dayofweek(event_time), hour(event_time)""",
            "call_type": """SELECT zone_id, call_type, count(*) AS trip_count
                FROM silver_trips GROUP BY zone_id, call_type""",
            "zone_totals": """SELECT zone_id, count(*) AS trip_count,
                avg(duration_estimate_seconds) AS estimated_mean_duration_seconds
                FROM silver_trips GROUP BY zone_id""",
            "day_type": """SELECT CASE WHEN dayofweek(event_time) IN (1, 7) THEN 'weekend'
                WHEN dayofweek(event_time) = 6 THEN 'friday' ELSE 'weekday' END AS day_group,
                hour(event_time) AS hour_of_day, count(*) AS trip_count
                FROM silver_trips GROUP BY 1, 2""",
        }
        base = hdfs["gold_kpis"].rstrip("/")
        for name, query in statements.items():
            spark.sql(query).write.mode("overwrite").parquet(f"{base}/{name}")
        top = [row.asDict() for row in spark.read.parquet(f"{base}/zone_totals")
               .orderBy("trip_count", ascending=False).limit(3).collect()]
        result = {"silver_rows": trips.count(), "zone_count": trips.select("zone_id").distinct().count(),
                  "top_3_zones": top, "outputs": list(statements)}
        print(json.dumps(result, sort_keys=True), flush=True)
        return result
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description="Calculer les KPI Spark SQL")
    parser.add_argument("--config", default="/opt/casamove/config/casamove.yaml")
    args = parser.parse_args()
    run(args.config)


if __name__ == "__main__":
    main()
