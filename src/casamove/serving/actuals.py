"""Materialize the complete Gold demand grid for historical reporting."""

from __future__ import annotations

import argparse

from casamove.config import load_config
from casamove.serving.batch_predictions import validate_identifier


def ensure_actuals(host, port, keyspace, table):
    from cassandra.cluster import Cluster

    keyspace = validate_identifier(keyspace, "keyspace")
    table = validate_identifier(table, "table")
    cluster = Cluster([host], port=port)
    try:
        session = cluster.connect(keyspace)
        session.execute(f"""CREATE TABLE IF NOT EXISTS {table} (
            zone_id text, target_slot_start timestamp, demand bigint,
            PRIMARY KEY ((zone_id), target_slot_start))""")
    finally:
        cluster.shutdown()


def write_partition(rows, host, port, keyspace, table):
    from cassandra.cluster import Cluster
    from cassandra.concurrent import execute_concurrent_with_args

    cluster = Cluster([host], port=port)
    try:
        session = cluster.connect(keyspace)
        statement = session.prepare(
            f"INSERT INTO {table} (zone_id, target_slot_start, demand) VALUES (?, ?, ?)"
        )
        pending = []
        for row in rows:
            pending.append((row.zone_id, row.slot_start, row.demand))
            if len(pending) == 500:
                results = execute_concurrent_with_args(session, statement, pending, concurrency=8)
                if not all(success for success, _ in results):
                    raise RuntimeError("Cassandra Gold export failed")
                pending.clear()
        if pending:
            results = execute_concurrent_with_args(session, statement, pending, concurrency=8)
            if not all(success for success, _ in results):
                raise RuntimeError("Cassandra Gold export failed")
    finally:
        cluster.shutdown()


def publish_duration_stats(spark, config, host, port, keyspace, table):
    """Publish all-period duration estimates by arrondissement from accepted Silver trips."""
    from cassandra.cluster import Cluster
    from pyspark.sql import functions as F

    table = validate_identifier(table, "table")
    keyspace = validate_identifier(keyspace, "keyspace")
    silver = spark.read.parquet(config["hdfs"]["silver_trips"])
    stats = (silver.groupBy("zone_id")
             .agg(F.count("*").alias("trip_count"),
                  F.avg("duration_estimate_seconds").alias("mean_seconds"),
                  F.expr("percentile_approx(duration_estimate_seconds, 0.5, 10000)").alias("median_seconds"),
                  F.expr("percentile_approx(duration_estimate_seconds, 0.9, 10000)").alias("p90_seconds"),
                  F.min("duration_estimate_seconds").alias("min_seconds"),
                  F.max("duration_estimate_seconds").alias("max_seconds"))
             .collect())
    if len(stats) != config["project"]["expected_zone_count"]:
        raise ValueError("Duration statistics must cover all 16 arrondissements")
    cluster = Cluster([host], port=port)
    try:
        session = cluster.connect(keyspace)
        session.execute(f"""CREATE TABLE IF NOT EXISTS {table} (
            zone_id text PRIMARY KEY, trip_count bigint, mean_seconds double,
            median_seconds bigint, p90_seconds bigint, min_seconds bigint,
            max_seconds bigint)""")
        statement = session.prepare(f"""INSERT INTO {table}
            (zone_id, trip_count, mean_seconds, median_seconds, p90_seconds,
             min_seconds, max_seconds) VALUES (?, ?, ?, ?, ?, ?, ?)""")
        for row in stats:
            session.execute(statement, (row.zone_id, row.trip_count, row.mean_seconds,
                                        row.median_seconds, row.p90_seconds,
                                        row.min_seconds, row.max_seconds))
    finally:
        cluster.shutdown()
    print(f"Silver duration estimates materialized for {len(stats)} zones", flush=True)


def publish_rejection_stats(spark, config, host, port, keyspace, table, accepted):
    """Publish rejection counts without inventing an arrondissement for invalid trips."""
    from cassandra.cluster import Cluster
    from pyspark.sql import functions as F

    table = validate_identifier(table, "table")
    keyspace = validate_identifier(keyspace, "keyspace")
    rejected = spark.read.parquet(config["hdfs"]["silver_rejections"])
    counts = rejected.groupBy("rejection_reason").agg(F.count("*").alias("n")).collect()
    rejected_total = sum(row.n for row in counts)
    total = accepted + rejected_total
    if total <= 0:
        raise ValueError("Silver quality report has no source records")
    cluster = Cluster([host], port=port)
    try:
        session = cluster.connect(keyspace)
        session.execute(f"""CREATE TABLE IF NOT EXISTS {table} (
            reason text PRIMARY KEY, rejected_count bigint, total_count bigint,
            accepted_count bigint)""")
        statement = session.prepare(f"""INSERT INTO {table}
            (reason, rejected_count, total_count, accepted_count) VALUES (?, ?, ?, ?)""")
        for row in counts:
            session.execute(statement, (row.rejection_reason, row.n, total, accepted))
    finally:
        cluster.shutdown()
    print(f"Silver quality: {accepted} accepted, {rejected_total} rejected", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Publier les comptages Gold dans Cassandra")
    parser.add_argument("--config", default="/opt/casamove/config/casamove.yaml")
    parser.add_argument("--cassandra-host", default="cassandra")
    args = parser.parse_args()
    config = load_config(args.config)
    serving = config["serving"]
    table = serving.get("actuals_table", "demand_actuals")
    ensure_actuals(args.cassandra_host, serving["cassandra_port"], serving["keyspace"], table)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("casamove-reporting-actuals").getOrCreate()
    try:
        grid = spark.read.parquet(config["hdfs"]["gold_demand"])
        grid.select("zone_id", "slot_start", "demand").repartition(4, "zone_id").foreachPartition(
            lambda rows: write_partition(rows, args.cassandra_host, serving["cassandra_port"],
                                         serving["keyspace"], table)
        )
        print("Gold demand grid materialized in Cassandra", flush=True)
        publish_duration_stats(spark, config, args.cassandra_host, serving["cassandra_port"],
                               serving["keyspace"],
                               serving.get("duration_stats_table", "trip_duration_stats"))
        accepted = spark.read.parquet(config["hdfs"]["silver_trips"]).count()
        publish_rejection_stats(spark, config, args.cassandra_host, serving["cassandra_port"],
                                serving["keyspace"],
                                serving.get("rejection_stats_table", "trip_rejection_stats"),
                                accepted)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
