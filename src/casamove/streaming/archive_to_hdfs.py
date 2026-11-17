"""Archive CasaMove Kafka trip events to the HDFS Bronze layer.

The job uses one Structured Streaming query and one checkpoint. Each micro-batch is
split between parseable events and rejected JSON records so that malformed input is
measured instead of being silently discarded.
"""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Callable, Sequence
from typing import Any, Optional

APP_NAME = "casamove-bronze-archive"
QUERY_NAME = "casamove_bronze_archive"

DEFAULT_BOOTSTRAP_SERVERS = "kafka:19092"
DEFAULT_TOPIC = "casamove.raw.trips"
DEFAULT_OUTPUT = "hdfs://namenode:9000/casamove/bronze/trips"
DEFAULT_REJECTED_OUTPUT = "hdfs://namenode:9000/casamove/bronze/rejected-json"
DEFAULT_CHECKPOINT = "hdfs://namenode:9000/casamove/checkpoints/bronze-archive"
DEFAULT_TRIGGER_INTERVAL = "30 seconds"

EVENT_FIELD_NAMES = (
    "schema_version",
    "trip_id",
    "event_timestamp",
    "event_time_utc",
    "taxi_id",
    "call_type",
    "origin_call",
    "origin_stand",
    "day_type",
    "missing_data",
    "polyline",
    "ingested_at_utc",
)


def build_event_schema() -> Any:
    """Return the explicit schema for events emitted by the Porto producer."""
    from pyspark.sql.types import (
        ArrayType,
        BooleanType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    coordinate = ArrayType(DoubleType(), containsNull=False)
    polyline = ArrayType(coordinate, containsNull=False)

    return StructType(
        [
            StructField("schema_version", IntegerType(), nullable=True),
            StructField("trip_id", StringType(), nullable=True),
            StructField("event_timestamp", LongType(), nullable=True),
            StructField("event_time_utc", StringType(), nullable=True),
            StructField("taxi_id", LongType(), nullable=True),
            StructField("call_type", StringType(), nullable=True),
            StructField("origin_call", StringType(), nullable=True),
            StructField("origin_stand", StringType(), nullable=True),
            StructField("day_type", StringType(), nullable=True),
            StructField("missing_data", BooleanType(), nullable=True),
            StructField("polyline", polyline, nullable=True),
            StructField("ingested_at_utc", StringType(), nullable=True),
            StructField("_corrupt_record", StringType(), nullable=True),
        ]
    )


def parse_kafka_events(raw_events: Any) -> Any:
    """Parse Kafka values and attach a rejection reason when the contract is invalid."""
    from pyspark.sql import functions as F

    event_schema = build_event_schema()
    kafka_values = raw_events.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )

    parsed = kafka_values.withColumn(
        "_event",
        F.from_json(
            F.col("raw_value"),
            event_schema,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record",
            },
        ),
    )

    required_field_missing = (
        F.col("_event.trip_id").isNull()
        | F.col("_event.event_timestamp").isNull()
        | F.col("_event.missing_data").isNull()
        | F.col("_event.polyline").isNull()
    )

    json_error = (
        F.when(
            F.col("_event").isNull() | F.col("_event._corrupt_record").isNotNull(),
            F.lit("malformed_json"),
        )
        .when(required_field_missing, F.lit("missing_required_field"))
        .otherwise(F.lit(None).cast("string"))
    )

    return parsed.select(
        "kafka_key",
        "raw_value",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        *[F.col(f"_event.{name}").alias(name) for name in EVENT_FIELD_NAMES],
        F.from_unixtime(F.col("_event.event_timestamp")).cast("timestamp").alias("event_time"),
        F.to_timestamp(F.col("_event.ingested_at_utc")).alias("ingested_at"),
        json_error.alias("json_error"),
    )


def make_batch_writer(
    output_path: str,
    rejected_output_path: str,
) -> Callable[[Any, int], None]:
    """Create the foreachBatch writer used by the single streaming query."""

    def write_batch(batch_df: Any, batch_id: int) -> None:
        from pyspark import StorageLevel
        from pyspark.sql import functions as F

        cached = batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            counts = {
                (row["json_error"] or "valid"): row["count"]
                for row in cached.groupBy("json_error").count().collect()
            }
            valid_count = int(counts.get("valid", 0))
            malformed_count = int(counts.get("malformed_json", 0))
            missing_count = int(counts.get("missing_required_field", 0))
            rejected_count = malformed_count + missing_count
            input_count = valid_count + rejected_count

            if valid_count:
                (
                    cached.filter(F.col("json_error").isNull())
                    .drop("raw_value", "json_error")
                    .withColumn("event_year", F.year("event_time"))
                    .withColumn("event_month", F.month("event_time"))
                    .write.mode("overwrite")
                    .partitionBy("event_year", "event_month")
                    .parquet(f"{output_path}/batch_id={batch_id}")
                )

            if rejected_count:
                (
                    cached.filter(F.col("json_error").isNotNull())
                    .select(
                        "raw_value",
                        "json_error",
                        "kafka_topic",
                        "kafka_partition",
                        "kafka_offset",
                        "kafka_timestamp",
                    )
                    .withColumn("rejected_at", F.current_timestamp())
                    .withColumn("rejection_date", F.to_date("rejected_at"))
                    .write.mode("overwrite")
                    .partitionBy("rejection_date")
                    .parquet(f"{rejected_output_path}/batch_id={batch_id}")
                )

            metrics = {
                "query_name": QUERY_NAME,
                "batch_id": batch_id,
                "input_count": input_count,
                "valid_json_count": valid_count,
                "invalid_json_count": rejected_count,
                "malformed_json_count": malformed_count,
                "missing_required_field_count": missing_count,
                "status": "active",
            }
            print(json.dumps(metrics, sort_keys=True), flush=True)
        finally:
            cached.unpersist()

    return write_batch


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Archiver les événements Kafka CasaMove dans la couche Bronze HDFS"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("CASAMOVE_KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS),
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("CASAMOVE_KAFKA_RAW_TOPIC", DEFAULT_TOPIC),
    )
    parser.add_argument(
        "--output",
        default=os.getenv("CASAMOVE_HDFS_BRONZE_TRIPS", DEFAULT_OUTPUT),
    )
    parser.add_argument(
        "--rejected-output",
        default=os.getenv("CASAMOVE_HDFS_REJECTED_JSON", DEFAULT_REJECTED_OUTPUT),
    )
    parser.add_argument(
        "--checkpoint",
        default=os.getenv("CASAMOVE_HDFS_BRONZE_CHECKPOINT", DEFAULT_CHECKPOINT),
    )
    parser.add_argument(
        "--trigger-interval",
        default=os.getenv("CASAMOVE_STREAMING_TRIGGER_INTERVAL", DEFAULT_TRIGGER_INTERVAL),
    )
    parser.add_argument(
        "--starting-offsets",
        choices=("earliest", "latest"),
        default=os.getenv("CASAMOVE_KAFKA_STARTING_OFFSETS", "earliest"),
    )
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=None,
        help="limite facultative pour les exécutions de développement",
    )
    parser.add_argument("--available-now", action="store_true", help="traiter les offsets disponibles puis quitter")
    parser.add_argument("--strict-offsets", action="store_true", help="échouer si des offsets Kafka sont perdus")
    return parser


def validate_args(args: argparse.Namespace) -> None:
    required = {
        "bootstrap_servers": args.bootstrap_servers,
        "topic": args.topic,
        "output": args.output,
        "rejected_output": args.rejected_output,
        "checkpoint": args.checkpoint,
        "trigger_interval": args.trigger_interval,
    }
    empty = [name for name, value in required.items() if not str(value).strip()]
    if empty:
        raise ValueError(f"Empty required setting(s): {', '.join(sorted(empty))}")
    if args.output == args.rejected_output:
        raise ValueError("Valid and rejected events must use different HDFS paths")
    if args.max_offsets_per_trigger is not None and args.max_offsets_per_trigger <= 0:
        raise ValueError("max-offsets-per-trigger must be greater than zero")


def run(args: argparse.Namespace) -> None:
    from pyspark.sql import SparkSession

    validate_args(args)
    spark = (
        SparkSession.builder.appName(APP_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", str(args.strict_offsets).lower())
    )
    if args.max_offsets_per_trigger is not None:
        kafka_reader = kafka_reader.option(
            "maxOffsetsPerTrigger", args.max_offsets_per_trigger
        )

    parsed_events = parse_kafka_events(kafka_reader.load())
    print(f"Application Spark: {APP_NAME}", flush=True)
    print(f"Requête streaming: {QUERY_NAME}", flush=True)
    parsed_events.printSchema()

    writer = parsed_events.writeStream.queryName(QUERY_NAME).option(
        "checkpointLocation", args.checkpoint
    ).foreachBatch(make_batch_writer(args.output, args.rejected_output))
    writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(
        processingTime=args.trigger_interval
    )
    query = writer.start()
    try:
        query.awaitTermination()
    finally:
        if query.isActive:
            query.stop()
        spark.stop()


def main(argv: Optional[Sequence[str]] = None) -> None:  # noqa: UP045 - Spark uses Python 3.8
    args = build_parser().parse_args(argv)
    run(args)


if __name__ == "__main__":
    main()
