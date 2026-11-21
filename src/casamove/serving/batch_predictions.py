"""Score a configured ML feature split and upsert predictions into Cassandra."""

from __future__ import annotations

import argparse
import json
import re
from collections.abc import Sequence
from functools import partial
from pathlib import Path

from casamove.config import load_config
from casamove.ml.contract import INFERENCE_TYPES

METHODS = ("linear", "random_forest", "gbt")
SPLITS = ("train", "validation", "test", "all")
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*\Z")
RUN_ID = re.compile(r"[a-f0-9]{32}\Z")


def validate_split(split: str) -> str:
    if split not in SPLITS:
        raise ValueError(f"Unknown split {split!r}; expected one of {', '.join(SPLITS)}")
    return split


def validate_identifier(value: str, name: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f"Invalid Cassandra {name}: {value!r}")
    return value


def read_selection(path: Path) -> tuple[str, str]:
    try:
        selection = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ValueError(f"Invalid model selection JSON: {path}") from error
    if not isinstance(selection, dict):
        raise TypeError(f"Invalid model selection object: {path}")
    run_id = selection.get("run_id")
    chosen = selection.get("chosen")
    if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id):
        raise ValueError(f"Invalid model run_id in {path}")
    if chosen not in METHODS:
        raise ValueError(f"Invalid selected model in {path}: {chosen!r}")
    return run_id, chosen


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Scorer un split des features et publier les prédictions dans Cassandra"
    )
    parser.add_argument("--split", choices=SPLITS, default="test")
    parser.add_argument("--cassandra-host")
    parser.add_argument("--cassandra-port", type=int)
    parser.add_argument("--config", default="config/casamove.yaml")
    return parser


def ensure_schema(host: str, port: int, keyspace: str, table: str) -> None:
    from cassandra.cluster import Cluster

    validate_identifier(keyspace, "keyspace")
    validate_identifier(table, "table")
    cluster = Cluster([host], port=port)
    session = None
    try:
        session = cluster.connect()
        session.execute(
            f"CREATE KEYSPACE IF NOT EXISTS {keyspace} "
            "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}"
        )
        session.set_keyspace(keyspace)
        session.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {table} (
                zone_id text,
                target_slot_start timestamp,
                prediction double,
                model_run_id text,
                model_name text,
                scored_at timestamp,
                PRIMARY KEY ((zone_id), target_slot_start)
            )
            """
        )
    finally:
        if session is not None:
            session.shutdown()
        cluster.shutdown()


def write_partition(
    rows,
    *,
    host: str,
    port: int,
    keyspace: str,
    table: str,
) -> None:
    from cassandra.cluster import Cluster
    from cassandra.concurrent import execute_concurrent_with_args

    cluster = Cluster([host], port=port)
    session = None
    try:
        session = cluster.connect(keyspace)
        statement = session.prepare(
            f"""
            INSERT INTO {table} (
                zone_id, target_slot_start, prediction, model_run_id, model_name, scored_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """
        )
        pending = []
        for row in rows:
            pending.append(
                (
                    row.zone_id,
                    row.target_slot_start,
                    row.prediction,
                    row.model_run_id,
                    row.model_name,
                    row.scored_at,
                )
            )
            if len(pending) == 100:
                execute_concurrent_with_args(session, statement, pending, concurrency=32)
                pending.clear()
        if pending:
            execute_concurrent_with_args(session, statement, pending, concurrency=32)
    finally:
        if session is not None:
            session.shutdown()
        cluster.shutdown()


def run(args: argparse.Namespace) -> None:
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    split = validate_split(args.split)
    config = load_config(args.config)
    root = Path(args.config).resolve().parent.parent
    serving = config["serving"]
    host = args.cassandra_host or serving["cassandra_host"]
    port = args.cassandra_port or serving["cassandra_port"]
    keyspace = validate_identifier(serving["keyspace"], "keyspace")
    table = validate_identifier(serving["predictions_table"], "table")
    if port < 1 or port > 65535:
        raise ValueError(f"Invalid Cassandra port: {port}")

    models_root = root / config["paths"]["models"]
    run_id, chosen = read_selection(models_root / "selection.json")
    model_path = models_root / run_id / chosen
    ensure_schema(host, port, keyspace, table)

    spark = (
        SparkSession.builder.appName("casamove-batch-predictions")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        features = spark.read.parquet(config["hdfs"]["ml_features"])
        schema = dict(features.dtypes)
        expected = dict(INFERENCE_TYPES)
        mismatches = {
            name: (schema.get(name), data_type)
            for name, data_type in expected.items()
            if schema.get(name) != data_type
        }
        for name, data_type in (("target_slot_start", "timestamp"), ("split", "string")):
            if schema.get(name) != data_type:
                mismatches[name] = (schema.get(name), data_type)
        if mismatches:
            raise ValueError(f"ML feature schema mismatch: {mismatches}")

        source = features if split == "all" else features.where(F.col("split") == split)
        invalid_key = source.where(
            F.col("zone_id").isNull() | F.col("target_slot_start").isNull()
        )
        if invalid_key.limit(1).count():
            raise ValueError("ML features contain null zone or target time")
        slot_minutes = config["project"]["slot_minutes"]
        misaligned_target = source.where(
            F.col("target_slot_start")
            != F.expr(f"slot_start + INTERVAL {slot_minutes} MINUTES")
        )
        if misaligned_target.limit(1).count():
            raise ValueError("ML target time is not the next configured slot")
        duplicate_key = (
            source.groupBy("zone_id", "target_slot_start")
            .count()
            .where(F.col("count") != 1)
        )
        if duplicate_key.limit(1).count():
            raise ValueError("ML features contain duplicate zone/target keys")

        input_frame = source.select(
            *[F.col(name) for name in INFERENCE_TYPES],
            F.col("target_slot_start"),
        )
        if input_frame.limit(1).count() == 0:
            raise ValueError(f"No ML features found for split {split!r}")

        model = PipelineModel.load(model_path.as_uri())
        predictions = (
            model.transform(input_frame)
            .select(
                "zone_id",
                "target_slot_start",
                F.col("prediction").cast("double").alias("prediction"),
            )
            .withColumn("model_run_id", F.lit(run_id))
            .withColumn("model_name", F.lit(chosen))
            .withColumn("scored_at", F.current_timestamp())
        )
        invalid_prediction = predictions.where(
            F.col("prediction").isNull()
            | F.isnan("prediction")
            | (F.abs("prediction") == F.lit(float("inf")))
        )
        if invalid_prediction.limit(1).count():
            raise ValueError("The selected model produced a non-finite prediction")

        row_count = predictions.count()
        predictions.repartition(8, "zone_id").foreachPartition(
            partial(
                write_partition,
                host=host,
                port=port,
                keyspace=keyspace,
                table=table,
            )
        )
        print(
            f"Published {row_count} {split} predictions to "
            f"{keyspace}.{table} using {chosen} ({run_id})",
            flush=True,
        )
    finally:
        spark.stop()


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    run(args)


if __name__ == "__main__":
    main()
