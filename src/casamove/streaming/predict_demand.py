"""Kafka -> completed demand slots -> selected Spark pipeline -> Cassandra.

Each foreachBatch saves its state and prediction outbox atomically to HDFS before
writing Cassandra. A failed batch reuses that outbox and upserts the same keys.
Spark commits its offsets only after all writes have succeeded.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from datetime import datetime
from datetime import timezone as _timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from casamove.batch.demand import build_inference_features, demand_settings, read_static_attributes
from casamove.batch.prepare_trips import classify_trips
from casamove.batch.spatial import load_zones
from casamove.config import load_config
from casamove.ml.contract import INFERENCE_TYPES
from casamove.serving.batch_predictions import ensure_schema, read_selection, write_partition
from casamove.streaming.archive_to_hdfs import parse_kafka_events
from casamove.streaming.demand_state import advance, initial_state

UTC = _timezone.utc  # noqa: UP017 - Spark image uses Python 3.8.


class SnapshotStore:
    """Immutable, batch-indexed snapshots committed with an HDFS rename."""

    def __init__(self, spark, root):
        if not root.startswith("hdfs://"):
            raise ValueError("Inference checkpoints must use HDFS for atomic snapshot commits")
        self.jvm = spark.sparkContext._jvm
        self.root = root.rstrip("/") + "/application_state"
        self.path = self.jvm.org.apache.hadoop.fs.Path
        self.fs = self.path(self.root).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        self.fs.mkdirs(self.path(self.root))

    def read(self, batch_id):
        path = self.path(f"{self.root}/{batch_id}.json")
        if not self.fs.exists(path):
            return None
        stream = self.fs.open(path)
        try:
            return json.loads(self.jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
        finally:
            stream.close()

    def save(self, batch_id, snapshot):
        target = self.path(f"{self.root}/{batch_id}.json")
        temporary = self.path(f"{self.root}/.{batch_id}-{uuid4().hex}.tmp")
        stream = self.fs.create(temporary, False)
        writer = self.jvm.java.io.OutputStreamWriter(stream, "UTF-8")
        try:
            writer.write(json.dumps(snapshot, sort_keys=True, allow_nan=False))
            writer.flush()
            stream.hsync()
        finally:
            writer.close()
        if self.fs.exists(target) or not self.fs.rename(temporary, target):
            raise RuntimeError("Snapshot commit failed; use only one writer per checkpoint")


def restore_or_prepare(store, batch_id, signature, prepare):
    """Pure orchestration seam for testing a crash between outbox and sink commit."""
    current = store.read(batch_id)
    if current is not None:
        if current["signature"] != signature:
            raise ValueError("Checkpoint contract changed; use a new checkpoint and output table")
        return current, True
    previous = store.read(batch_id - 1) if batch_id else None
    if batch_id and previous is None:
        raise ValueError("Missing application state for the previous checkpoint batch")
    if previous is not None and previous["signature"] != signature:
        raise ValueError("Checkpoint contract changed; use a new checkpoint and output table")
    current = prepare(previous)
    current["signature"] = signature
    store.save(batch_id, current)
    return current, False


def fingerprint(config, args, model_path, references):
    identity = {
        "state_version": 1, "config": config, "topic": args.topic,
        "bootstrap_servers": args.bootstrap_servers, "table": args.table,
        "cassandra_host": args.cassandra_host, "lateness": args.lateness_seconds,
        "max_offsets": args.max_offsets,
        "start": args.start_utc,
    }
    digest = hashlib.sha256(json.dumps(identity, sort_keys=True).encode())
    for path in [*sorted(model_path.rglob("*")), *references]:
        if path.is_file():
            digest.update(path.name.encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


def score_grid(spark, model, grid, first_slot, attributes, config, run_id, chosen):
    from pyspark.sql import functions as F

    frame = spark.createDataFrame(grid, "slot_epoch long, zone_id string, demand long").select(
        "zone_id", F.col("slot_epoch").cast("timestamp").alias("slot_start"), "demand"
    )
    features = build_inference_features(frame, attributes, config).where(
        F.col("slot_start") >= F.lit(first_slot).cast("timestamp")
    ).select(*INFERENCE_TYPES, "target_slot_start")
    if dict(features.select(*INFERENCE_TYPES).dtypes) != INFERENCE_TYPES:
        raise ValueError("Streaming feature schema differs from the trained model contract")
    rows = model.transform(features).select(
        "zone_id", F.col("target_slot_start").cast("long").alias("target_epoch"), "prediction"
    ).orderBy("zone_id", "target_epoch").collect()
    scored_at = datetime.now(UTC).isoformat()
    predictions = []
    for row in rows:
        if row.prediction is None or not math.isfinite(row.prediction):
            raise ValueError("Model returned a non-finite streaming prediction")
        predictions.append({
            "zone_id": row.zone_id, "target_epoch": row.target_epoch,
            "prediction": row.prediction, "model_run_id": run_id,
            "model_name": chosen, "scored_at": scored_at,
        })
    return predictions


def sink_rows(predictions):
    for item in predictions:
        yield SimpleNamespace(
            zone_id=item["zone_id"],
            target_slot_start=datetime.fromtimestamp(item["target_epoch"], UTC),
            prediction=item["prediction"], model_run_id=item["model_run_id"],
            model_name=item["model_name"], scored_at=datetime.fromisoformat(item["scored_at"]),
        )


def run(args):
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    config = load_config(args.config)
    root = Path(args.config).resolve().parent.parent
    streaming, serving = config["streaming"], config["serving"]
    args.topic = args.topic or streaming["raw_topic"]
    args.bootstrap_servers = args.bootstrap_servers or streaming["lab_bootstrap_servers"]
    args.checkpoint = args.checkpoint or config["hdfs"]["inference_checkpoint"]
    args.table = args.table or serving["streaming_predictions_table"]
    args.cassandra_host = args.cassandra_host or serving["cassandra_host"]
    if args.lateness_seconds is None:
        args.lateness_seconds = streaming["allowed_lateness_seconds"]
    if args.lateness_seconds < 0:
        raise ValueError("Lateness must be nonnegative")
    start, end, _ = demand_settings(config)
    start = datetime.fromisoformat(args.start_utc) if args.start_utc else start
    epoch = datetime(1970, 1, 1)
    start_epoch, end_epoch = int((start - epoch).total_seconds()), int((end - epoch).total_seconds())
    if not demand_settings(config)[0] <= start < end:
        raise ValueError("Stream start must fall within the configured demand period")
    initial_state(start_epoch)
    max_offsets = args.max_offsets or streaming["inference_max_offsets_per_trigger"]
    if max_offsets < 1:
        raise ValueError("inference_max_offsets_per_trigger must be positive")
    boundaries = root / config["sources"]["arrondissement_boundaries"]
    static_path = root / config["sources"]["arrondissement_attributes"]
    zones, bbox = load_zones(boundaries, config["project"]["expected_zone_count"])
    codes = {zone["code"] for zone in zones}
    models = root / config["paths"]["models"]
    run_id, chosen = read_selection(models / "selection.json")
    model_path = models / run_id / chosen
    signature = fingerprint(config, args, model_path, [boundaries, static_path])
    spark = (SparkSession.builder.appName("casamove-demand-inference")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        model = PipelineModel.load(model_path.as_uri())
        if len(model.stages) != 5:
            raise ValueError("Expected the five-stage selected PipelineModel")
        print(f"Verified {chosen} on Spark {spark.version}", flush=True)
        attributes = read_static_attributes(spark, static_path, codes)
        store = SnapshotStore(spark, args.checkpoint)
        sink = {"host": args.cassandra_host, "port": serving["cassandra_port"],
                "keyspace": serving["keyspace"], "table": args.table}
        ensure_schema(**sink)

        def process(batch, batch_id):
            def prepare(previous):
                state = previous["state"] if previous else initial_state(start_epoch)
                parsed = parse_kafka_events(batch)
                classified = classify_trips(
                    parsed, config["spatial_mapping"]["porto_bbox"], zones, bbox
                ).select("trip_id", "event_timestamp", F.col("mapped.zone_id").alias("zone_id"),
                         F.coalesce("json_error", "rejection_reason").alias("reason"))
                events = [row.asDict() for row in classified.limit(max_offsets + 1).collect()]
                if len(events) > max_offsets:
                    raise ValueError("Batch exceeds driver event limit")
                updated, grid, closed, metrics = advance(
                    state, events, codes, start=start_epoch, end=end_epoch,
                    lateness=args.lateness_seconds, max_pending=streaming["max_pending_events"],
                )
                predictions = score_grid(
                    spark, model, grid, state["next_slot"], attributes, config, run_id, chosen
                ) if closed else []
                if len(predictions) != len(closed):
                    raise ValueError("Missing zone-slot predictions")
                return {"batch_id": batch_id, "state": updated, "metrics": metrics,
                        "predictions": predictions}

            snapshot, replayed = restore_or_prepare(store, batch_id, signature, prepare)
            predictions = snapshot["predictions"]
            if args.fail_batch == batch_id and predictions:
                # Explicit demonstration hook: kill the driver after a partial sink write.
                write_partition(sink_rows(predictions[:max(1, len(predictions) // 2)]), **sink)
                print(f"INJECTED_CRASH batch={batch_id} after partial Cassandra write", flush=True)
                os._exit(86)
            if predictions:
                write_partition(sink_rows(predictions), **sink)
            print(json.dumps({"batch_id": batch_id, "replayed_outbox": replayed,
                              "predictions": len(predictions), **snapshot["metrics"]},
                             sort_keys=True), flush=True)

        source = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", args.bootstrap_servers)
                  .option("subscribe", args.topic)
                  .option("startingOffsets", "earliest")
                  .option("failOnDataLoss", "true")
                  .option("maxOffsetsPerTrigger", max_offsets).load())
        writer = (source.writeStream.queryName("casamove_demand_inference")
                  .option("checkpointLocation", args.checkpoint).foreachBatch(process))
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(
            processingTime=args.trigger_interval or streaming["trigger_interval"]
        )
        query = writer.start()
        print(json.dumps({"query_id": str(query.id), "run_id": str(query.runId),
                          "checkpoint": args.checkpoint, "table": args.table}), flush=True)
        query.awaitTermination()
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


def build_parser():
    parser = argparse.ArgumentParser(description="Inférence Kafka avec reprise HDFS et Cassandra")
    parser.add_argument("--config", default="/opt/casamove/config/casamove.yaml")
    parser.add_argument("--bootstrap-servers")
    parser.add_argument("--topic")
    parser.add_argument("--checkpoint")
    parser.add_argument("--table")
    parser.add_argument("--cassandra-host")
    parser.add_argument("--start-utc", help="Début UTC aligné; les créneaux absents valent zéro")
    parser.add_argument("--lateness-seconds", type=int)
    parser.add_argument("--max-offsets", type=int,
                        help="Maximum Kafka events per micro-batch for a dedicated replay")
    parser.add_argument("--trigger-interval", help="Processing interval for a dedicated replay")
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--fail-batch", type=int, help="Démonstration uniquement: panne après écriture partielle")
    return parser


if __name__ == "__main__":
    run(build_parser().parse_args())
