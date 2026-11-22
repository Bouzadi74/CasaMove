"""Run an isolated Kafka/Spark/HDFS/Cassandra crash-and-restart demonstration.

Fixtures are synthetic protocol tests, never observations or training data.
Run on the host with Docker CLI. Evidence is kept under ignored logs/.
"""

from __future__ import annotations

import argparse
import json
import subprocess
from datetime import datetime
from datetime import timezone as _timezone
from pathlib import Path
from uuid import uuid4

from casamove.batch.spatial import load_zones, map_origin
from casamove.config import load_config
from casamove.serving.batch_predictions import validate_identifier

UTC = _timezone.utc  # noqa: UP017 - Inspection also runs on Spark's Python 3.8.


def inspect_table(table):
    from cassandra.cluster import Cluster

    validate_identifier(table, "table")
    cluster = Cluster(["cassandra"])
    try:
        session = cluster.connect("casamove")
        rows = [dict(row._asdict()) for row in session.execute(f"SELECT * FROM {table}")]
        for row in rows:
            for key in ("target_slot_start", "scored_at"):
                row[key] = row[key].isoformat()
        print(json.dumps(sorted(rows, key=lambda row: (row["zone_id"], row["target_slot_start"]))))
    finally:
        cluster.shutdown()


def fixture_point(config):
    zones, bbox = load_zones(config["sources"]["arrondissement_boundaries"])
    source = config["spatial_mapping"]["porto_bbox"]
    for i in range(1, 100):
        for j in range(1, 100):
            point = [source[0] + (source[2] - source[0]) * i / 100,
                     source[1] + (source[3] - source[1]) * j / 100]
            _, _, zone, error = map_origin(*point, source, zones, bbox)
            if not error:
                return point, zone
    raise ValueError("No valid synthetic fixture origin")


def run_demo():
    config = load_config()
    token = uuid4().hex[:12]
    topic = f"casamove.demo.{token}"
    table = f"stream_demo_{token}"
    checkpoint = f"hdfs://namenode:9000/casamove/checkpoints/stream-demo-{token}"
    output = Path("logs") / f"streaming-demo-{token}"
    output.mkdir(parents=True)
    compose = ["docker", "compose", "-f", "infra/compose.yaml"]

    def command(args, name, payload=None, expected_failure=False):
        print(f"{name} ...", flush=True)
        log_path = output / f"{name}.log"
        with log_path.open("w", encoding="utf-8") as log:
            result = subprocess.run(compose + args, input=payload, encoding="utf-8", check=False,
                                    stdout=log, stderr=subprocess.STDOUT, timeout=600)
        contents = log_path.read_text(encoding="utf-8")
        if (result.returncode != 0) != expected_failure:
            raise RuntimeError(f"{name}: exit {result.returncode}; see {output}")
        return contents

    command(["exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
             "--bootstrap-server", "kafka:19092", "--create", "--topic", topic,
             "--partitions", "3", "--replication-factor", "1"], "create-topic")
    point, zone = fixture_point(config)
    start = int(datetime.fromisoformat(config["project"]["demand_start_utc"])
                .replace(tzinfo=UTC).timestamp())

    def event(identifier, seconds, missing=False):
        return {"schema_version": 1, "trip_id": f"synthetic-{token}-{identifier}",
                "event_timestamp": start + seconds, "missing_data": missing,
                "polyline": [point, point], "taxi_id": 1, "call_type": "A"}

    def publish(events, name):
        # Round-robin keys exercise all three Kafka partitions.
        payload = "".join(f"key-{i}\t{json.dumps(item)}\n" for i, item in enumerate(events))
        command(["exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
                 "--bootstrap-server", "kafka:19092", "--topic", topic,
                 "--property", "parse.key=true"], name, payload)

    submit = ["exec", "-T", "-e", "PYTHONPATH=/opt/casamove/src", "spark-master",
              "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
              "--conf", "spark.executorEnv.PYTHONPATH=/opt/casamove/src",
              "--conf", "spark.sql.shuffle.partitions=4",
              "--conf", "spark.jars.ivy=/tmp/casamove-ivy",
              "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
              "/opt/casamove/src/casamove/streaming/predict_demand.py",
              "--topic", topic, "--checkpoint", checkpoint, "--table", table,
              "--cassandra-host", "cassandra", "--available-now"]

    def rows(name):
        raw = command(["exec", "-T", "-e", "PYTHONPATH=/opt/casamove/src", "spark-master",
                       "python3", "-m", "casamove.streaming.verify_restart",
                       "--inspect-table", table], name)
        return json.loads(next(line for line in raw.splitlines() if line.startswith("[{")))

    def snapshot(batch):
        raw = command(["exec", "-T", "namenode", "hdfs", "dfs", "-cat",
                       f"{checkpoint}/application_state/{batch}.json"], f"snapshot-{batch}")
        return json.loads(raw)

    def identity(log):
        return next(json.loads(line) for line in log.splitlines() if line.startswith('{"query_id"'))

    first = [event("a", 10), event("a", 10), event("b", 1900), event("c", 3900),
             event("invalid", 100000, missing=True)]
    publish(first, "publish-first")
    crash_log = command(submit + ["--fail-batch", "0"], "crash", expected_failure=True)
    assert "INJECTED_CRASH batch=0" in crash_log, "Failure must be the deliberate crash"
    partial = rows("partial-cassandra")
    assert len(partial) == 16
    command(["exec", "-T", "namenode", "hdfs", "dfs", "-test", "-e",
             f"{checkpoint}/commits/0"], "uncommitted-offsets", expected_failure=True)

    recovery_log = command(submit, "restart")
    assert '"replayed_outbox": true' in recovery_log
    recovered = rows("recovered-cassandra")
    assert len(recovered) == 32 and len({row["zone_id"] for row in recovered}) == 16
    expected_model = json.loads(Path("models/selection.json").read_text(encoding="utf-8"))
    assert all(row["model_run_id"] == expected_model["run_id"] and
               row["model_name"] == expected_model["chosen"] for row in recovered)
    original = snapshot(0)
    assert sum(row[2] for row in original["state"]["history"]) == 2
    assert original["metrics"]["duplicate_trip_id"] == 1
    assert original["metrics"]["missing_data"] == 1
    command(["exec", "-T", "namenode", "hdfs", "dfs", "-test", "-e",
             f"{checkpoint}/commits/0"], "committed-offsets")

    idle_log = command(submit, "restart-without-new-events")
    assert rows("unchanged-cassandra") == recovered, "A no-data restart must not rescore"
    publish([event("late", 50), event("c", 3900), event("d", 3800), event("e", 5700)],
            "publish-second")
    continued_log = command(submit, "continue")
    final = rows("final-cassandra")
    assert len(final) == 48
    final_keys = {(row["zone_id"], row["target_slot_start"]) for row in final}
    expected_times = {datetime.fromtimestamp(start + step, UTC).replace(tzinfo=None).isoformat()
                      for step in (1800, 3600, 5400)}
    expected_zones = {item["zone_id"] for item in recovered}
    assert final_keys == {(code, time) for code in expected_zones for time in expected_times}
    assert [row for row in final if row["target_slot_start"] in
            {item["target_slot_start"] for item in recovered}] == recovered
    latest = snapshot(1)
    assert latest["metrics"]["late_event"] == 1
    assert latest["metrics"]["duplicate_trip_id"] == 1
    assert [row[2] for row in latest["state"]["history"]
            if row[0] == start + 3600 and row[1] == zone] == [2]
    identities = list(map(identity, [crash_log, recovery_log, idle_log, continued_log]))
    assert len({item["query_id"] for item in identities}) == 1
    assert len({item["run_id"] for item in identities}) == 4
    report = {"status": "passed", "fixture": "synthetic protocol events; not Porto observations",
              "topic": topic, "table": table, "checkpoint": checkpoint,
              "partial_rows": len(partial), "recovered_rows": len(recovered),
              "final_rows": len(final), "zones": 16, "model": expected_model["chosen"],
              "model_run": expected_model["run_id"], "query_id": identities[0]["query_id"],
              "run_ids": [item["run_id"] for item in identities],
              "late_rejected": 1, "duplicate_rejected_after_restart": 1,
              "verified_at_utc": datetime.now(UTC).isoformat()}
    (output / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2), flush=True)
    print(f"Evidence: {output.resolve()}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--inspect-table")
    args = parser.parse_args()
    inspect_table(args.inspect_table) if args.inspect_table else run_demo()
