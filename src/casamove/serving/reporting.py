"""Local CasaMove decision dashboard API and bounded replay controller."""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from cassandra.cluster import Cluster

from casamove.config import load_config
from casamove.serving.batch_predictions import ensure_schema
from casamove.serving.metrics_exporter import prediction_table, read_zone_names

ROOT = Path(__file__).resolve().parents[3]
CONFIG = load_config(os.environ.get("CASAMOVE_CONFIG", str(ROOT / "config/casamove.yaml")))
SERVING = CONFIG["serving"]
BOUNDARIES = json.loads((ROOT / CONFIG["sources"]["arrondissement_boundaries"]).read_text(encoding="utf-8"))
ALL_ZONE_NAMES = read_zone_names(ROOT / CONFIG["sources"]["arrondissement_attributes"])
ZONE_NAMES = {feature["properties"]["code"]: ALL_ZONE_NAMES[feature["properties"]["code"]]
              for feature in BOUNDARIES["features"]}
DEMO_TABLE = "demand_predictions_demo"
LOG_DIR = ROOT / "logs"
LOG_DIR.mkdir(exist_ok=True)
STATE = {"status": "idle", "message": "Prêt", "published": 0, "run_id": None}
LOCK = threading.Lock()
PROCESS = {"spark": None, "producer": None}


def iso(value):
    return value.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")


def slot(value):
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, AttributeError) as error:
        raise ValueError("Invalid UTC slot") from error
    if result.utcoffset() is None or result.minute not in (0, 30) or result.second or result.microsecond:
        raise ValueError("Slot must be aligned to 30 minutes with timezone")
    result = result.astimezone(timezone.utc)
    if not datetime(2013, 7, 1, tzinfo=timezone.utc) <= result < datetime(2014, 7, 1, tzinfo=timezone.utc):
        raise ValueError("Slot outside dataset")
    return result


def source_table(source):
    if source == "demo":
        return DEMO_TABLE
    return prediction_table(SERVING, source)


def latest_slot(session, table):
    row = session.execute(
        f"SELECT target_slot_start FROM {SERVING['keyspace']}.{table} WHERE zone_id = %s "
        "ORDER BY target_slot_start DESC LIMIT 1", (next(iter(sorted(ZONE_NAMES))),)
    ).one()
    return row.target_slot_start.replace(tzinfo=timezone.utc) if row else None


def read_forecasts(session, table, target):
    statement = session.prepare(
        f"SELECT prediction, model_name FROM {SERVING['keyspace']}.{table} "
        "WHERE zone_id = ? AND target_slot_start = ?"
    )
    rows = []
    for zone_id, name in sorted(ZONE_NAMES.items()):
        row = session.execute(statement, (zone_id, target)).one()
        if row:
            rows.append({"zone_id": zone_id, "name": name, "prediction": row.prediction,
                         "model": row.model_name})
    return rows


def read_actuals(session, target):
    table = SERVING.get("actuals_table", "demand_actuals")
    statement = session.prepare(
        f"SELECT demand FROM {SERVING['keyspace']}.{table} "
        "WHERE zone_id = ? AND target_slot_start = ?"
    )
    values = {}
    for zone_id in ZONE_NAMES:
        row = session.execute(statement, (zone_id, target)).one()
        if row:
            values[zone_id] = row.demand
    return values


def read_duration_stats(session):
    table = SERVING.get("duration_stats_table", "trip_duration_stats")
    statement = session.prepare(
        f"SELECT trip_count, mean_seconds, median_seconds, p90_seconds, "
        f"min_seconds, max_seconds FROM {SERVING['keyspace']}.{table} WHERE zone_id = ?"
    )
    rows = []
    for zone_id, name in sorted(ZONE_NAMES.items()):
        row = session.execute(statement, (zone_id,)).one()
        if row:
            rows.append({"zone_id": zone_id, "name": name, "trip_count": row.trip_count,
                         "mean_seconds": row.mean_seconds, "median_seconds": row.median_seconds,
                         "p90_seconds": row.p90_seconds, "min_seconds": row.min_seconds,
                         "max_seconds": row.max_seconds})
    return rows


def read_quality_stats(session):
    table = SERVING.get("rejection_stats_table", "trip_rejection_stats")
    rows = list(session.execute(
        f"SELECT reason, rejected_count, total_count, accepted_count "
        f"FROM {SERVING['keyspace']}.{table}"
    ))
    if not rows:
        return {"accepted": 0, "rejected": 0, "total": 0, "reasons": []}
    return {"accepted": rows[0].accepted_count,
            "rejected": sum(row.rejected_count for row in rows),
            "total": rows[0].total_count,
            "reasons": [{"reason": row.reason, "count": row.rejected_count,
                         "rate": row.rejected_count / row.total_count}
                        for row in sorted(rows, key=lambda value: -value.rejected_count)]}


def read_series(session, table, zone_id, begin, end):
    if zone_id not in ZONE_NAMES or end < begin or (end - begin).days > 31:
        raise ValueError("Invalid zone or range (maximum 31 days)")
    statement = session.prepare(
        f"SELECT target_slot_start, prediction FROM {SERVING['keyspace']}.{table} "
        "WHERE zone_id = ? AND target_slot_start >= ? AND target_slot_start <= ?"
    )
    actuals = {}
    actual_table = SERVING.get("actuals_table", "demand_actuals")
    try:
        actual_statement = session.prepare(
            f"SELECT target_slot_start, demand FROM {SERVING['keyspace']}.{actual_table} "
            "WHERE zone_id = ? AND target_slot_start >= ? AND target_slot_start <= ?"
        )
        actuals = {row.target_slot_start: row.demand
                   for row in session.execute(actual_statement, (zone_id, begin, end))}
    except Exception:
        pass
    return [{"slot": iso(row.target_slot_start), "prediction": row.prediction,
             "actual": actuals.get(row.target_slot_start)}
            for row in session.execute(statement, (zone_id, begin, end))]


def start_replay():
    with LOCK:
        if STATE["status"] in ("starting", "running"):
            raise ValueError("A replay is already running")
        STATE.update(status="starting", message="Préparation du rejeu Kafka/Spark", published=0,
                     run_id=datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))
    threading.Thread(target=_run_replay, daemon=True).start()
    return dict(STATE)


def _run_replay():
    run_id = STATE["run_id"]
    topic = f"casamove.demo.{run_id}"
    checkpoint = f"hdfs://namenode:9000/casamove/checkpoints/demo-{run_id}"
    log_path = LOG_DIR / f"reporting-replay-{run_id}.log"
    STATE["topic"] = topic
    try:
        ensure_schema("cassandra", SERVING["cassandra_port"], SERVING["keyspace"], DEMO_TABLE)
        cluster = Cluster(["cassandra"], port=SERVING["cassandra_port"])
        try:
            cluster.connect().execute(f"TRUNCATE {SERVING['keyspace']}.{DEMO_TABLE}")
        finally:
            cluster.shutdown()
        from confluent_kafka.admin import AdminClient, NewTopic
        admin = AdminClient({"bootstrap.servers": "kafka:19092"})
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(45)
        spark_cmd = ["/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
                     "--conf", "spark.executorEnv.PYTHONPATH=/opt/casamove/src",
                     "--conf", "spark.sql.shuffle.partitions=8",
                     "--conf", "spark.jars.ivy=/tmp/casamove-ivy",
                     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
                     "/opt/casamove/src/casamove/streaming/predict_demand.py", "--topic", topic,
                     "--checkpoint", checkpoint, "--table", DEMO_TABLE,
                     "--cassandra-host", "cassandra", "--max-offsets", "2000",
                     "--trigger-interval", "5 seconds"]
        with log_path.open("w", encoding="utf-8") as log:
            PROCESS["spark"] = subprocess.Popen(spark_cmd, stdout=log, stderr=subprocess.STDOUT,
                                                  env={**os.environ, "PYTHONPATH": "/opt/casamove/src"})
            with LOCK:
                STATE.update(status="running", message="Rejeu chronologique en cours")
            producer_cmd = ["python3", "-m", "casamove.ingestion.producer", "--source",
                            str(ROOT / CONFIG["sources"]["porto_trips"]), "--bootstrap-servers",
                            "kafka:19092", "--topic", topic, "--ordered-replay", "--max-events",
                            "10000", "--rate", "100"]
            PROCESS["producer"] = subprocess.Popen(producer_cmd, stdout=log, stderr=subprocess.STDOUT,
                                                     env={**os.environ, "PYTHONPATH": "/opt/casamove/src"})
            code = PROCESS["producer"].wait()
            if code:
                raise RuntimeError(f"Producer exited with code {code}; see {log_path.name}")
            with LOCK:
                STATE.update(published=10000, message="10 000 événements publiés ; calcul Spark en cours")
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                if PROCESS["spark"].poll() is not None:
                    raise RuntimeError(f"Spark exited with code {PROCESS['spark'].returncode}")
                cluster = Cluster(["cassandra"], port=SERVING["cassandra_port"])
                try:
                    count = cluster.connect().execute(
                        f"SELECT COUNT(*) AS n FROM {SERVING['keyspace']}.{DEMO_TABLE}"
                    ).one().n
                finally:
                    cluster.shutdown()
                if count >= 1792:
                    break
                time.sleep(10)
            else:
                raise RuntimeError("Spark did not publish all 1,792 expected forecasts in time")
            with LOCK:
                STATE.update(status="complete", message="Rejeu publié ; prévisions disponibles")
    except Exception as error:
        with LOCK:
            STATE.update(status="error", message=str(error))
    finally:
        if PROCESS["spark"] and PROCESS["spark"].poll() is None:
            PROCESS["spark"].terminate()


class Handler(BaseHTTPRequestHandler):
    def reply(self, payload, status=200):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlsplit(self.path)
        if path.path == "/":
            path = urlsplit("/index.html")
        if path.path in ("/index.html", "/app.js", "/style.css", "/duration.css", "/quality.css", "/navigation.css"):
            file = ROOT / "infra/reporting" / path.path.lstrip("/")
            data = file.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", {".html": "text/html", ".js": "text/javascript",
                                              ".css": "text/css"}[file.suffix] + "; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        query = {key: value[0] for key, value in parse_qs(path.query).items()}
        try:
            if path.path == "/api/zones":
                return self.reply(BOUNDARIES)
            if path.path == "/api/replay/status":
                if STATE["status"] == "running" and STATE.get("topic"):
                    try:
                        from confluent_kafka import Consumer, TopicPartition
                        consumer = Consumer({"bootstrap.servers": "kafka:19092", "group.id": "casamove-reporting-status"})
                        try:
                            _, high = consumer.get_watermark_offsets(
                                TopicPartition(STATE["topic"], 0), timeout=2)
                            STATE["published"] = min(10000, high)
                        finally:
                            consumer.close()
                    except Exception:
                        pass
                return self.reply(dict(STATE))
            if path.path == "/api/health":
                return self.reply({"status": "ok"})
            if path.path not in ("/api/slot", "/api/series", "/api/durations", "/api/quality"):
                return self.reply({"error": "Not found"}, 404)
            table = source_table(query.get("source", "stream"))
            cluster = Cluster(["cassandra"], port=SERVING["cassandra_port"])
            try:
                session = cluster.connect()
                if path.path == "/api/durations":
                    return self.reply(read_duration_stats(session))
                if path.path == "/api/quality":
                    return self.reply(read_quality_stats(session))
                if path.path == "/api/slot":
                    target = slot(query["slot"]) if "slot" in query else latest_slot(session, table)
                    forecasts = read_forecasts(session, table, target) if target else []
                    try:
                        actuals = read_actuals(session, target) if target else {}
                    except Exception:
                        actuals = {}
                    for row in forecasts:
                        row["actual"] = actuals.get(row["zone_id"])
                    if target and forecasts:
                        previous = {row["zone_id"]: row["prediction"] for row in
                                    read_forecasts(session, table, target - timedelta(minutes=30))}
                        for row in forecasts:
                            row["previous_prediction"] = previous.get(row["zone_id"])
                    return self.reply({"slot": iso(target) if target else None, "source": query.get("source", "stream"),
                                       "split": ("test" if target and target.month >= 5 and target.year == 2014
                                                 else "validation" if target and target.month == 4 and target.year == 2014
                                                 else "train"), "zones": forecasts})
                begin, end = slot(query["from"]), slot(query["to"])
                return self.reply(read_series(session, table, query["zone"], begin, end))
            finally:
                cluster.shutdown()
        except (KeyError, ValueError) as error:
            self.reply({"error": str(error)}, 400)
        except Exception as error:
            self.reply({"error": str(error)}, 503)

    def do_POST(self):
        if self.path != "/api/replay/start":
            return self.reply({"error": "Not found"}, 404)
        origin = self.headers.get("Origin")
        if origin and origin not in ("http://localhost:8088", "http://127.0.0.1:8088"):
            return self.reply({"error": "Invalid origin"}, 403)
        try:
            self.reply(start_replay(), 202)
        except ValueError as error:
            self.reply({"error": str(error)}, 409)


def main():
    ensure_schema("cassandra", SERVING["cassandra_port"], SERVING["keyspace"], DEMO_TABLE)
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()


if __name__ == "__main__":
    main()
