"""Expose Cassandra predictions to Grafana and metrics to Prometheus."""

# ruff: noqa: UP017 - the Spark image runs Python 3.8

from __future__ import annotations

import csv
import json
import os
from datetime import timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import yaml


def target_time(milliseconds: str, slot_minutes: int):
    """Return a UTC target-slot start from Grafana's epoch-millisecond macro."""
    from datetime import datetime

    instant = datetime.fromtimestamp(int(milliseconds) / 1000, tz=timezone.utc)
    epoch = int(instant.timestamp())
    return datetime.fromtimestamp(epoch - epoch % (slot_minutes * 60), tz=timezone.utc)


def prediction_table(serving: dict, source: str | None) -> str:
    """Map a fixed dashboard source to a configured Cassandra table."""
    if source in (None, "batch"):
        return serving["predictions_table"]
    if source == "stream":
        return serving["streaming_predictions_table"]
    raise ValueError("source must be batch or stream")


def read_zone_names(path: Path) -> dict[str, str]:
    """Load the canonical arrondissement code/name reference for display."""
    names = {}
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            code, name = row["code"].strip(), row["name_fr"].strip()
            if not code or not name or code in names:
                raise ValueError(f"Invalid or duplicate arrondissement label: {code!r}")
            names[code] = name
    if not names:
        raise ValueError("Arrondissement reference is empty")
    return names


def forecast_rows(session, keyspace: str, table: str, mode: str, to: str | None,
                  slot_minutes: int, zone_names: dict[str, str]) -> list[dict]:
    from casamove.serving.batch_predictions import validate_identifier

    qualified = f"{validate_identifier(keyspace, 'keyspace')}.{validate_identifier(table, 'table')}"
    zones = sorted(row.zone_id for row in session.execute(f"SELECT DISTINCT zone_id FROM {qualified}"))
    missing = set(zones) - zone_names.keys()
    if missing:
        raise ValueError(f"Missing arrondissement names for codes: {sorted(missing)}")
    if mode == "latest":
        latest = [session.execute(
            f"SELECT target_slot_start FROM {qualified} WHERE zone_id = %s "
            "ORDER BY target_slot_start DESC LIMIT 1", (zone,)
        ).one() for zone in zones]
        available = [row.target_slot_start for row in latest if row is not None]
        if not available:
            return []
        target = min(available)
    elif mode == "historical" and to is not None:
        target = target_time(to, slot_minutes)
    else:
        raise ValueError("mode must be latest or historical; historical requires to")

    rows = []
    for zone in zones:
        row = session.execute(
            f"SELECT prediction, model_name FROM {qualified} "
            "WHERE zone_id = %s AND target_slot_start = %s",
            (zone, target),
        ).one()
        if row is not None:
            rows.append({"zone_id": zone, "zone_name": zone_names[zone],
                         "target_slot_start": target.replace(tzinfo=timezone.utc)
                         .isoformat().replace("+00:00", "Z"), "prediction": row.prediction,
                         "model_name": row.model_name})
    return sorted(rows, key=lambda row: row["prediction"], reverse=True)


def history_rows(session, keyspace: str, table: str, zone: str, mode: str,
                 start: str | None, end: str | None, slot_minutes: int) -> list[dict]:
    from datetime import timedelta

    from casamove.serving.batch_predictions import validate_identifier

    if not zone or not all(char.isdigit() or char == "." for char in zone):
        raise ValueError("invalid zone_id")
    qualified = f"{validate_identifier(keyspace, 'keyspace')}.{validate_identifier(table, 'table')}"
    if mode == "latest":
        row = session.execute(
            f"SELECT target_slot_start FROM {qualified} WHERE zone_id = %s "
            "ORDER BY target_slot_start DESC LIMIT 1", (zone,)
        ).one()
        if row is None:
            return []
        finish = row.target_slot_start.replace(tzinfo=timezone.utc)
        begin = finish - timedelta(days=7)
    elif mode == "historical" and start is not None and end is not None:
        begin, finish = target_time(start, slot_minutes), target_time(end, slot_minutes)
        if finish < begin or finish - begin > timedelta(days=31):
            raise ValueError("historical range must span 0 to 31 days")
    else:
        raise ValueError("mode must be latest or historical; historical requires from and to")
    result = session.execute(
        f"SELECT target_slot_start, prediction FROM {qualified} WHERE zone_id = %s "
        "AND target_slot_start >= %s AND target_slot_start <= %s LIMIT 1500",
        (zone, begin, finish),
    )
    return [{"target_slot_start": row.target_slot_start.replace(tzinfo=timezone.utc)
             .isoformat().replace("+00:00", "Z"), "prediction": row.prediction}
            for row in result]


def collect_metrics(session, keyspace: str, table: str) -> str:
    from casamove.serving.batch_predictions import validate_identifier

    qualified = f"{validate_identifier(keyspace, 'keyspace')}.{validate_identifier(table, 'table')}"
    zones = sorted(row.zone_id for row in session.execute(f"SELECT DISTINCT zone_id FROM {qualified}"))
    count = session.execute(f"SELECT COUNT(*) AS n FROM {qualified}").one().n
    lines = [
        "# HELP casamove_predictions_count Stored prediction rows in Cassandra.",
        "# TYPE casamove_predictions_count gauge",
        f"casamove_predictions_count {count}",
        "# HELP casamove_prediction_zones Zones with stored predictions.",
        "# TYPE casamove_prediction_zones gauge",
        f"casamove_prediction_zones {len(zones)}",
        "# HELP casamove_prediction_latest Latest predicted trip count by zone.",
        "# TYPE casamove_prediction_latest gauge",
        "# HELP casamove_prediction_target_timestamp_seconds Target slot time in UTC by zone.",
        "# TYPE casamove_prediction_target_timestamp_seconds gauge",
    ]
    for zone in zones:
        if not zone or not all(char.isdigit() or char == "." for char in zone):
            raise ValueError(f"Invalid zone code: {zone!r}")
        row = session.execute(
            f"SELECT target_slot_start, prediction, model_name FROM {qualified} "
            "WHERE zone_id = %s ORDER BY target_slot_start DESC LIMIT 1",
            (zone,),
        ).one()
        if row is None:
            continue
        model = row.model_name
        if not model or not all(char.islower() or char.isdigit() or char == "_" for char in model):
            raise ValueError(f"Invalid model name: {model!r}")
        target = row.target_slot_start.replace(tzinfo=timezone.utc).timestamp()
        labels = f'zone_id="{zone}",model_name="{model}"'
        lines.append(f"casamove_prediction_latest{{{labels}}} {row.prediction}")
        lines.append(f"casamove_prediction_target_timestamp_seconds{{{labels}}} {target}")
    return "\n".join(lines) + "\n"


def main() -> None:
    from cassandra.cluster import Cluster

    config_path = Path(os.environ.get("CASAMOVE_CONFIG", "config/casamove.yaml"))
    configuration = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    serving = configuration["serving"]
    root = config_path.resolve().parent.parent
    zone_names = read_zone_names(root / configuration["sources"]["arrondissement_attributes"])
    slot_minutes = configuration["project"]["slot_minutes"]
    host = os.environ.get("CASAMOVE_CASSANDRA_HOST", serving["cassandra_host"])
    cluster = Cluster([host], port=serving["cassandra_port"])
    session = cluster.connect()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            request = urlsplit(self.path)
            if request.path not in ("/health", "/metrics", "/api/forecasts", "/api/history"):
                self.send_error(404)
                return
            try:
                if request.path == "/health":
                    body = "ok"
                    content_type = "text/plain; charset=utf-8"
                elif request.path == "/metrics":
                    body = collect_metrics(session, serving["keyspace"], serving["predictions_table"])
                    content_type = "text/plain; version=0.0.4; charset=utf-8"
                else:
                    query = parse_qs(request.query)
                    value = lambda name: query.get(name, [None])[0]
                    table = prediction_table(serving, value("source"))
                    if request.path == "/api/forecasts":
                        rows = forecast_rows(session, serving["keyspace"],
                                             table,
                                             value("mode"), value("to"), slot_minutes,
                                             zone_names)
                    else:
                        rows = history_rows(session, serving["keyspace"],
                                            table, value("zone_id"),
                                            value("mode"), value("from"), value("to"),
                                            slot_minutes)
                    body = json.dumps(rows)
                    content_type = "application/json; charset=utf-8"
            except (ValueError, OverflowError) as error:
                self.send_error(400, str(error))
                return
            except Exception as error:  # noqa: BLE001 - every scrape failure must return 503
                self.log_error("Cassandra query failed: %s", error)
                self.send_error(503)
                return
            payload = body.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    try:
        HTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
