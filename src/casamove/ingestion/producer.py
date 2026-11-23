from __future__ import annotations

import argparse
import csv
import heapq
import json
import os
import tempfile
import time
from collections.abc import Iterator
from contextlib import ExitStack
from datetime import datetime
from datetime import timezone as _timezone
from itertools import islice
from pathlib import Path
from typing import Any

DEFAULT_SOURCE = Path("data/raw/porto/train.csv")
DEFAULT_TOPIC = "casamove.raw.trips"
SORT_CHUNK_SIZE = 25_000
UTC = _timezone.utc  # noqa: UP017 - Keep the event module importable on Python 3.8.


def iter_trip_events(
    source: Path, start_row: int = 0, max_events: int | None = None
) -> Iterator[dict[str, Any]]:
    """Read Porto trips lazily and emit a stable JSON-compatible event contract."""
    with source.open("r", encoding="utf-8", newline="") as stream:
        stop_row = None if max_events is None else start_row + max_events
        for row in islice(csv.DictReader(stream), start_row, stop_row):
            timestamp = int(row["TIMESTAMP"])
            polyline = json.loads(row["POLYLINE"])
            yield {
                "schema_version": 1,
                "trip_id": row["TRIP_ID"],
                "event_timestamp": timestamp,
                "event_time_utc": datetime.fromtimestamp(timestamp, UTC).isoformat(),
                "taxi_id": int(row["TAXI_ID"]),
                "call_type": row["CALL_TYPE"],
                "origin_call": row["ORIGIN_CALL"] or None,
                "origin_stand": row["ORIGIN_STAND"] or None,
                "day_type": row["DAY_TYPE"],
                "missing_data": row["MISSING_DATA"].strip().lower() == "true",
                "polyline": polyline,
                "ingested_at_utc": datetime.now(UTC).isoformat(),
            }


def iter_ordered_trip_events(
    source: Path, start_row: int = 0, max_events: int | None = None,
    chunk_size: int = SORT_CHUNK_SIZE,
) -> Iterator[dict[str, Any]]:
    """Externally sort a replay by event time, retaining CSV order for ties."""
    if chunk_size < 1:
        raise ValueError("chunk_size must be positive")
    with tempfile.TemporaryDirectory(prefix="casamove-replay-") as directory:
        chunks = []
        pending = []
        for ordinal, event in enumerate(iter_trip_events(source, start_row, max_events)):
            pending.append((event["event_timestamp"], ordinal, event))
            if len(pending) >= chunk_size:
                chunks.append(_write_sorted_chunk(Path(directory), len(chunks), pending))
                pending = []
        if pending:
            chunks.append(_write_sorted_chunk(Path(directory), len(chunks), pending))
        with ExitStack() as stack:
            streams = [stack.enter_context(path.open("r", encoding="utf-8")) for path in chunks]
            merged = heapq.merge(*(
                (json.loads(line) for line in stream) for stream in streams
            ), key=lambda item: (item[0], item[1]))
            for _, _, event in merged:
                yield event


def _write_sorted_chunk(directory: Path, index: int, events: list) -> Path:
    path = directory / f"{index:06d}.jsonl"
    events.sort(key=lambda item: (item[0], item[1]))
    with path.open("w", encoding="utf-8") as stream:
        for item in events:
            stream.write(json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n")
    return path


def delivery_report(error: Any, message: Any) -> None:
    if error is not None:
        raise RuntimeError(f"Kafka delivery failed: {error}")


def publish(
    source: Path,
    bootstrap_servers: str,
    topic: str,
    max_events: int | None,
    rate: float,
    start_row: int = 0,
    ordered_replay: bool = False,
    sort_chunk_size: int = SORT_CHUNK_SIZE,
) -> int:
    from confluent_kafka import Producer

    if not source.is_file():
        raise FileNotFoundError(f"Porto source file not found: {source}")
    if rate < 0:
        raise ValueError("rate must be greater than or equal to zero")
    if start_row < 0 or (max_events is not None and max_events < 1):
        raise ValueError("start_row must be nonnegative and max_events must be positive")

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "casamove-porto-replay",
            "acks": "all",
            "enable.idempotence": True,
        }
    )
    delay = 1.0 / rate if rate else 0.0
    published = 0

    events = (iter_ordered_trip_events(source, start_row, max_events, sort_chunk_size)
              if ordered_replay else iter_trip_events(source, start_row, max_events))
    for event in events:
        payload = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                producer.produce(
                    topic=topic,
                    key=event["trip_id"].encode("utf-8"),
                    value=payload,
                    on_delivery=delivery_report,
                    **({"partition": 0} if ordered_replay else {}),
                )
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
        published += 1
        if delay:
            time.sleep(delay)

    remaining = producer.flush(30)
    if remaining:
        raise RuntimeError(f"{remaining} Kafka message(s) were not delivered")
    return published


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Rejouer les événements Porto dans Kafka")
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("CASAMOVE_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--max-events", type=int, default=None)
    parser.add_argument("--start-row", type=int, default=0, help="index CSV hors entête, base zéro")
    parser.add_argument(
        "--rate",
        type=float,
        default=10.0,
        help="événements par seconde; utiliser 0 pour désactiver la limitation",
    )
    parser.add_argument("--ordered-replay", action="store_true",
                        help="trier par temps evenement pour un rejeu historique reproductible")
    parser.add_argument("--sort-chunk-size", type=int, default=SORT_CHUNK_SIZE)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    count = publish(
        source=args.source,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        max_events=args.max_events,
        rate=args.rate,
        start_row=args.start_row,
        ordered_replay=args.ordered_replay,
        sort_chunk_size=args.sort_chunk_size,
    )
    print(f"{count} événement(s) confirmé(s) dans {args.topic}, lignes [{args.start_row}, {args.start_row + count})")


if __name__ == "__main__":
    main()
