import csv
from pathlib import Path

from casamove.ingestion.producer import iter_ordered_trip_events, iter_trip_events


def test_iter_trip_events_builds_stable_event_contract(tmp_path: Path) -> None:
    source = tmp_path / "trips.csv"
    with source.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=[
                "TRIP_ID",
                "CALL_TYPE",
                "ORIGIN_CALL",
                "ORIGIN_STAND",
                "TAXI_ID",
                "TIMESTAMP",
                "DAY_TYPE",
                "MISSING_DATA",
                "POLYLINE",
            ],
        )
        writer.writeheader()
        writer.writerow(
            {
                "TRIP_ID": "trip-1",
                "CALL_TYPE": "B",
                "ORIGIN_CALL": "",
                "ORIGIN_STAND": "12",
                "TAXI_ID": "42",
                "TIMESTAMP": "1372636858",
                "DAY_TYPE": "A",
                "MISSING_DATA": "False",
                "POLYLINE": "[[-8.61, 41.14], [-8.62, 41.15]]",
            }
        )

    event = next(iter_trip_events(source))

    assert event["schema_version"] == 1
    assert event["trip_id"] == "trip-1"
    assert event["event_timestamp"] == 1372636858
    assert event["missing_data"] is False
    assert event["polyline"][0] == [-8.61, 41.14]


def test_iter_trip_events_reads_only_the_requested_csv_range(tmp_path: Path) -> None:
    source = tmp_path / "trips.csv"
    source.write_text(
        "TRIP_ID,CALL_TYPE,ORIGIN_CALL,ORIGIN_STAND,TAXI_ID,TIMESTAMP,DAY_TYPE,MISSING_DATA,POLYLINE\n"
        "earlier,B,,,42,invalid,A,False,[]\n"
        "selected,B,,,42,1372636858,A,False,[]\n"
        "later,B,,,42,invalid,A,False,[]\n",
        encoding="utf-8",
    )
    assert [event["trip_id"] for event in iter_trip_events(source, 1, 1)] == ["selected"]


def test_ordered_replay_merges_chunks_and_preserves_csv_order_for_ties(tmp_path: Path) -> None:
    source = tmp_path / "trips.csv"
    rows = [("late", 1372636900), ("tie-a", 1372636800),
            ("early", 1372636700), ("tie-b", 1372636800)]
    with source.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=[
            "TRIP_ID", "CALL_TYPE", "ORIGIN_CALL", "ORIGIN_STAND", "TAXI_ID",
            "TIMESTAMP", "DAY_TYPE", "MISSING_DATA", "POLYLINE",
        ])
        writer.writeheader()
        for trip_id, timestamp in rows:
            writer.writerow({"TRIP_ID": trip_id, "CALL_TYPE": "B", "TAXI_ID": "42",
                             "TIMESTAMP": timestamp, "DAY_TYPE": "A",
                             "MISSING_DATA": "False", "POLYLINE": "[]"})
    ordered = list(iter_ordered_trip_events(source, chunk_size=2))
    assert [event["trip_id"] for event in ordered] == ["early", "tie-a", "tie-b", "late"]
