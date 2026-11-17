import argparse

import pytest

from casamove.streaming.archive_to_hdfs import (
    APP_NAME,
    DEFAULT_BOOTSTRAP_SERVERS,
    DEFAULT_CHECKPOINT,
    DEFAULT_OUTPUT,
    DEFAULT_REJECTED_OUTPUT,
    DEFAULT_TOPIC,
    EVENT_FIELD_NAMES,
    QUERY_NAME,
    build_parser,
    validate_args,
)


def test_archive_defaults_match_the_docker_cluster(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in (
        "CASAMOVE_KAFKA_BOOTSTRAP_SERVERS",
        "CASAMOVE_KAFKA_RAW_TOPIC",
        "CASAMOVE_HDFS_BRONZE_TRIPS",
        "CASAMOVE_HDFS_REJECTED_JSON",
        "CASAMOVE_HDFS_BRONZE_CHECKPOINT",
        "CASAMOVE_STREAMING_TRIGGER_INTERVAL",
        "CASAMOVE_KAFKA_STARTING_OFFSETS",
    ):
        monkeypatch.delenv(variable, raising=False)

    args = build_parser().parse_args([])

    assert args.bootstrap_servers == DEFAULT_BOOTSTRAP_SERVERS
    assert args.topic == DEFAULT_TOPIC
    assert args.output == DEFAULT_OUTPUT
    assert args.rejected_output == DEFAULT_REJECTED_OUTPUT
    assert args.checkpoint == DEFAULT_CHECKPOINT
    assert args.starting_offsets == "earliest"
    assert APP_NAME == "casamove-bronze-archive"
    assert QUERY_NAME == "casamove_bronze_archive"


def test_archive_contract_matches_the_producer_event() -> None:
    assert EVENT_FIELD_NAMES == (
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


def test_archive_rejects_shared_valid_and_rejected_paths() -> None:
    args = argparse.Namespace(
        bootstrap_servers="kafka:19092",
        topic="casamove.raw.trips",
        output="hdfs://namenode:9000/casamove/bronze/shared",
        rejected_output="hdfs://namenode:9000/casamove/bronze/shared",
        checkpoint="hdfs://namenode:9000/casamove/checkpoints/bronze",
        trigger_interval="30 seconds",
        max_offsets_per_trigger=None,
    )

    with pytest.raises(ValueError, match="different HDFS paths"):
        validate_args(args)


def test_archive_rejects_nonpositive_offset_limit() -> None:
    args = build_parser().parse_args(["--max-offsets-per-trigger", "0"])

    with pytest.raises(ValueError, match="greater than zero"):
        validate_args(args)
