import json

import pytest

from casamove.serving.batch_predictions import (
    read_selection,
    validate_identifier,
    validate_split,
)


@pytest.mark.parametrize("split", ["train", "validation", "test", "all"])
def test_validate_supported_splits(split: str) -> None:
    assert validate_split(split) == split


def test_validate_rejects_unknown_split() -> None:
    with pytest.raises(ValueError, match="Unknown split"):
        validate_split("production")


@pytest.mark.parametrize("name", ["casamove", "demand_predictions", "table_1"])
def test_validate_accepts_cassandra_identifiers(name: str) -> None:
    assert validate_identifier(name, "table") == name


@pytest.mark.parametrize("name", ["CasaMove", "keyspace.table", "bad-name", "1table"])
def test_validate_rejects_unsafe_cassandra_identifiers(name: str) -> None:
    with pytest.raises(ValueError, match="Invalid Cassandra"):
        validate_identifier(name, "table")


def test_read_selection_returns_validated_model_location(tmp_path) -> None:
    selection = tmp_path / "selection.json"
    selection.write_text(
        json.dumps({"run_id": "2ec889b70d774442aae33856d50e074e", "chosen": "gbt"}),
        encoding="utf-8",
    )

    assert read_selection(selection) == (
        "2ec889b70d774442aae33856d50e074e",
        "gbt",
    )


def test_read_selection_rejects_path_traversal(tmp_path) -> None:
    selection = tmp_path / "selection.json"
    selection.write_text(
        json.dumps({"run_id": "../outside", "chosen": "gbt"}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="run_id"):
        read_selection(selection)
