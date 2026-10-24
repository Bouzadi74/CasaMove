from casamove.contracts import GOLD_DEMAND_COLUMNS, RAW_TRIP_COLUMNS


def test_raw_contract_contains_event_identity_and_time() -> None:
    assert {"TRIP_ID", "TIMESTAMP", "POLYLINE", "MISSING_DATA"} <= set(RAW_TRIP_COLUMNS)


def test_gold_contract_contains_target() -> None:
    assert "demand_next_30min" in GOLD_DEMAND_COLUMNS

