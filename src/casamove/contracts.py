"""Column contracts shared by batch, ML, and streaming jobs."""

RAW_TRIP_COLUMNS = (
    "TRIP_ID",
    "CALL_TYPE",
    "ORIGIN_CALL",
    "ORIGIN_STAND",
    "TAXI_ID",
    "TIMESTAMP",
    "DAY_TYPE",
    "MISSING_DATA",
    "POLYLINE",
)

GOLD_DEMAND_COLUMNS = (
    "zone_id",
    "slot_start",
    "demand",
    "demand_next_30min",
)

