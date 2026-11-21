"""Shared input schema for the trained Spark inference pipelines."""

INFERENCE_TYPES = dict(
    zip(
        [
            "zone_id",
            "slot_start",
            "demand",
            "calendar_month",
            "calendar_day_of_week",
            "calendar_slot",
            "population_2024",
            "households_2024",
            "area_km2",
            "density_per_km2",
            "lag_1",
            "lag_48",
            "lag_336",
            "mean_4",
        ],
        [
            "string",
            "timestamp",
            "bigint",
            "int",
            "int",
            "bigint",
            "double",
            "double",
            "double",
            "double",
            "bigint",
            "bigint",
            "bigint",
            "double",
        ],
    )
)
