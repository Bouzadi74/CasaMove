from datetime import datetime, timedelta

import pytest

from casamove.batch.demand import (
    build_features,
    build_grid,
    demand_settings,
    load_static_values,
    split_boundaries,
)
from casamove.config import load_config


@pytest.fixture(scope="module")
def spark():
    sql = pytest.importorskip("pyspark.sql")
    session = (
        sql.SparkSession.builder.master("local[2]")
        .appName("casamove-test-demand")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        yield session
    finally:
        session.stop()


def test_period_and_split_boundaries():
    config = load_config()
    start, end, minutes = demand_settings(config)
    assert (end - start).days == 365
    assert minutes == 30
    assert split_boundaries(config) == (datetime(2014, 4, 1), datetime(2014, 5, 1))


def test_static_csv_maps_density_2024_to_ml_feature(tmp_path):
    source = tmp_path / "arrondissements.csv"
    source.write_text(
        "code,commune_code,population_2024,households_2024,area_km2,density_2024\n"
        "06.141.01.01,06.141.01.0,100,25,2.0,50.0\n",
        encoding="utf-8",
    )
    assert load_static_values(source, {"06.141.01.01"}) == {
        "06.141.01.01": (100.0, 25.0, 2.0, 50.0)
    }


def test_grid_has_zeros_keeps_month_boundary_and_excludes_end(spark):
    start = datetime(2014, 3, 31, 23, 30)
    midnight = datetime(2014, 4, 1)
    end = datetime(2014, 4, 1, 0, 30)
    values = ", ".join(f"('01', TIMESTAMP '{time}')" for time in (start, start, midnight, end))
    trips = spark.sql(f"SELECT * FROM VALUES {values} AS trips(zone_id, slot_start)")
    rows = build_grid(spark, trips, {"01", "02"}, start, end, 30).collect()
    assert {(row.zone_id, row.demand) for row in rows} == {("01", 2), ("01", 1), ("02", 0)}
    assert len(rows) == 4
    assert sum(row.demand for row in rows) == 3


def test_future_counts_cannot_change_prior_features_and_label_controls_split(spark):
    config = load_config()
    start = datetime(2014, 3, 31, 22)
    step = timedelta(minutes=30)
    values = ", ".join(
        f"('A', TIMESTAMP '{start + index * step}', {value}L)"
        for index, value in enumerate([0, 2, 4, 6, 12])
    )
    grid = spark.sql(f"SELECT * FROM VALUES {values} AS grid(zone_id, slot_start, demand)")
    attributes = spark.sql("SELECT 'A' AS zone_id, 1.0D AS population_2024")
    modified = grid.selectExpr("zone_id", "slot_start",
                               "if(demand = 12, 99L, demand) AS demand")
    before = build_features(grid, attributes, config).orderBy("slot_start").collect()
    after = build_features(modified, attributes, config).orderBy("slot_start").collect()
    label = config["project"]["target_column"]
    assert len(before) == len(after) == 4
    assert before[0].lag_1 is None and before[2].mean_4 is None
    assert before[3].lag_1 == 4 and before[3].mean_4 == 3.0
    assert before[3].lag_48 is None and before[3].lag_336 is None
    assert before[2].split == "train" and before[3].split == "validation"
    assert before[3][label] == 12 and after[3][label] == 99
    assert [{k: v for k, v in row.asDict().items() if k != label} for row in before] == [
        {k: v for k, v in row.asDict().items() if k != label} for row in after
    ]

def test_baseline_fallback_uses_only_train_and_weekly_history_uses_target_time(spark):
    from casamove.ml.forecast import baseline_predictions

    history = spark.sql("""
        SELECT * FROM VALUES
            ('a', TIMESTAMP '2014-03-10 12:30:00', 2L),
            ('a', TIMESTAMP '2014-03-11 12:30:00', 6L)
        AS history(zone_id, target_slot_start, label)
    """)
    rows = spark.sql("""
        SELECT * FROM VALUES
            ('a', TIMESTAMP '2014-04-07 12:30:00', 500L),
            ('a', TIMESTAMP '2014-04-07 13:00:00', 900L),
            ('b', TIMESTAMP '2014-04-07 12:30:00', 600L)
        AS evaluation(zone_id, target_slot_start, label)
    """)
    grid = spark.sql("""
        SELECT * FROM VALUES
            ('a', TIMESTAMP '2014-03-31 12:30:00', 0L),
            ('a', TIMESTAMP '2014-03-31 12:00:00', 77L),
            ('a', TIMESTAMP '2014-04-07 12:30:00', 500L)
        AS gold(zone_id, slot_start, demand)
    """)
    predictions = baseline_predictions(history, rows, grid, "label", 30, "UTC")
    assert [(row.historical, row.weekly) for row in
            predictions.orderBy("zone_id", "target_slot_start").collect()] == [(4, 0), (4, 4), (4, 4)]
