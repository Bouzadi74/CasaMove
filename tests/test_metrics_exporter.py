# ruff: noqa: UP017 - tests also run in the Python 3.8 Spark image

from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from casamove.serving.metrics_exporter import (
    collect_metrics,
    forecast_rows,
    history_rows,
    prediction_table,
    read_zone_names,
    target_time,
)


class Session:
    def execute(self, query, parameters=None):
        if "DISTINCT zone_id" in query:
            return [SimpleNamespace(zone_id="06.141.01.01")]
        if "COUNT(*)" in query:
            return SimpleNamespace(one=lambda: SimpleNamespace(n=1))
        assert parameters == ("06.141.01.01",)
        return SimpleNamespace(
            one=lambda: SimpleNamespace(
                target_slot_start=datetime(2014, 6, 30, 23, 30),
                prediction=4.5,
                model_name="gbt",
            )
        )


def test_exporter_reports_stored_prediction_and_historical_target():
    metrics = collect_metrics(Session(), "casamove", "demand_predictions")
    assert "casamove_predictions_count 1\n" in metrics
    assert "casamove_prediction_zones 1\n" in metrics
    assert 'casamove_prediction_latest{zone_id="06.141.01.01",model_name="gbt"} 4.5' in metrics
    assert 'casamove_prediction_target_timestamp_seconds{zone_id="06.141.01.01",model_name="gbt"} 1404171000.0' in metrics


class ForecastSession:
    def __init__(self):
        self.zones = ("06.141.01.01", "06.141.01.03")
        self.values = {
            ("06.141.01.01", datetime(2014, 6, 30, 23, 0)): 2.0,
            ("06.141.01.01", datetime(2014, 6, 30, 23, 30)): 3.0,
            ("06.141.01.03", datetime(2014, 6, 30, 23, 0)): 5.0,
            ("06.141.01.03", datetime(2014, 6, 30, 23, 30)): 1.0,
        }

    def execute(self, query, parameters=None):
        if "DISTINCT zone_id" in query:
            return [SimpleNamespace(zone_id=zone) for zone in self.zones]
        if "ORDER BY target_slot_start DESC LIMIT 1" in query:
            zone = parameters[0]
            latest = max(instant for name, instant in self.values if name == zone)
            return SimpleNamespace(one=lambda: SimpleNamespace(target_slot_start=latest))
        if "target_slot_start = %s" in query:
            zone, instant = parameters
            value = self.values.get((zone, instant.replace(tzinfo=None)))
            row = None if value is None else SimpleNamespace(prediction=value, model_name="gbt")
            return SimpleNamespace(one=lambda: row)
        zone, begin, finish = parameters
        return [SimpleNamespace(target_slot_start=instant, prediction=value)
                for (name, instant), value in sorted(self.values.items())
                if name == zone and begin.replace(tzinfo=None) <= instant <= finish.replace(tzinfo=None)]


def test_forecast_ranking_uses_one_target_slot_for_all_zones():
    names = {"06.141.01.01": "Anfa", "06.141.01.03": "Maârif"}
    rows = forecast_rows(ForecastSession(), "casamove", "demand_predictions", "latest", None, 30,
                         names)
    assert [row["zone_id"] for row in rows] == ["06.141.01.01", "06.141.01.03"]
    assert [row["zone_name"] for row in rows] == ["Anfa", "Maârif"]
    assert {row["target_slot_start"] for row in rows} == {"2014-06-30T23:30:00Z"}
    assert [row["prediction"] for row in rows] == [3.0, 1.0]


def test_historical_forecast_floors_to_half_hour():
    instant = str(int(datetime(2014, 6, 30, 23, 47, tzinfo=timezone.utc).timestamp() * 1000))
    names = {"06.141.01.01": "Anfa", "06.141.01.03": "Maârif"}
    rows = forecast_rows(ForecastSession(), "casamove", "demand_predictions", "historical", instant,
                         30, names)
    assert [row["prediction"] for row in rows] == [3.0, 1.0]


def test_forecast_rejects_zone_missing_from_reference():
    with pytest.raises(ValueError, match="Missing arrondissement names"):
        forecast_rows(ForecastSession(), "casamove", "demand_predictions", "latest", None,
                      30, {"06.141.01.01": "Anfa"})


def test_read_zone_names_preserves_accents_and_rejects_duplicate_codes(tmp_path: Path):
    source = tmp_path / "arrondissements.csv"
    source.write_text("code,name_fr\n06.141.01.03,Maârif\n06.141.01.01,Anfa\n", encoding="utf-8")
    assert read_zone_names(source) == {"06.141.01.03": "Maârif", "06.141.01.01": "Anfa"}
    source.write_text("code,name_fr\n06.141.01.03,Maârif\n06.141.01.03,Autre\n", encoding="utf-8")
    with pytest.raises(ValueError, match="duplicate"):
        read_zone_names(source)


def test_zone_history_and_range_limit():
    session = ForecastSession()
    rows = history_rows(session, "casamove", "demand_predictions", "06.141.01.01", "latest", None, None, 30)
    assert len(rows) == 2
    assert rows[-1] == {"target_slot_start": "2014-06-30T23:30:00Z", "prediction": 3.0}
    with pytest.raises(ValueError, match="31 days"):
        history_rows(session, "casamove", "demand_predictions", "06.141.01.01", "historical",
                     "1372636800000", "1404171000000", 30)


def test_target_time_requires_epoch_milliseconds():
    assert target_time("1404172020000", 30) == datetime(2014, 6, 30, 23, 30, tzinfo=timezone.utc)


def test_dashboard_source_selects_only_configured_tables():
    serving = {"predictions_table": "demand_predictions",
               "streaming_predictions_table": "demand_predictions_stream"}
    assert prediction_table(serving, None) == "demand_predictions"
    assert prediction_table(serving, "stream") == "demand_predictions_stream"
    with pytest.raises(ValueError, match="source must be"):
        prediction_table(serving, "arbitrary_table")
