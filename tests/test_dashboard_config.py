"""Guard the Infinity query fields required by its browser client."""

import json
from pathlib import Path


def test_forecast_dashboard_queries_include_http_and_output_options():
    dashboard_path = Path(__file__).resolve().parents[1] / "infra/grafana/dashboards/casamove-predictions.json"
    dashboard = json.loads(dashboard_path.read_text(encoding="utf-8"))
    panels = {panel["type"]: panel for panel in dashboard["panels"]}
    assert "source" in {item["name"] for item in dashboard["templating"]["list"]}

    for kind, expected_format in (("table", "table"), ("timeseries", "timeseries")):
        target = panels[kind]["targets"][0]
        assert panels[kind]["datasource"]["uid"] == "casamove-forecasts"
        assert target["parser"] == "backend"
        assert target["url_options"]["method"] == "GET"
        assert target["format"] == expected_format
        assert "source=${source}" in target["url"]
