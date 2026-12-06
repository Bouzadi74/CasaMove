"""Guard the Infinity query fields required by its browser client."""

import json
from pathlib import Path

from casamove.serving.metrics_exporter import read_zone_names


def test_forecast_dashboard_queries_include_http_and_output_options():
    dashboard_path = Path(__file__).resolve().parents[1] / "infra/grafana/dashboards/casamove-predictions.json"
    dashboard = json.loads(dashboard_path.read_text(encoding="utf-8"))
    panels = {panel["type"]: panel for panel in dashboard["panels"]}
    assert "source" in {item["name"] for item in dashboard["templating"]["list"]}
    mode = next(item for item in dashboard["templating"]["list"] if item["name"] == "mode")
    assert "2013–2014" in mode["current"]["text"]
    assert dashboard["time"] == {"from": "2014-06-24T00:00:00Z",
                                 "to": "2014-06-30T23:30:00Z"}
    assert "Last 30 minutes" in panels["text"]["options"]["content"]
    zone = next(item for item in dashboard["templating"]["list"] if item["name"] == "zone")
    labels = dict(item.rsplit(" : ", 1) for item in zone["query"].split(","))
    assert len(labels) == 16
    assert labels["Maârif"] == "06.141.01.03"
    assert zone["current"] == {"text": "Anfa", "value": "06.141.01.01"}
    assert panels["timeseries"]["title"].endswith("${zone:text}")
    assert "zone_id=${zone}" in panels["timeseries"]["targets"][0]["url"]
    reference = dashboard_path.parents[3] / "data/raw/morocco_communes/arrondissements.csv"
    if reference.is_file():
        names = read_zone_names(reference)
        assert all(names[code] == name for name, code in labels.items())
    assert [column["selector"] for column in panels["table"]["targets"][0]["columns"][:2]] == [
        "zone_name", "zone_id",
    ]

    for kind, expected_format in (("table", "table"), ("timeseries", "timeseries")):
        target = panels[kind]["targets"][0]
        assert panels[kind]["datasource"]["uid"] == "casamove-forecasts"
        assert target["parser"] == "backend"
        assert target["url_options"]["method"] == "GET"
        assert target["format"] == expected_format
        assert "source=${source}" in target["url"]
