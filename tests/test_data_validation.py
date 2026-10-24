import csv
import json
from pathlib import Path

from casamove.data_validation import inspect_porto, inspect_zones


def test_inspect_porto_counts_exclusive_rejection_reasons(tmp_path: Path) -> None:
    source = tmp_path / "train.csv"
    columns = [
        "TRIP_ID",
        "CALL_TYPE",
        "ORIGIN_CALL",
        "ORIGIN_STAND",
        "TAXI_ID",
        "TIMESTAMP",
        "DAY_TYPE",
        "MISSING_DATA",
        "POLYLINE",
    ]
    with source.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        missing_row = dict.fromkeys(columns, "")
        missing_row.update(TRIP_ID="1", TIMESTAMP="1", MISSING_DATA="True")
        writer.writerow(missing_row)
        short_row = dict.fromkeys(columns, "")
        short_row.update(
            TRIP_ID="2", TAXI_ID="2", TIMESTAMP="2", MISSING_DATA="False", POLYLINE="[]"
        )
        writer.writerow(short_row)
        valid_row = dict.fromkeys(columns, "")
        valid_row.update(
            TRIP_ID="3",
            TAXI_ID="3",
            TIMESTAMP="3",
            MISSING_DATA="False",
            POLYLINE="[[1,2],[3,4]]",
        )
        writer.writerow(valid_row)

    report = inspect_porto(source)

    assert report["rows_scanned"] == 3
    assert report["rejected_missing_data"] == 1
    assert report["rejected_short_polyline"] == 1
    assert report["accepted_rows"] == 1


def test_inspect_zones_requires_matching_codes(tmp_path: Path) -> None:
    attributes = tmp_path / "arrondissements.csv"
    attributes.write_text(
        "code,commune_code\n06.141.01.01,06.141.01.0\n", encoding="utf-8"
    )
    boundaries = tmp_path / "arrondissements.geojson"
    boundaries.write_text(
        json.dumps(
            {
                "type": "FeatureCollection",
                "features": [
                    {"type": "Feature", "properties": {"code": "06.141.01.01"}, "geometry": None}
                ],
            }
        ),
        encoding="utf-8",
    )

    report = inspect_zones(attributes, boundaries)

    assert report["casablanca_attribute_rows"] == 1
    assert report["codes_match"] is True
