from __future__ import annotations

import csv
import json
from datetime import datetime
from datetime import timezone as _timezone
from pathlib import Path
from typing import Any

from casamove.contracts import RAW_TRIP_COLUMNS

UTC = _timezone.utc  # noqa: UP017 - Spark's Python 3.8 lacks datetime.UTC.
CASABLANCA_COMMUNE_CODE = "06.141.01.0"


def inspect_porto(source: Path, max_rows: int | None = None) -> dict[str, Any]:
    if not source.is_file():
        raise FileNotFoundError(f"Fichier Porto introuvable : {source}")

    metrics: dict[str, Any] = {
        "path": source.as_posix(),
        "bytes": source.stat().st_size,
        "rows_scanned": 0,
        "accepted_rows": 0,
        "rejected_missing_data": 0,
        "rejected_invalid_timestamp": 0,
        "rejected_invalid_polyline": 0,
        "rejected_short_polyline": 0,
    }
    minimum_timestamp: int | None = None
    maximum_timestamp: int | None = None

    with source.open("r", encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        actual_columns = tuple(reader.fieldnames or ())
        missing_columns = sorted(set(RAW_TRIP_COLUMNS) - set(actual_columns))
        metrics["columns"] = list(actual_columns)
        metrics["missing_required_columns"] = missing_columns
        if missing_columns:
            return metrics

        for row in reader:
            if max_rows is not None and metrics["rows_scanned"] >= max_rows:
                break
            metrics["rows_scanned"] += 1

            if row["MISSING_DATA"].strip().lower() == "true":
                metrics["rejected_missing_data"] += 1
                continue

            try:
                timestamp = int(row["TIMESTAMP"])
            except (TypeError, ValueError):
                metrics["rejected_invalid_timestamp"] += 1
                continue

            try:
                polyline = json.loads(row["POLYLINE"])
            except (TypeError, json.JSONDecodeError):
                metrics["rejected_invalid_polyline"] += 1
                continue
            if not isinstance(polyline, list):
                metrics["rejected_invalid_polyline"] += 1
                continue
            if len(polyline) < 2:
                metrics["rejected_short_polyline"] += 1
                continue

            minimum_timestamp = timestamp if minimum_timestamp is None else min(minimum_timestamp, timestamp)
            maximum_timestamp = timestamp if maximum_timestamp is None else max(maximum_timestamp, timestamp)
            metrics["accepted_rows"] += 1

    metrics["period_start_utc"] = _format_timestamp(minimum_timestamp)
    metrics["period_end_utc"] = _format_timestamp(maximum_timestamp)
    metrics["scan_complete"] = max_rows is None
    return metrics


def inspect_zones(attributes: Path, boundaries: Path) -> dict[str, Any]:
    if not attributes.is_file():
        raise FileNotFoundError(f"CSV des arrondissements introuvable : {attributes}")
    if not boundaries.is_file():
        raise FileNotFoundError(f"GeoJSON des arrondissements introuvable : {boundaries}")

    with attributes.open("r", encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    casablanca_rows = [row for row in rows if row["commune_code"] == CASABLANCA_COMMUNE_CODE]
    attribute_codes = {row["code"] for row in casablanca_rows}

    with boundaries.open("r", encoding="utf-8") as stream:
        geojson = json.load(stream)
    features = geojson.get("features", [])
    boundary_codes = {feature.get("properties", {}).get("code") for feature in features}
    boundary_codes.discard(None)

    return {
        "attributes_path": attributes.as_posix(),
        "boundaries_path": boundaries.as_posix(),
        "attribute_rows_total": len(rows),
        "casablanca_attribute_rows": len(casablanca_rows),
        "geojson_features": len(features),
        "unique_attribute_codes": len(attribute_codes),
        "unique_boundary_codes": len(boundary_codes),
        "codes_match": attribute_codes == boundary_codes,
        "missing_boundaries": sorted(attribute_codes - boundary_codes),
        "missing_attributes": sorted(boundary_codes - attribute_codes),
    }


def inspect_sources(
    porto: Path,
    attributes: Path,
    boundaries: Path,
    max_rows: int | None = None,
) -> dict[str, Any]:
    zones = inspect_zones(attributes, boundaries)
    return {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "zones": zones,
        "porto": inspect_porto(porto, max_rows=max_rows),
    }


def _format_timestamp(value: int | None) -> str | None:
    return datetime.fromtimestamp(value, UTC).isoformat() if value is not None else None

