"""Deterministic academic Porto-to-Casablanca point mapping."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def _rings(geometry: dict[str, Any]) -> list[list[list[list[float]]]]:
    if geometry["type"] == "Polygon":
        return [geometry["coordinates"]]
    if geometry["type"] == "MultiPolygon":
        return geometry["coordinates"]
    raise ValueError(f"Unsupported geometry type: {geometry['type']}")


def _in_ring(x: float, y: float, ring: list[list[float]]) -> bool:
    inside = False
    previous = ring[-1]
    for point in ring:
        x1, y1 = previous[:2]
        x2, y2 = point[:2]
        if (y1 > y) != (y2 > y):
            crossing = x1 + (y - y1) * (x2 - x1) / (y2 - y1)
            if x < crossing:
                inside = not inside
        previous = point
    return inside


def _in_polygon(x: float, y: float, rings: list[list[list[float]]]) -> bool:
    return _in_ring(x, y, rings[0]) and not any(
        _in_ring(x, y, hole) for hole in rings[1:]
    )


def load_zones(path: str | Path, expected_count: int = 16) -> tuple[list[dict[str, Any]], tuple[float, ...]]:
    with Path(path).open(encoding="utf-8") as stream:
        features = json.load(stream)["features"]
    zones = []
    coordinates = []
    for feature in features:
        polygons = _rings(feature["geometry"])
        code = str(feature["properties"]["code"]).strip()
        if not code:
            raise ValueError("Empty Casablanca zone code")
        zones.append({"code": code, "polygons": polygons})
        for polygon in polygons:
            coordinates.extend(polygon[0])
    if len(zones) != expected_count or len({zone["code"] for zone in zones}) != expected_count:
        raise ValueError(f"Expected exactly {expected_count} distinct Casablanca zones")
    return zones, (
        min(point[0] for point in coordinates),
        min(point[1] for point in coordinates),
        max(point[0] for point in coordinates),
        max(point[1] for point in coordinates),
    )


def map_origin(
    longitude: float | None,
    latitude: float | None,
    source_bbox: tuple[float, float, float, float],
    zones: list[dict[str, Any]],
    target_bbox: tuple[float, float, float, float],
) -> tuple[float | None, float | None, str | None, str | None]:
    """Return projected point, zone code, and a rejection reason if unmatched."""
    if longitude is None or latitude is None:
        return None, None, None, "invalid_coordinate"
    sx0, sy0, sx1, sy1 = source_bbox
    tx0, ty0, tx1, ty1 = target_bbox
    if sx1 <= sx0 or sy1 <= sy0:
        raise ValueError("Invalid Porto bounding box")
    if not (sx0 <= longitude <= sx1 and sy0 <= latitude <= sy1):
        return None, None, None, "outside_porto_bbox"
    x = tx0 + (longitude - sx0) / (sx1 - sx0) * (tx1 - tx0)
    y = ty0 + (latitude - sy0) / (sy1 - sy0) * (ty1 - ty0)
    matching = [
        zone["code"]
        for zone in zones
        if any(_in_polygon(x, y, polygon) for polygon in zone["polygons"])
    ]
    if len(matching) != 1:
        return x, y, None, "unmatched_zone" if not matching else "ambiguous_zone"
    return x, y, matching[0], None
