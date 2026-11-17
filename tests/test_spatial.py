import json

import pytest

from casamove.batch.spatial import load_zones, map_origin


def test_affine_mapping_and_zone_assignment(tmp_path):
    source = tmp_path / "zones.geojson"
    source.write_text(
        json.dumps(
            {
                "features": [
                    {"properties": {"code": str(i)},
                     "geometry": {"type": "Polygon", "coordinates": [[
                         [i, 0], [i + 1, 0], [i + 1, 1], [i, 1], [i, 0]
                     ]]}}
                    for i in range(16)
                ]
            }
        ), encoding="utf-8"
    )
    zones, target_bbox = load_zones(source)
    assert map_origin(0.5, 0.5, (0, 0, 16, 1), zones, target_bbox)[2:] == ("0", None)
    assert map_origin(17, 0.5, (0, 0, 16, 1), zones, target_bbox)[3] == "outside_porto_bbox"


def test_zone_reference_requires_sixteen_distinct_codes(tmp_path):
    source = tmp_path / "zones.geojson"
    source.write_text('{"features": []}', encoding="utf-8")
    with pytest.raises(ValueError, match="16 distinct"):
        load_zones(source)
