# Data contract

## Raw trip event

Required Porto fields:

- `TRIP_ID`: unique trip identifier.
- `TIMESTAMP`: Unix start timestamp.
- `POLYLINE`: ordered longitude/latitude pairs.
- `MISSING_DATA`: invalid-data indicator.
- `TAXI_ID` and `CALL_TYPE`: retained descriptive fields.

`DAY_TYPE` is retained for traceability but is not trusted as a temporal feature.

## Gold demand record

| Field | Type | Meaning |
|---|---|---|
| `zone_id` | string | Stable arrondissement code |
| `slot_start` | timestamp | Start of a 30-minute interval |
| `demand` | long | Trips starting in the zone during the interval |
| `demand_next_30min` | long | Demand in the immediately following interval |

The table must contain every zone-slot combination in the supported time range, including `demand = 0`.

## Quality evidence

Every batch must publish input row count, duplicate count, invalid/missing trajectory count, coordinate rejection count, unmatched-zone count, and accepted row count.

