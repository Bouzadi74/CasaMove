# Data contract

## Raw trip event

Required Porto fields:

- `TRIP_ID`: unique trip identifier.
- `TIMESTAMP`: Unix start timestamp.
- `POLYLINE`: ordered longitude/latitude pairs.
- `MISSING_DATA`: invalid-data indicator.
- `TAXI_ID` and `CALL_TYPE`: retained descriptive fields.

`DAY_TYPE` is retained for traceability but is not trusted as a temporal feature.

## Bronze and Silver records

Bronze Parquet retains the parsed Porto event plus Kafka topic, partition, offset and ingestion time. Each successful micro-batch is stored under `batch_id=<id>`; malformed JSON and missing required fields are written separately under `bronze/rejected-json`.

Silver contains one accepted row per `TRIP_ID`, with `event_time`, `slot_start`, the first Porto coordinate (`origin_longitude`, `origin_latitude`), projected academic coordinates (`mapped_longitude`, `mapped_latitude`), `zone_id`, and Kafka lineage. `slot_start` is the UTC floor to a 30-minute boundary. A separate rejection table stores the exclusive reason and Kafka offset for every rejected Bronze row.

Silver quality reasons are `invalid_trip_id`, `duplicate_trip_id`, `missing_data`, `invalid_timestamp`, `invalid_polyline`, `short_polyline`, `invalid_coordinate`, `outside_porto_bbox`, `unmatched_zone`, and `ambiguous_zone`. Counts and rates use the total Bronze row count as denominator. The coordinate transformation is configured in `config/casamove.yaml` and must never be interpreted as observed Casablanca mobility.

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

