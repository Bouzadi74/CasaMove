# Architecture

```text
Porto CSV replay -> Kafka raw topic -> Spark Structured Streaming
                           |                    |
                           v                    v
                      HDFS bronze       validation + inference
                           |                    |
                           v                    v
                 Spark SQL batch          Cassandra
                           |                    |
                 silver -> gold -> features    +-> optional Grafana
                                      |
                                      v
                           Spark ML training/model
```

## Storage layers

- **Raw:** original downloaded files; immutable and outside Git.
- **Bronze:** parsed events with ingestion metadata and minimal normalization.
- **Silver:** valid trips with extracted origins, zone assignment, and quality flags.
- **Gold:** complete `zone_id x 30-minute slot` demand grid, including zero counts.
- **Features:** target plus time, zone, lag, rolling, demographic, and optional weather columns.

The batch serving job loads the model selected by `models/selection.json`, scores a
configured feature split, and idempotently upserts predictions to Cassandra by zone
and target-slot start time. Kafka-driven stateful inference remains a later stage.

## Runtime target

The final container environment must include Kafka, one Spark master and two workers, one HDFS NameNode and two DataNodes with replication factor 2, Cassandra, and optional Grafana. Concrete image versions will be pinned when the local Docker environment is verified.

