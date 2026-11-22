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
and target-slot start time.

L'inférence Kafka est implémentée dans `streaming/predict_demand.py`. Chaque
micro-lot valide et projette les départs, complète la grille des 16 zones, calcule
les variables causales avec le même code que le batch et applique le modèle retenu.
Les prévisions sont écrites dans `casamove.demand_predictions_stream`.
Le checkpoint HDFS contient les offsets Spark ainsi que les instantanés de demande
et les prédictions à publier. Une reprise réécrit les mêmes clés Cassandra.
Le [guide streaming](streaming.md) décrit la tolérance aux retards, les limites et
la démonstration de panne après écriture partielle.

## Runtime target

The final container environment must include Kafka, one Spark master and two workers, one HDFS NameNode and two DataNodes with replication factor 2, Cassandra, and optional Grafana. Concrete image versions will be pinned when the local Docker environment is verified.

