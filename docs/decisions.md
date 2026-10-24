# Decision log

## Accepted at Step 0

- One ML task: 30-minute-ahead demand regression.
- Porto trajectories are the only source of trip events.
- Casablanca's 16 arrondissements are the target spatial representation.
- Chronological development/test split: first ten months versus final two months; the last development month is used for validation.
- Baselines: same slot seven days earlier and historical zone-slot mean.
- Models: regularized linear regression, random forest regression, and gradient-boosted tree regression.
- Metrics: RMSE and MAE, globally and per zone.
- Weather is optional and can be rejected after controlled validation.

Add dated entries below whenever an approved decision changes.

## 24 octobre 2026 - Infrastructure de la semaine 1

- Kafka 4.3.1 fonctionne en mode KRaft avec trois partitions pour `casamove.raw.trips`.
- Spark 3.5.1 utilise Java 17, un master et deux workers d'un cœur et 1 Go chacun.
- Hadoop/HDFS 3.5.0 utilise un NameNode, deux DataNodes et une réplication de 2.
- Le producteur rejoue le CSV de façon paresseuse et contrôlable, sans charger les 1,94 Go en mémoire.

