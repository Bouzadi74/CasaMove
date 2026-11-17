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

The table must contain every zone-slot combination in the supported time range, including `demand = 0`.

## Table ML en Parquet

La grille et les features sont respectivement publiées sous `hdfs.gold_demand` et
`hdfs.ml_features` dans `config/casamove.yaml`. La clé unique des deux tables est
`(zone_id, slot_start)`. Trier explicitement par `slot_start, zone_id` à la lecture
pour obtenir un ordre temporel. Les horodatages sont des instants UTC.

| Colonne | Type | Définition |
|---|---|---|
| `zone_id` | string | Code de l’arrondissement de référence |
| `slot_start` | timestamp | Début du créneau courant en UTC |
| `demand` | long | Nombre de départs du créneau courant terminé |
| `lag_1`, `lag_48`, `lag_336` | long | Nombre de départs 30 min, 24 h et 168 h plus tôt en temps écoulé |
| `mean_4` | double | Moyenne des quatre comptes jusqu’au créneau courant inclus |
| `calendar_month`, `calendar_day_of_week` | int | Mois 1–12 et jour 1–7, dimanche = 1, en heure de Porto |
| `calendar_slot` | long | Créneau local de Porto, de 0 à 47 |
| `population_2024`, `households_2024` | double | Population et ménages RGPH 2024 |
| `area_km2`, `density_per_km2` | double | Surface en km² et densité en habitants par km² |
| `target_slot_start` | timestamp | Début du créneau cible en UTC |
| `demand_next_30min` | long | Nombre de départs observés dans le créneau immédiatement suivant |
| `split` | string | Partition chronologique du créneau cible |

Le CSV des attributs utilise `code` ou `zone_id` et les quatre colonnes de contexte
du tableau. S’il contient `commune_code`, seules les lignes de la commune de
Casablanca sont lues. Chaque zone doit avoir une ligne avec des valeurs numériques
valides. Le millésime 2024 est postérieur aux observations Porto de 2013–2014.

Une demande nulle est un compte observé à zéro. Les retards et la moyenne restent
nuls au sens SQL tant que leur historique est incomplet. Le dernier créneau par
zone est retiré de la table ML faute de cible. Les variables calendaires sont
calculées sur le créneau courant en heure de Porto, y compris aux changements
d’heure, tandis que la grille conserve des pas UTC constants.

Pour les créneaux cibles, `train` couvre juillet 2013 à mars 2014, `validation`
avril 2014 et `test` mai à juin 2014. Les bornes UTC du 1er avril et du 1er mai
appartiennent respectivement à la validation et au test. Le premier créneau
de juillet 2013 ne peut pas servir de cible faute de créneau courant antérieur.
Utiliser `split` pour sélectionner les ensembles et ajuster les transformations
apprises uniquement sur `train`. `target_slot_start` et `split` servent au
découpage et au contrôle, et `demand_next_30min` est la cible.

## Quality evidence

Every batch must publish input row count, duplicate count, invalid/missing trajectory count, coordinate rejection count, unmatched-zone count, and accepted row count.
