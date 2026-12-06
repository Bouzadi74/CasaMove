# CasaMove Agent Context

This guidance applies to the entire repository.

## Project objective

- Build a seven-week academic Big Data pipeline that predicts taxi-trip demand for each of Casablanca's 16 arrondissements 30 minutes ahead.
- Use Porto Taxi Trajectories as the single trip-event source. Spatially map its origins to Casablanca for the academic scenario; never claim the trips were observed in Casablanca.
- Use HCP RGPH 2024 and Morocco Communes/OpenStreetMap for static zone metadata. Weather is optional and must be retained only if it improves validation results.

## Fixed data and ML decisions

- One event is a trip start. Event ID is `TRIP_ID`; event time is `TIMESTAMP`; origin is the first coordinate in `POLYLINE`.
- Drop invalid `MISSING_DATA` rows and empty/short trajectories; report every rejection rate.
- Build a complete 30-minute zone-time grid, including zero-demand slots.
- Target: `demand_next_30min`, the next slot's observed trip-start count.
- Use chronological splits only. Fit transformations on training data only and prevent future leakage in lag/rolling features.
- Compare two naive baselines with Linear Regression, Random Forest Regressor, and GBT Regressor. Report RMSE and MAE globally and per zone.

## Engineering conventions

- Python package code lives under `src/casamove`; tests mirror it under `tests`.
- Keep raw data immutable. Write successive outputs to `bronze`, `silver`, `gold`, and `features`.
- Do not commit datasets, checkpoints, models, logs, secrets, or generated outputs.
- Use English for identifiers and code; use French for academic deliverables and user-facing project documentation.
- Centralize settings in `config/casamove.yaml` and environment variables. Never hard-code local absolute paths.
- Prefer small idempotent jobs with explicit inputs and outputs. Add tests for schemas, time splitting, aggregation, and leakage prevention.

## Intended platform

- Kafka ingestion, HDFS/Parquet storage, Spark SQL batch processing, Spark ML training, Spark Structured Streaming inference, Cassandra serving, and optional Grafana dashboards.
- Required cluster target: one Spark master, two workers, one HDFS NameNode, two DataNodes, HDFS replication factor 2.

## Before changing a decision

- Read the versioned decisions in `docs/decisions.md`. If available locally, also consult the Step 0 validation document in `output/docx`; `output/` is intentionally excluded from Git.
- Record material scope, data, target, split, or architecture changes in `docs/decisions.md`.

## Relais des semaines 3 et 4

- Silver réutilise le producteur, l’archive Bronze et la projection académique. Les options de plage CSV et le comportement de reprise sont décrits dans `docs/semaine-3-4.md`.
- Gold et la table ML sont construits par `scripts/week3-run.ps1 -Stage Grid` et `-Stage Features`. Utiliser `scripts/week3-verify.ps1 -Section All` et `python -m pytest -q tests`.
- Le 18 novembre 2026, le CSV complet a été traité sur le cluster : 1 712 680 messages Bronze (dont 2 010 essais précédents), 1 655 110 courses Silver uniques, 280 320 lignes Gold et 280 304 lignes features. `week3-verify.ps1 -Section All` et 17 tests en conteneur Spark ont réussi. Les quatre captures du compte rendu restent à joindre.
- Mesbah Saad reprend le contrat de `docs/data-contract.md` après contrôle du superviseur.

## Relais de la semaine 5

- Le contrat d’inférence et les commandes sont décrits dans `docs/modelisation.md`. Exécuter `scripts/ml-run.ps1` pour les sections `Baselines`, `Models`, puis `Evaluation`. Lancer `scripts/ml-verify.ps1 -Section All` avant le relais.
- Pour reconstruire localement les tables des semaines 3 et 4, voir les liens, le filtrage Casablanca et les empreintes dans `data/README.md`.
- Après reprise du checkpoint Bronze, les vérifications Silver, Gold et Features ont réussi sur l’intégralité de Porto. Le rapport de modélisation décrit la récupération locale et les effectifs.

- La vérification ML complète et les 18 tests Spark réussissent. Le PipelineModel GBT retenu se recharge depuis `models/2ec889b70d774442aae33856d50e074e/gbt` sous Spark 3.5.1.

## Relais de la semaine 6

- L'inférence Kafka de Nasr est décrite dans `docs/streaming.md`. Le contrôle du 23 novembre 2026 a confirmé 44 tests dans Spark et une démonstration de panne/reprise : 16 lignes partielles, 32 après reprise, puis 48 sur 16 zones.
- Un essai isolé de 10 000 événements Porto non triés a produit 1 792 prévisions ; 392 événements ont été rejetés comme tardifs. Le mode producteur `--ordered-replay` trie maintenant les événements. Sur les mêmes 10 000 lignes, 1 792 prévisions ont été publiées dans `demand_predictions_stream` avec zéro rejet tardif.
- Le tableau de bord choisit désormais la table batch `demand_predictions` ou la table streaming `demand_predictions_stream`. La suite complète de 46 tests passe dans le conteneur Spark.
- Le 24 novembre 2026, le rejeu chronologique du CSV entier a traité 1 710 670 événements en 86 micro-lots : 1 655 110 acceptés, zéro rejet tardif et 280 304 prévisions pour les 16 zones dans `demand_predictions_stream`. Les 86 commits HDFS et une relance sans nouveaux offsets ont été vérifiés. Voir `docs/validation-finale.md`.

## Visualisation Cassandra

- `scripts/dashboard-up.ps1` démarre l'API Cassandra en lecture seule, Prometheus et Grafana. Le tableau de bord provisionné dans `infra/grafana` classe les 16 prévisions d'un même créneau et affiche l'historique d'une zone. Il propose le dernier créneau disponible, une plage historique et la source batch ou Kafka. Les données proviennent toujours du Porto projeté ; voir `infra/README.md`.
- Le tableau de bord affiche les noms français et codes des 16 arrondissements. L'API lit `name_fr` depuis le CSV d'attributs configuré, et le menu de courbe garde le code comme valeur sous le nom affiché. Le référentiel local doit être disponible au démarrage de l'exporteur.
- Le 28 novembre 2026, les 16 correspondances CSV/GeoJSON ont été vérifiées, l'API et la requête du panneau Grafana renvoient les noms et codes, et les 48 tests passent dans le conteneur Spark.
- Pour la démonstration Grafana, utiliser la plage historique 24–30 juin 2014 UTC affichée par `scripts/dashboard-up.ps1`. Une URL `from=now-30m` en mode Historique renvoie « No data » puisque les données sont de 2013–2014.
