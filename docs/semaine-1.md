# Semaine 1 - Préparation de la plateforme

## Objectif du jalon

Valider le sujet et les données, préparer le dépôt et rendre opérationnels Docker, Kafka, HDFS et Spark. Le jalon est atteint lorsque le cluster distribué fonctionne et qu'un événement Porto peut être publié puis relu dans Kafka.

## Livrables réalisés

- Document de validation de l'étape 0 dans `output/docx`.
- Dépôt structuré, configuration centralisée et contexte persistant dans `AGENTS.md`.
- Dépôt Git initialisé sur la branche `main` ; aucun dépôt distant ni commit n'est créé automatiquement.
- Sources brutes copiées dans `data/raw` et vérifiées par SHA-256.
- Contrôleur reproductible accessible avec `python -m casamove inspect-data`.
- Cluster Docker versionné dans `infra/compose.yaml`.
- Producteur Kafka Python dans `src/casamove/ingestion/producer.py`.
- Scripts `week1-up.ps1` et `week1-verify.ps1`.

## Résultat de l'inventaire complet

- Fichier Porto : 1 942 848 724 octets et 1 710 670 lignes de données.
- Période observée : du 1er juillet 2013 à 00:00:53 UTC au 30 juin 2014 à 23:59:14 UTC.
- Lignes acceptées par les premières règles : 1 674 152.
- `MISSING_DATA = True` : 10 lignes rejetées.
- Trajectoires contenant moins de deux points : 36 508 lignes rejetées.
- Horodatages invalides : 0.
- JSON `POLYLINE` invalide : 0.
- Attributs : 16 lignes Casablanca parmi 41 lignes nationales.
- Géométries : 16 entités GeoJSON.
- Concordance des codes CSV/GeoJSON : complète, sans code manquant.

Le rapport machine correspondant est enregistré dans `output/reports/week1_data_inventory.json`.

## Commandes de démonstration

```powershell
./scripts/week1-up.ps1
./scripts/week1-verify.ps1
```

Le second script vérifie les sept services principaux, les deux DataNodes, les deux workers Spark, publie dix événements et relit un événement depuis Kafka.

## Validation du jalon

Jalon validé le 24 octobre 2026 :

- sept services principaux actifs ;
- Kafka sain, topic `casamove.raw.trips` créé avec trois partitions ;
- dix événements Porto publiés et un événement relu avec succès ;
- NameNode HDFS sain, deux DataNodes actifs et réplication configurée à 2 ;
- master Spark actif et deux workers enregistrés.

Chaque nouvelle exécution du script de vérification actualise `output/reports/week1_runtime_validation.json`.

