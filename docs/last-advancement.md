# Dernier avancement — 22 novembre 2026

## Inférence Kafka et reprise terminées

Le job `streaming/predict_demand.py` consomme les événements Kafka, valide les
départs et réutilise la projection académique Porto → Casablanca. Il complète les
créneaux de 30 minutes pour les 16 zones, y compris les zéros, calcule les retards
et applique le GBT sélectionné. Les variables d'inférence partagent le code Spark
du batch, avec 336 créneaux d'historique conservés.

La table normale est `casamove.demand_predictions_stream`. Le checkpoint HDFS
sauvegarde la demande et les prédictions avant publication. Une reprise réécrit
les mêmes clés Cassandra sans recompter les départs ni recalculer le lot interrompu.
Les doublons et événements tardifs sont rejetés et comptés.

```powershell
.\scripts\stream-run.ps1                 # écoute continue
.\scripts\stream-run.ps1 -AvailableNow   # offsets disponibles, puis arrêt
.\scripts\stream-demo.ps1                # panne et reprise reproductibles
```

### Preuves du 22 novembre

La démonstration a réussi avec Kafka, Spark 3.5.1 sur le master et les deux workers,
HDFS, Cassandra et le vrai GBT du run `2ec889b70d774442aae33856d50e074e`.
Son chargement et ses cinq étapes ont été revérifiés. Les messages sont des fixtures
synthétiques de protocole, isolées des observations Porto et de l'apprentissage.

| Contrôle | Résultat observé |
|---|---|
| Panne brutale après écriture partielle | 16 lignes présentes, offsets du lot non validés |
| Reprise du même checkpoint | 32 lignes, 16 zones, prédictions sauvegardées rejouées |
| Reprise sans nouveaux événements | Valeurs inchangées, y compris `scored_at` |
| Nouveaux événements après reprise | 48 clés attendues, aucun créneau manquant ou doublonné |
| Doublon et événement tardif après reprise | 1 rejet de chaque catégorie, comptes vérifiés |
| Identité Spark | Même requête, quatre identifiants d'exécution distincts |

Preuves locales non versionnées : `logs/streaming-demo-3629e80eb0b2/report.json`
et les logs du même répertoire. La table inspectable est
`casamove.stream_demo_3629e80eb0b2`, le topic `casamove.demo.3629e80eb0b2` et le
checkpoint `hdfs://namenode:9000/casamove/checkpoints/stream-demo-3629e80eb0b2`.

Les **38 tests réussissent dans le conteneur Spark**, sans test ignoré, notamment
la parité batch/streaming, les retards hebdomadaires, le changement d'heure et
l'absence de fuite de valeurs futures. L'implémentation streaming, ses tests et ses
lanceurs accompagnent cette mise à jour du dépôt. Le serving batch décrit
ci-dessous appartient déjà au commit `965c855`.

Ruff, la validation Docker Compose, l'analyse syntaxique des lanceurs PowerShell
et `git diff --check` réussissent. Hors Spark : 34 tests réussis, 4 tests Spark
ignorés. Le lanceur normal `stream-run.ps1 -AvailableNow` a aussi été exécuté
avec succès sur le topic Porto vide, sans produire de prévision artificielle.

Le CSV Porto n'est pas installé sur cette machine : le rejeu complet du flux
Porto n'a pas été exécuté. La démonstration valide la chaîne et sa reprise avec
des fixtures, pas la qualité prédictive sur de nouvelles observations. La tolérance
de cinq minutes retarde la publication en temps événement; sans nouveau départ,
les derniers créneaux restent ouverts. L'état coordonné par le driver est borné
pour ce laboratoire à 16 zones, sans dimensionnement de production.

Les services Docker restent démarrés; les jobs de démonstration sont terminés.
Les commandes et limites détaillées figurent dans [le guide streaming](streaming.md).

## Historique du 21 novembre

## Repository and handoff

- Updated `main` from GitHub to commit `d29582c`.
- Restored `README.md` to the version on `origin/main`. The previous local README additions were preserved in `stash@{0}`.
- Installed Saad's handoff bundle from the extracted files under `models/`. The installer placed the selected model, all three pipelines, and the Gold/Features tables in their expected locations.
- Verified the model bundle with Spark 3.5.1. The selected model is GBT from run `2ec889b70d774442aae33856d50e074e`. The documented test scores are RMSE `4.6125` and MAE `1.9043`.

## Batch prediction serving

Added a first serving milestone that scores a feature-table split and publishes predictions to Cassandra:

- `src/casamove/ml/contract.py` defines the shared inference input schema.
- `src/casamove/serving/batch_predictions.py` loads the selected `PipelineModel`, checks the input schema, zone/target keys and next-slot alignment, then writes predictions and model metadata to Cassandra.
- `scripts/ml-serve.ps1` builds the Spark image, starts the Spark/HDFS/Cassandra services, and runs the scoring job. It defaults to the held-out `test` split; `train`, `validation`, and `all` are also supported.
- `infra/compose.yaml` adds Cassandra 4.1.10. Its CQL port is bound to localhost (`127.0.0.1:9042`). Predictions are stored in `casamove.demand_predictions`, keyed by `(zone_id, target_slot_start)` so reruns upsert the same slots.
- Updated `docs/modelisation.md` and `docs/architecture.md` with the serving workflow and scope.

The batch run succeeded: **46,848 test predictions** were written and confirmed in Cassandra across all **16 zones**. The selected model is GBT. The job writes predictions and model metadata, not observed target values.

Run it again from the repository root:

```powershell
.\scripts\ml-serve.ps1 -Split test
docker compose -f .\infra\compose.yaml exec -T cassandra cqlsh -e `
  "SELECT COUNT(*) FROM casamove.demand_predictions;"
```

## Validation and current state

- `pytest -q tests`: 32 passed, 3 skipped (Spark-only tests skipped locally).
- Ruff, `docker compose config --quiet`, and `git diff --check` passed.
- Docker currently has the Spark/HDFS services and Cassandra running. Cassandra data is persisted in its Compose volume.
- Ces changements batch ont ensuite été commités dans `965c855`. Local models/data remain outside Git; the local `.venv` is ignored.

## Travail identifié le 21 novembre

Le streaming et la démonstration de reprise identifiés à cette étape ont été
implémentés et vérifiés le 22 novembre, comme décrit ci-dessus. Le rejeu complet
Porto reste à exécuter après installation du CSV. La projection spatiale reste un
scénario académique, pas une observation de la demande réelle à Casablanca.
