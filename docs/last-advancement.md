# Dernier avancement — 28 novembre 2026

## Noms des arrondissements dans Grafana — 28 novembre

- Le classement affiche désormais **le nom français et le code** de chaque zone.
  L'API lit `name_fr` dans le CSV des attributs configuré et refuse un code sans
  correspondance. Le menu de la courbe montre les noms tout en envoyant les codes
  à l'API ; le titre de la courbe utilise le nom choisi.
- Les 16 correspondances du CSV et du GeoJSON locaux concordent. L'API en cours
  d'exécution renvoie les 16 noms et codes. La requête du panneau Grafana produit
  une trame de 16 lignes avec les deux colonnes, sans erreur.
- **48 tests** passent dans le conteneur Spark après ce changement. Les sorties
  de prédiction et le contrat ML ne changent pas.
- Une capture « No data » provenait d'une URL Grafana avec `from=now-30m` en
  mode Historique. Le dernier créneau enregistré est en juin 2014. Le tableau
  de bord signale désormais cette plage et `dashboard-up.ps1` affiche un lien
  direct vers le rejeu Kafka du 24 au 30 juin 2014 en UTC.

## Rejeu complet validé — 24 novembre

- Les **1 710 670 lignes Porto** ont été publiées en ordre chronologique dans
  `casamove.ordered.full.20261123` et traitées en **86 micro-lots** de 20 000
  événements au maximum. Les 86 commits Spark sont présents dans HDFS.
- **1 655 110 événements acceptés**, **55 560 rejetés** (3,25 %), **zéro rejet
  tardif**. Le détail des motifs figure dans [la validation finale](validation-finale.md).
- **280 304 prévisions** publiées et confirmées dans
  `casamove.demand_predictions_stream`, soit 17 519 créneaux pour 16 zones.
  Un second lancement du même checkpoint sans nouveaux événements se termine
  avec le code 0 et ne crée aucun nouveau lot.
- L'API du tableau de bord renvoie les 16 zones pour le créneau cible
  `2014-06-30T23:30:00Z` et 336 points pour une courbe historique de sept jours.
  Le README général a été mis à jour. La sélection de la source batch/stream
  est visible dans la configuration provisionnée de Grafana. L'API de requêtes
  Grafana renvoie une trame de 16 lignes et une trame de 336 points, sans erreur.
- La suite de tests après ce rejeu et les derniers contrôles statiques sont
  consignés dans le bilan de validation. Les captures et la présentation orale
  restent à préparer par l'équipe.

## Rejeu trié et tableau de bord — 23 novembre

- Le producteur propose `--ordered-replay` : tri externe par horodatage, ordre CSV
  conservé en cas d'égalité, publication sur une seule partition Kafka. Le CSV
  source reste intact.
- Sur les **10 000 premières lignes Porto**, le rejeu trié a produit **1 792
  prévisions** dans `casamove.demand_predictions_stream`, pour les **16 zones**.
  Aucun événement n'a été rejeté comme tardif. Le rejeu non trié des mêmes lignes
  en avait rejeté 392. Les autres rejets restent comptés par motif.
- Grafana propose désormais une source « Batch historique » ou « Rejeu Kafka ».
  L'API Cassandra renvoie les 16 prévisions streaming au dernier créneau
  `2013-07-03T08:00:00Z`. La table streaming contient 1 792 lignes. La vue
  historique initiale est calibrée sur juin 2014 ; lors de cet essai de 10 000
  lignes, il fallait sélectionner « Dernier créneau disponible » et une plage de
  juillet 2013 pour voir sa courbe.
- La suite complète de **46 tests** passe dans le conteneur Spark. Le rejeu du CSV
  entier a ensuite été effectué le 24 novembre, comme indiqué ci-dessus.
  Le rejeu accéléré ne démontre pas la livraison avant le début du créneau cible
  en temps réel ; la tolérance événementielle reste de cinq minutes.

## Contrôle du superviseur — 23 novembre

- Le commit d'inférence de Nasr `56f549e` a été intégré. Le tableau de bord Cassandra
  a été poussé sur `main` dans le commit `6955bd8`, sans publier de données, modèles,
  journaux ni archives locales.
- Les **44 tests** passent dans le conteneur Spark. Ruff et `docker compose config`
  passent également. La démonstration isolée de panne/reprise a été relancée avec
  succès : 16 lignes partielles, 32 après reprise et 48 après de nouveaux événements,
  pour 16 zones. Preuve locale ignorée par Git :
  `logs/streaming-demo-9fefff8a51ae/report.json`.
- Un essai isolé a publié les 10 000 premières lignes Porto dans
  `casamove.review.20261123a`. Le job `-AvailableNow` a terminé trois micro-lots et
  écrit **1 792 prévisions** pour les 16 zones dans
  `casamove.stream_review_20261123a`. Les offsets des trois lots sont validés dans
  `hdfs://namenode:9000/casamove/checkpoints/stream-review-20261123a`.
- **392 événements sur 10 000** ont été rejetés comme tardifs dans cet essai
  non trié, dont 389 dans le deuxième lot. Ce constat a motivé le mode de rejeu
  trié décrit ci-dessus.

La tolérance de cinq minutes retarde la publication après le début du créneau cible ;
la démonstration est présentée comme un rejeu historique, sans garantie de
disponibilité au début de chaque fenêtre de 30 minutes.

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

Au 22 novembre, le CSV Porto n'était pas installé sur cette machine : le rejeu
complet du flux n'avait pas été exécuté. La démonstration validait la chaîne avec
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
Porto restait à exécuter après installation du CSV. La projection spatiale reste un
scénario académique, pas une observation de la demande réelle à Casablanca.
