# Semaines 3 et 4 du projet CasaMove

Le pipeline utilise les départs de taxi observés à Porto. L’affectation aux 16 arrondissements de Casablanca est une transposition académique. Le jeu livré à Mesbah doit permettre de prévoir la demande du prochain créneau de 30 minutes pour chaque zone.

## Reproduction sur le laboratoire

Utiliser le dépôt de l’équipe après intégration et validation de la semaine 2. Restaurer les trois sources originales selon `data/README.md` et vérifier leurs sommes SHA-256 avec `data/raw/manifest.sha256`. Les chemins sont définis dans `config/casamove.yaml`. Depuis la racine du dépôt, avec le moteur Docker démarré :

```powershell
.\scripts\bootstrap.ps1
.\scripts\week1-up.ps1
.\scripts\week3-run.ps1 -Stage Silver -FullDataset
.\scripts\week3-verify.ps1 -Section Silver
.\scripts\week3-run.ps1 -Stage Grid
.\scripts\week3-verify.ps1 -Section Grid
.\scripts\week3-run.ps1 -Stage Features
.\scripts\week3-verify.ps1 -Section Features
.\scripts\week3-verify.ps1 -Section All
.\.venv\Scripts\python.exe -m pip install pyspark==3.5.1
.\.venv\Scripts\python.exe -m pytest -q tests
git diff --check
git status --short
```

Utiliser Java 17 pour les tests Spark locaux. Avec les dépendances de développement
seules, Pytest ignore les tests Spark lorsque PySpark est absent.

### Publication Porto et reprise

Le producteur lit le CSV ligne par ligne. Il affiche le nombre confirmé par Kafka et la plage de lignes source `[début, fin)`, en base zéro, hors en-tête. Une exécution complète part de la ligne 0. Pour traiter une plage contrôlée, utiliser `-StartRow N -MaxEvents M` sans `-FullDataset`. En cas d’interruption, repartir du début de la dernière plage dont la confirmation manque. Le producteur rescanne les lignes précédentes sans les publier. Une reprise peut republier des messages déjà acquittés. Silver conserve un seul enregistrement par `TRIP_ID` et compte les répétitions sous `duplicate_trip_id`.

Si Kafka a confirmé la publication et qu’une étape suivante échoue, relancer `-Stage Silver -SkipProducer`. L’archive Bronze reprend aux offsets du checkpoint existant et traite au plus 50 000 offsets par micro-lot. En cas de perte d’offset, le job échoue. Les métriques du vérificateur sont cumulatives pour le checkpoint et les chemins HDFS utilisés et peuvent inclure les relectures de la semaine 2. La sortie du producteur décrit uniquement la publication courante. Comparer la plage complète de production à l’inventaire de la semaine 1 de 1 710 670 lignes, puis rapprocher messages archivés, rejets Bronze, lignes Silver et rejets Silver. Les sorties Parquet sont réécrites aux chemins configurés. Exécuter les étapes séquentiellement sur les mêmes chemins.

### Grille et contrat ML

La période de la grille est `[2013-07-01 00:00, 2014-07-01 00:00)` UTC. Elle compte théoriquement 17 520 créneaux et 280 320 lignes pour 16 zones. La table ML doit contenir 280 304 lignes, après exclusion du dernier créneau de chaque zone. Ces chiffres sont des attentes calculées à partir de la configuration. Le vérificateur établit les résultats à partir des Parquet.

Les variables calendaires sont calculées en heure de Porto. Les retards 48 et 336 représentent 24 h et 168 h écoulées sur la grille UTC. `demand` et `mean_4` supposent que le créneau d’origine est terminé au moment de la prévision. Les attributs HCP/RGPH sont datés de 2024 et servent de contexte statique pour la représentation académique. Les bornes train, validation et test s’appliquent au créneau cible. Le détail des colonnes et unités figure dans `docs/data-contract.md`.

## État du compte rendu et du relais

L’archive GitHub remise pour cette implémentation identifie le commit `80dbd8014a48c19b76eb9963affc5cdebdd91148`. Elle contient le pipeline de la semaine 2. Le document Étape 0, `docs/semaine-2.md` et les sources brutes n’y figurent pas. La validation du superviseur reste à confirmer. Le moteur Docker Linux n’était pas joignable pendant le contrôle local.

Le contrôle local du 17 novembre 2026 a exécuté 16 tests avec succès en 25,93 s, dont les tests Spark 3.5.1 sur des données synthétiques. Les scripts de lancement et de vérification ont également été analysés par PowerShell.

### Vérification distribuée du 18 novembre 2026

Le superviseur a exécuté `week3-run.ps1 -Stage Silver -FullDataset`, puis les étapes `Grid` et `Features` sur le cluster Docker. Le producteur a confirmé les 1 710 670 lignes du CSV Porto. Le topic contenait déjà 2 010 messages d'essais précédents : Bronze a donc archivé 1 712 680 messages au total. Silver a accepté 1 655 110 `TRIP_ID` distincts et rejeté 57 570 lignes : 2 091 doublons, 10 `MISSING_DATA`, 36 480 trajectoires courtes, 1 584 points hors de l'emprise Porto et 17 405 points sans zone. Les 16 arrondissements sont représentés.

`week3-verify.ps1 -Section All` a renvoyé `passed` pour Silver, Grid et Features. Gold contient 280 320 lignes, soit 16 zones × 17 520 créneaux, dont 143 257 à demande nulle ; la somme des comptes est 1 655 110. La table ML contient 280 304 lignes : 210 416 `train`, 23 040 `validation` et 46 848 `test`. Les attributs statiques n'ont aucune valeur manquante. Le contrôle HDFS est `HEALTHY`, avec deux DataNodes et une réplication moyenne de 2,0 pour les features.

Deux corrections ont été nécessaires pendant cette vérification : la source CSV nomme la densité `density_2024`, alors que la feature publiée reste `density_per_km2` ; et l'image Spark exécute Python 3.8, qui ne fournit pas `datetime.UTC`. La lecture du CSV et les imports ont été rendus compatibles sans modifier la cible ni la représentation académique. Après correction, les 17 tests ont réussi dans le conteneur Spark. PySpark est installé dans le `.venv` local, mais les tests Spark locaux sous Windows nécessitent toujours une installation Java ; leur résultat distribué fait foi ici.

| Preuve du guide | État |
|---|---|
| 1 — Kafka, Bronze, Silver et HDFS | Mesuré sur le CSV complet ; capture à joindre |
| 2 — Grille, continuité, zéros et total | Vérificateur HDFS `passed` ; capture à joindre |
| 3 — Schéma, prochaines demandes et test anti-fuite | Vérificateur HDFS et tests Spark `passed` ; capture à joindre |
| 4 — Vérification globale et splits | Vérificateur global `passed` ; capture à joindre |

Pour terminer le compte rendu, insérer les quatre captures réelles et la décision du superviseur. Mesbah peut commencer les baselines et modèles après intégration des correctifs et contrôle du commit correspondant.
