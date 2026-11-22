# Modélisation de la demande à 30 minutes

Les événements de départ proviennent du jeu de données Porto Taxi Trajectories. Leur projection sur les 16 arrondissements de Casablanca relève du scénario académique.

## Splits et métriques

Le découpage utilise l’instant de la cible en UTC. L’entraînement va du 1er juillet 2013 au 1er avril 2014 exclu, la validation du 1er avril au 1er mai exclu et le test du 1er mai au 1er juillet exclu. Le premier créneau du 1er juillet 2013 est absent des cibles faute d’antécédent immédiat.

La référence hebdomadaire lit le compte Gold à l’instant cible moins sept jours UTC, en conservant les vrais zéros. La seconde référence calcule la moyenne des cibles d’entraînement par arrondissement et créneau horaire de Porto. En l’absence d’un créneau historique, elle utilise la moyenne d’entraînement de l’arrondissement, puis la moyenne globale d’entraînement. La référence hebdomadaire applique ce même repli si la grille ne couvre pas l’antécédent. Les comptes hebdomadaires des périodes ultérieures ne servent qu’après leur observation.

Les trois pipelines Spark ajustent uniquement sur train l’indexation et l’encodage de la zone, l’imputation médiane et le régresseur. La validation minimise la RMSE, avec la MAE en départage pour sélectionner le modèle final. La graine des arbres est définie dans la configuration. La météo est hors du jeu de variables retenu. Le bilan gelé conserve les prédictions négatives pour les compter et mesure l’erreur moyenne signée quand la cible vaut zéro. Chaque zone reste dans le bilan. Les lignes avec un effectif inférieur à une journée de créneaux sont signalées, car leurs scores peuvent varier fortement.

## Exécution

~~~powershell
./scripts/ml-run.ps1 -Stage Baselines
./scripts/ml-verify.ps1 -Section Baselines
./scripts/ml-run.ps1 -Stage Models
./scripts/ml-verify.ps1 -Section Models
./scripts/ml-run.ps1 -Stage Evaluation
./scripts/ml-verify.ps1 -Section All
~~~

Le fichier `models/selection.json` indique la génération active (`run_id`). Le répertoire `models/<run_id>/` contient les trois pipelines rechargeables et le résultat gelé `test-results.json`. Le rapport de test est lu par le vérificateur. Les sorties restent locales.

## Publication batch dans Cassandra

Après installation du bundle et chargement des tables Gold/Features dans HDFS,
`.\scripts\ml-serve.ps1` publie par défaut les prédictions du split `test` :

~~~powershell
.\scripts\ml-serve.ps1
~~~

Le job charge le pipeline `chosen` de `models/selection.json`, vérifie le contrat
d'entrée, exclut la cible observée des colonnes de prédiction et écrit uniquement
`zone_id`, `target_slot_start`, `prediction` et les métadonnées du modèle. La clé
Cassandra `(zone_id, target_slot_start)` rend les relances idempotentes. Les options
`-Split train`, `-Split validation` et `-Split all` permettent de choisir un autre
ensemble. Cette publication batch valide le contrat d'inférence. Le calcul en flux
des créneaux, retards et prédictions est désormais disponible via
`.\scripts\stream-run.ps1`; voir le [guide streaming et reprise](streaming.md).
Les deux jobs partagent `build_inference_features` pour les retards et le calendrier.

Pour contrôler le nombre de prédictions publiées pour le split `test` :

~~~powershell
docker compose -f .\infra\compose.yaml exec -T cassandra cqlsh -e `
  "SELECT COUNT(*) FROM casamove.demand_predictions;"
~~~

Le bundle actuel contient 46 848 lignes de test.

## Contrat pour Nasr Eddine Guellaf

Utiliser Spark 3.5.1 et charger le PipelineModel à l’emplacement `models/<run_id>/<chosen>`, d’après les champs de `models/selection.json`. Fournir les colonnes ci-dessous dans cet ordre pour reproduire la projection du vérificateur. Les étapes Spark adressent les colonnes par leur nom.

| Colonnes dans l’ordre | Type Spark | Disponibilité |
|---|---|---|
| `zone_id` | string | Code de zone connu à l’entraînement |
| `slot_start` | timestamp | Début UTC du dernier créneau terminé |
| `demand` | long | Compte observé du créneau terminé |
| `calendar_month`, `calendar_day_of_week` | int | Calendrier du créneau en Europe/Lisbon |
| `calendar_slot` | long | Créneau local de 0 à 47 |
| `population_2024`, `households_2024`, `area_km2`, `density_per_km2` | double | Référentiel par zone |
| `lag_1`, `lag_48`, `lag_336` | long | Comptes retardés, NULL si historique incomplet |
| `mean_4` | double | Moyenne des quatre derniers créneaux, NULL si historique incomplet |

Les autres entrées sont obligatoires. Une zone inconnue déclenche une erreur. La sortie `prediction` est un double qui estime le compte du créneau commençant à `slot_start + 30 minutes`.

## Reconstruction des données

Les trois sources correspondent au manifeste SHA-256. Le disque C: a saturé lors du premier lancement de Silver. Après libération d’espace et redémarrage de Docker et de WSL, la reprise a utilisé le dernier checkpoint Bronze sans republier les événements Kafka. Les vérifications ont confirmé 1 710 670 événements Bronze, 1 655 110 trajets Silver distincts, 280 320 lignes Gold dont 143 257 créneaux à zéro, et 280 304 lignes features.

## Résultats mesurés

Modèle retenu sur validation : **Arbres boostés**. Artefact local : `models/2ec889b70d774442aae33856d50e074e/gbt`.

| Méthode | N validation | RMSE validation | MAE validation | N test | RMSE test | MAE test |
|---|---:|---:|---:|---:|---:|---:|
| Même créneau à J-7 | 23040 | 4.8048 | 2.0755 | 46848 | 8.4922 | 2.6830 |
| Moyenne historique | 23040 | 6.2316 | 2.3581 | 46848 | 8.0569 | 2.6773 |
| Régression linéaire | 23040 | 3.9107 | 1.8309 | 46848 | 4.6097 | 2.0427 |
| Forêt aléatoire | 23040 | 3.8783 | 1.7591 | 46848 | 4.8131 | 1.9652 |
| Arbres boostés | 23040 | 3.7275 | 1.6956 | 46848 | 4.6125 | 1.9043 |

### Diagnostics sur le test

| Méthode | Prédictions négatives | Cibles à zéro | Biais moyen sur les zéros |
|---|---:|---:|---:|
| Même créneau à J-7 | 0 | 23602 | 0.2365 |
| Moyenne historique | 0 | 23602 | 0.1870 |
| Régression linéaire | 9343 | 23602 | 0.1892 |
| Forêt aléatoire | 0 | 23602 | 0.2332 |
| Arbres boostés | 971 | 23602 | 0.2097 |

### Résultats par zone

Chaque cellule donne la RMSE et la MAE dans cet ordre.

| Zone | Lignes | Hebdo | Historique | Linéaire | Forêt | GBT |
|---|---:|---:|---:|---:|---:|---:|
| 06.141.01.01 | 2928 | 22.671 / 7.573 | 16.677 / 4.741 | 7.817 / 3.256 | 7.937 / 3.111 | 7.000 / 2.953 |
| 06.141.01.03 | 2928 | 21.655 / 13.719 | 25.257 / 18.935 | 12.026 / 9.127 | 14.182 / 9.780 | 13.815 / 9.430 |
| 06.141.01.07 | 2928 | 5.026 / 3.568 | 3.937 / 2.884 | 3.311 / 2.507 | 3.230 / 2.448 | 3.375 / 2.503 |
| 06.141.01.11 | 2928 | 6.892 / 4.775 | 5.823 / 4.100 | 8.842 / 6.463 | 7.255 / 5.287 | 6.745 / 4.957 |
| 06.141.01.13 | 2928 | 5.985 / 4.405 | 5.583 / 4.471 | 4.464 / 3.476 | 4.427 / 3.440 | 4.185 / 3.250 |
| 06.141.01.21 | 2928 | 0.468 / 0.169 | 0.338 / 0.180 | 0.418 / 0.260 | 0.350 / 0.202 | 0.362 / 0.188 |
| 06.141.01.23 | 2928 | 3.147 / 2.401 | 2.496 / 1.932 | 2.582 / 1.998 | 2.494 / 1.947 | 2.554 / 1.960 |
| 06.141.01.25 | 2928 | 0.626 / 0.282 | 0.480 / 0.292 | 0.553 / 0.358 | 0.508 / 0.315 | 0.521 / 0.295 |
| 06.141.01.31 | 2928 | 7.013 / 4.394 | 5.819 / 3.756 | 4.010 / 3.053 | 3.944 / 2.996 | 4.150 / 3.053 |
| 06.141.01.41 | 2928 | 0.846 / 0.475 | 0.627 / 0.457 | 0.697 / 0.493 | 0.646 / 0.445 | 0.689 / 0.440 |
| 06.141.01.51 | 2928 | 0.087 / 0.008 | 0.063 / 0.010 | 0.163 / 0.130 | 0.118 / 0.107 | 0.128 / 0.091 |
| 06.141.01.53 | 2928 | 0.360 / 0.096 | 0.275 / 0.097 | 0.356 / 0.216 | 0.297 / 0.169 | 0.317 / 0.159 |
| 06.141.01.61 | 2928 | 1.206 / 0.727 | 0.906 / 0.594 | 0.966 / 0.673 | 0.956 / 0.643 | 1.045 / 0.687 |
| 06.141.01.63 | 2928 | 0.092 / 0.009 | 0.067 / 0.009 | 0.165 / 0.131 | 0.125 / 0.114 | 0.125 / 0.083 |
| 06.141.01.71 | 2928 | 0.264 / 0.059 | 0.201 / 0.070 | 0.278 / 0.176 | 0.220 / 0.135 | 0.232 / 0.126 |
| 06.141.01.73 | 2928 | 0.568 / 0.268 | 0.446 / 0.310 | 0.529 / 0.367 | 0.461 / 0.303 | 0.494 / 0.295 |

Les RMSE les plus élevées du PipelineModel retenu sont observées sur 06.141.01.03 (13.815), 06.141.01.01 (7.000), 06.141.01.11 (6.745).
Le scénario concerne une année Porto et une projection spatiale fixe. L’évaluation porte sur la demande transposée à court terme.

### Paramètres retenus

- Régression linéaire  regParam=0.01, maxIter=25  ·  19.93 s
- Forêt aléatoire  numTrees=20, maxDepth=7, seed=42  ·  9.21 s
- Arbres boostés  maxIter=20, maxDepth=5, seed=42  ·  21.49 s

Le GBT a obtenu la meilleure RMSE en validation et la meilleure MAE au test. La régression linéaire a atteint une RMSE test de 4,6097, légèrement inférieure à celle du GBT (4,6125). Le choix arrêté en validation reste le GBT.
