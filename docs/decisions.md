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

## 16 novembre 2026 - Transposition spatiale de la semaine 2

- Pour le scénario académique, une transformation affine projette le rectangle Porto défini dans `config/casamove.yaml` sur l'emprise des 16 polygones Casablanca. La méthode est déterministe, documentée et ne prétend pas reconstruire des trajets réellement observés à Casablanca.
- Un point Porto hors du rectangle, invalide ou non affecté après projection est rejeté avec une raison distincte; aucun arrondissement n'est attribué arbitrairement.
- Les lots Bronze sont écrits sous `batch_id=<id>` en mode remplacement afin qu'une réexécution du même micro-lot ne multiplie pas les fichiers. Silver déduplique aussi `TRIP_ID` car le producteur peut rejouer les mêmes courses.

## Semaines 3 et 4

- La grille couvre juillet 2013 à juin 2014 en pas constants de 30 minutes UTC. Les variables calendaires sont calculées dans le fuseau de la source Porto.
- Les bornes du split convenu s’appliquent à l’horodatage de la cible. Un créneau courant de mars dont la cible tombe en avril relève de la validation.
- Les attributs HCP/RGPH 2024 sont des descripteurs statiques de la transposition académique. Les variables météo sont exclues à ce stade.

## Semaine 5

- Les références et les modèles utilisent le même découpage sur l’instant de la cible. La moyenne historique et son repli sont ajustés sur les seules cibles d’entraînement. La référence hebdomadaire utilise l’observation disponible sept jours avant la cible.
- Les prédictions négatives sont conservées dans les scores et comptées séparément. Le test conserve toutes les zones et signale les effectifs inférieurs à 48 créneaux.

## 21 novembre 2026 - Visualisation Cassandra

- Grafana affiche directement les prévisions Cassandra via une API JSON en lecture seule et le greffon Infinity : classement des 16 zones pour un créneau cible commun et historique d'une zone. La vue signale explicitement la projection académique Porto vers Casablanca. Le tableau de bord lit actuellement la table batch `demand_predictions` ; la table de flux distincte n'y est pas encore raccordée.

## 22 novembre 2026 — Inférence Kafka et reprise

- Le temps des événements pilote la fermeture des créneaux. La frontière est le
  maximum accepté moins 300 secondes, configurable. Les événements d'un créneau
  déjà fermé sont rejetés et comptés; les prévisions publiées ne sont pas corrigées.
- Les 16 zones reçoivent un compte, y compris zéro. Les 336 derniers créneaux
  terminés sont conservés pour les variables retardées. Les variables d'inférence
  sont calculées par le même code Spark que les variables d'entraînement.
- Dans ce laboratoire à 16 zones, l'état des départs en attente est coordonné par
  le driver, limité à 100 000 événements et à 5 000 entrées par micro-lot. Le calcul
  des variables et l'application du modèle restent distribués sur Spark.
- Chaque micro-lot sauvegarde atomiquement sur HDFS son état et ses prédictions
  avant publication. Cassandra utilise des upserts; une reprise peut réécrire les
  mêmes lignes. Il ne s'agit pas d'une transaction distribuée HDFS/Cassandra.
- La table `demand_predictions_stream` distingue les prévisions en flux du test
  batch historique. La démonstration utilise un topic, une table et un checkpoint
  uniques, avec des fixtures synthétiques exclues de l'apprentissage.

## 23 novembre 2026 — Rejeu historique et visualisation

- Le rejeu académique du CSV Porto peut trier les événements par `TIMESTAMP` sans
  modifier le fichier source. Une partition Kafka unique conserve cet ordre dans
  le flux d'inférence et limite les rejets tardifs dus au désordre du CSV. Le rejeu
  trié utilise des ressources Kafka/HDFS/Cassandra distinctes du rejeu initial.
- Grafana peut sélectionner la table batch historique ou la table de prévisions
  issue du rejeu Kafka. Le choix est limité aux deux tables configurées ; l'API
  n'accepte pas de nom de table libre.
- La cible `demand_next_30min`, le modèle retenu et la tolérance de 300 secondes
  ne changent pas. Le rejeu accéléré ne prouve pas une disponibilité avant le
  début du créneau cible en temps réel.
- Un rejeu historique isolé peut augmenter la limite d'offsets par micro-lot via
  `-MaxOffsets`, sans modifier la limite par défaut. La valeur entre dans
  l'empreinte du checkpoint et doit rester identique lors des reprises.

## 28 novembre 2026 — Libellés du tableau de bord

- Le classement affiche le nom français et le code de chaque arrondissement.
  L'API lit les noms dans le référentiel d'attributs configuré ; un code de
  prévision sans correspondance est signalé. Le sélecteur de courbe montre les
  noms et garde les codes comme valeurs de requête. La cible et les prévisions
  du modèle ne changent pas.

## 30 novembre 2026 — Interface de reporting

- Une application locale distincte de Grafana explore les prévisions par créneau
  et arrondissement, avec la géographie Casablanca, le classement et le comptage
  Gold observé du même créneau cible. Les Gold complets sont matérialisés dans
  `demand_actuals` pour éviter une requête Spark à chaque interaction.
- Le bouton Play rejoue 10 000 événements Porto triés via Kafka et le modèle GBT
  existant. Topic et checkpoint sont isolés par exécution ; la table Cassandra
  `demand_predictions_demo` est réservée à cette démonstration et vidée au départ.
  Les données de production académique et le contrat ML ne changent pas.

## 30 novembre 2026 — Durées de trajet dans le reporting

- Le reporting ajoute des statistiques par arrondissement calculées sur les
  courses Silver acceptées. La durée `duration_estimate_seconds` vaut
  `(trajectory_points - 1) × 15` ; elle est présentée comme une estimation,
  agrégée sur toute la période Porto 2013–2014, indépendamment du créneau
  de prévision sélectionné. Les valeurs sont matérialisées dans Cassandra
  pour éviter une lecture HDFS à chaque interaction.
- Le bilan Silver des rejets est affiché au niveau du jeu de données, avec les
  motifs et leurs taux. Les enregistrements rejetés sans zone valide ne sont
  pas attribués artificiellement à un arrondissement.
