# CasaMove Reporting — démonstration locale

L'application `http://localhost:8088` présente la demande de taxis prévue 30 minutes
à l'avance pour les 16 arrondissements de Casablanca. Les courses sources restent
les trajectoires historiques de Porto, projetées sur Casablanca pour le scénario
académique. Il ne s'agit pas d'observations de taxis à Casablanca.

## Préparer les données

Le référentiel CSV/GeoJSON, le CSV Porto, les tables HDFS Gold et le modèle GBT
doivent être disponibles localement selon `data/README.md` et `docs/modelisation.md`.
Les prévisions du rejeu complet existent déjà dans Cassandra après la procédure de
`docs/validation-finale.md`. Pour afficher aussi les comptages observés Gold :

```powershell
.\scripts\reporting-prepare.ps1
```

Cette commande crée puis remplit `casamove.demand_actuals` à partir de la grille
Gold HDFS complète. Une relance réécrit les mêmes clés. Elle ne modifie pas Gold.
Elle calcule aussi `casamove.trip_duration_stats` à partir des courses Silver
acceptées : nombre de courses, moyenne, médiane, 90e percentile, minimum et
maximum par arrondissement. La durée est une **estimation** calculée comme
`(trajectory_points - 1) × 15 secondes` ; elle n'est pas une durée de trajet
mesurée. Ces statistiques couvrent toute la période 2013–2014 et ne changent
pas quand on choisit un créneau de prévision.
Enfin, elle publie le bilan des motifs de rejet Silver dans
`casamove.trip_rejection_stats`. Chaque taux utilise comme dénominateur les
courses acceptées plus les courses rejetées. Le bilan reste global : une course
rejetée pour coordonnées invalides ne peut pas être attribuée honnêtement à un
arrondissement.

## Démarrer l'interface

```powershell
.\scripts\reporting-up.ps1
```

Ouvrir `http://localhost:8088`. **Analyse historique** propose le rejeu Kafka
complet (juillet 2013–juin 2014, y compris les mois d'entraînement) ou les seules
prévisions batch du test (mai–juin 2014, hors entraînement). Choisir un créneau
UTC dans le calendrier ou avancer/reculer avec les boutons de 30 minutes : la carte,
le classement, le total prévu,
le total observé et la lecture d'une zone utilisent le même créneau cible. La
courbe porte sur les sept jours précédents pour la zone sélectionnée. Les valeurs
de prévision restent décimales, comme la sortie du modèle ; les comptages Gold
sont entiers.
Le tableau des durées décrit toutes les courses Silver acceptées de chaque
arrondissement. Un clic sur sa ligne sélectionne également la zone sur la carte.
Le panneau qualité indique combien de courses ont été acceptées ou rejetées
avant l'agrégation Gold, avec la répartition des rejets par motif.

**Rejeu en direct** lance un extrait trié de 10 000 événements historiques dans
un topic Kafka neuf, un checkpoint HDFS neuf et une table de démonstration
`demand_predictions_demo`. Cette table est vidée avant un nouveau rejeu ; les
tables batch et streaming validées ne sont pas touchées. Un seul rejeu peut être
actif à la fois. Les prévisions apparaissent après traitement Spark et fermeture
des créneaux par le watermark de cinq minutes en temps événement. L'interface
interroge l'API toutes les cinq secondes. Les journaux du rejeu sont dans
`logs/reporting-replay-<id>.log`, exclus de Git.

Le bouton Play déclenche un vrai producteur Kafka et le vrai modèle GBT. Le
rejeu accéléré ne démontre ni une source en temps réel à Casablanca, ni une
garantie de publication avant le début du créneau cible en temps réel. Le
résultat de référence pour les mêmes 10 000 lignes est 1 792 prévisions.

## Limites et vérification

- Les scores RMSE/MAE de `docs/modelisation.md` concernent uniquement le test
  chronologique ; les prévisions sur l'entraînement ne sont pas une validation.
- Les statistiques HCP 2024 décrivent les zones, mais ne prouvent pas une demande
  réelle de taxi en 2013–2014 à Casablanca.
- Si la table Gold n'a pas été publiée, la valeur observée affiche « — » ; la
  carte des prévisions reste utilisable.
- Vérifier `http://localhost:8088/api/health`, puis un créneau historique avec
  16 prévisions, et enfin Play avec la montée du compteur jusqu'à 1 792 lignes
  dans la table de démonstration.

Le fond cartographique local provient du référentiel Morocco Communes/
OpenStreetMap. Attribution : © OpenStreetMap contributors, ODbL 1.0.
