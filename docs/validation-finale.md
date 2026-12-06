# Bilan de validation de bout en bout — 24 novembre 2026

## Périmètre

CasaMove prévoit le nombre de départs de taxis au prochain créneau de 30 minutes
pour chacun des 16 arrondissements de Casablanca. Les événements proviennent
exclusivement de Porto Taxi Trajectories : leurs origines sont projetées sur la
géographie de Casablanca pour un **scénario académique**, sans observation de
courses à Casablanca.

Le pipeline vérifié couvre Kafka, Spark Structured Streaming, le GBT sélectionné,
les checkpoints HDFS, Cassandra, l'API de lecture et le tableau de bord Grafana.
Les tables Gold/Features et l'évaluation du modèle sont documentées dans
`docs/semaine-3-4.md` et `docs/modelisation.md`.

## Résultats observés

| Contrôle | Résultat |
|---|---:|
| Événements Porto publiés dans le topic trié | 1 710 670 |
| Micro-lots Spark et commits HDFS | 86 |
| Départs acceptés | 1 655 110 |
| Événements rejetés | 55 560 (3,25 %) |
| Événements rejetés comme tardifs | 0 |
| Créneaux terminés | 17 519 |
| Prévisions Cassandra | 280 304 = 17 519 × 16 |
| Arrondissements dans le dernier classement API | 16 |
| Dernier créneau cible UTC | 2014-06-30 23:30 |
| Points de la courbe sur les sept derniers jours | 336 |
| Panneaux interrogés via l'API Grafana | Classement : 16 lignes ; courbe : 336 points, sans erreur |

| Motif de rejet | Événements | Taux sur 1 710 670 |
|---|---:|---:|
| Trajectoire courte ou vide | 36 480 | 2,1325 % |
| Aucun arrondissement après projection | 17 405 | 1,0174 % |
| Origine hors du rectangle Porto | 1 584 | 0,0926 % |
| Doublon `TRIP_ID` | 81 | 0,0047 % |
| `MISSING_DATA` | 10 | 0,0006 % |
| Événement tardif | 0 | 0 % |

La somme est 55 560 ; les journaux ne signalent aucun rejet tardif. Le total des
départs acceptés concorde avec le total Silver du traitement batch et les
280 304 prévisions concordent avec le nombre de lignes de la table Features.

Le premier essai de 10 000 lignes dans l'ordre du CSV avait rejeté 392 événements
comme tardifs. Le même extrait trié n'en a rejeté aucun. Le CSV source est resté
immuable. Le tri externe conserve l'ordre CSV en cas d'horodatage identique et
publie dans une seule partition Kafka.

## Reproduire les contrôles

Depuis la racine du dépôt, après installation des données et du modèle selon
`data/README.md` et `docs/modelisation.md` :

```powershell
$runId = Get-Date -Format 'yyyyMMddHHmmss'
$topic = "casamove.ordered.full.$runId"
$checkpoint = "hdfs://namenode:9000/casamove/checkpoints/ordered-full-$runId"
docker compose -f infra/compose.yaml build producer
docker compose -f infra/compose.yaml --profile tools run --rm producer `
  --ordered-replay --topic $topic --rate 0
.\scripts\stream-run.ps1 -AvailableNow -Topic $topic `
  -Checkpoint $checkpoint -MaxOffsets 20000
docker compose -f infra/compose.yaml exec -T cassandra cqlsh -e `
  "SELECT COUNT(*) FROM casamove.demand_predictions_stream;"
```

Ces variables créent des noms propres à chaque nouvel essai. Pour une simple
reprise, garder exactement les mêmes paramètres sans republier le CSV : le job
termine sans nouveau micro-lot. Les 86 commits sont dans
`hdfs://namenode:9000/casamove/checkpoints/ordered-full-20261123/commits`.
Le journal local `logs/full-replay-20261124.log` contient les compteurs de chaque
micro-lot ; il est volontairement exclu de Git.

Pour le tableau de bord :

```powershell
.\scripts\dashboard-up.ps1
docker compose -f infra/compose.yaml exec -T prometheus `
  wget -qO- 'http://prediction-exporter:8000/api/forecasts?mode=latest&source=stream'
```

Ouvrir [la vue de démonstration avec la plage historique correcte](http://localhost:3000/d/casamove-predictions/casamove-7c-demande-prevue-a-30-minutes?orgId=1&from=2014-06-24T00:00:00Z&to=2014-06-30T23:30:00Z&timezone=utc&var-source=stream&var-mode=historical&var-zone=06.141.01.03).
Elle sélectionne **Rejeu Kafka**, **Historique (2013–2014)**, Maârif et la
semaine du 24 au 30 juin 2014. Une URL contenant `from=now-30m` affiche
« No data » car le jeu ne contient pas de prévisions actuelles.
La plage historique initiale du tableau de bord couvre déjà la dernière semaine
du jeu Porto. Le sélecteur Batch historique permet de revenir aux prévisions du
jeu de test. L'API renvoie 16 lignes pour un même créneau cible ; la courbe de
la dernière semaine comporte 336 points. Les requêtes réelles des deux panneaux
ont aussi été soumises à l'API Grafana : chacune a renvoyé une trame sans erreur.
Le rendu graphique à l'écran et les captures du compte rendu restent à contrôler
par l'équipe.

## Limites à présenter

- Le flux est un **rejeu accéléré de données historiques Porto**, pas une mesure
  de la demande réelle actuelle à Casablanca.
- Le watermark attend cinq minutes de temps événement avant de fermer un
  créneau. Cette démonstration ne garantit donc pas qu'une prévision arrive avant
  le début de son créneau cible en temps réel.
- Les 59 événements encore en attente dans le dernier instantané appartiennent
  au créneau final qui n'a pas été artificiellement fermé. Les 17 519 cibles
  calculées correspondent aux 280 304 lignes de la table Features.
- Le cluster à deux workers et l'état coordonné par le driver sont dimensionnés
  pour l'exercice académique ; aucun débit de production n'a été revendiqué.

## Captures à joindre au compte rendu

1. Logs du producteur : `1 710 670 événement(s) confirmé(s)`.
2. Journal Spark : dernier micro-lot `batch_id=85`, `late_event=0` sur la somme
   des lots et 86 commits HDFS.
3. Cassandra : `COUNT(*) = 280304` dans `demand_predictions_stream`.
4. Grafana : source **Rejeu Kafka**, classement des 16 zones et courbe de la
   dernière semaine pour un arrondissement.
5. Résultat des 46 tests et comparaison RMSE/MAE issue de `docs/modelisation.md`.
