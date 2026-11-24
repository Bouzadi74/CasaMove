# Inférence Kafka, Cassandra et démonstration de reprise

Le job `src/casamove/streaming/predict_demand.py` consomme le contrat du producteur
Porto, valide les départs et applique la projection académique sur Casablanca.
Il calcule la demande par créneau UTC de 30 minutes pour les 16 arrondissements,
y compris les zéros, puis les variables du modèle GBT sélectionné. Aucun label
futur, aucune table Gold et aucune table Features ne sont lus par ce job.

## Lancer et reprendre

Prérequis : Docker Desktop, l'environnement `.venv` du dépôt, le bundle de Saad
dans `models/` et le référentiel des arrondissements dans `data/raw/`. Le CSV Porto
est nécessaire au producteur de données réelles, pas à la démonstration synthétique.
Sur une installation neuve, construire l'image avec
`docker compose -f infra/compose.yaml build spark-master`.

Depuis la racine du dépôt :

```powershell
# Démarre les services, crée le topic si nécessaire et reste en écoute.
.\scripts\stream-run.ps1

# Ou traite les offsets disponibles, puis s'arrête.
.\scripts\stream-run.ps1 -AvailableNow

# Après interruption, relancer exactement la même commande et le même checkpoint.
docker compose -f infra/compose.yaml exec -T cassandra cqlsh -e `
  "SELECT COUNT(*) FROM casamove.demand_predictions_stream;"
```

Publier les événements Porto depuis un autre terminal avec le producteur existant
(`docs/semaine-3-4.md`). Le job attend une progression approximativement
chronologique de l'heure des départs. Un rejeu CSV désordonné au-delà de la tolérance
produit des rejets tardifs; les taux de rejet doivent être contrôlés dans les logs.
Pour rejouer le CSV historique sans perdre des courses à cause de son ordre initial,
utiliser `--ordered-replay` sur un **nouveau topic**, puis un **nouveau checkpoint**.
Le producteur trie par `TIMESTAMP` avec des fichiers temporaires et publie tous les
événements dans la partition 0. L'ordre est conservé entre micro-lots ; une égalité
d'horodatage conserve l'ordre des lignes du CSV. Prévoir de l'espace temporaire
local d'environ la taille des événements JSON sérialisés. Ce mode commence à
publier après la préparation du tri complet ou de l'extrait `--max-events`.

```powershell
# Depuis la racine, dans un même terminal : publier puis traiter un extrait.
$runId = Get-Date -Format 'yyyyMMddHHmmss'
$topic = "casamove.ordered.sample.$runId"
$checkpoint = "hdfs://namenode:9000/casamove/checkpoints/ordered-sample-$runId"
$table = "ordered_sample_$runId"
docker compose -f infra/compose.yaml build producer
docker compose -f infra/compose.yaml --profile tools run --rm producer `
  --ordered-replay --topic $topic --max-events 10000 --rate 0

# Nouveau checkpoint et table d'essai, sans toucher au flux normal.
.\scripts\stream-run.ps1 -AvailableNow -Topic $topic `
  -Checkpoint $checkpoint -Table $table
```

Pour le CSV entier, retirer `--max-events` et choisir un autre topic et un autre
checkpoint. La table normale `demand_predictions_stream` peut recevoir ce rejeu ;
les clés déjà publiées par l'extrait sont remplacées à l'identique. Garder le topic,
le checkpoint et la table identiques lors d'une reprise. Le paramètre `-MaxOffsets`
permet de traiter plus d'événements par micro-lot pour une validation historique
isolée ; sa valeur fait partie de l'identité du checkpoint.

```powershell
$runId = Get-Date -Format 'yyyyMMddHHmmss'
$topic = "casamove.ordered.full.$runId"
$checkpoint = "hdfs://namenode:9000/casamove/checkpoints/ordered-full-$runId"
docker compose -f infra/compose.yaml --profile tools run --rm producer `
  --ordered-replay --topic $topic --rate 0
.\scripts\stream-run.ps1 -AvailableNow -Topic $topic `
  -Checkpoint $checkpoint -MaxOffsets 20000
```

Ne pas mélanger le topic désordonné existant avec le topic trié. Un rejeu accéléré
de trajets historiques ne garantit pas que les prévisions sont livrées avant le
début de leur créneau cible en temps réel : la fermeture attend encore la progression
des événements et la tolérance configurée de cinq minutes.
`-Topic`, `-Checkpoint`, `-Table` et `-StartUtc` permettent d'isoler un autre rejeu.
Le début doit être aligné sur 30 minutes UTC et antérieur aux événements à traiter.
Par défaut, il vaut le début de la période configurée, le 1er juillet 2013 à 00:00 UTC.
Les créneaux sans événement depuis ce début sont traités comme des zéros : ne pas
démarrer sur un extrait tardif sans adapter `-StartUtc`.

## Temps, variables et rejets

La frontière de fermeture vaut le maximum d'heure d'événement **accepté** moins
`streaming.allowed_lateness_seconds` (300 secondes). Un créneau est fermé quand
sa fin ne dépasse plus cette frontière. Tous les événements du micro-lot sont
traités avant d'avancer la frontière. Les événements invalides ne font pas avancer
l'horloge; les doublons `trip_id` des créneaux ouverts sont rejetés. Un rejeu d'un
créneau fermé est compté comme tardif. Les identifiants de trajet sont supposés
immuables, comme ceux du producteur Porto.

Les 336 derniers créneaux terminés par zone sont sauvegardés. Les variables
`lag_1`, `lag_48`, `lag_336`, `mean_4` et le calendrier Europe/Lisbon utilisent
`build_inference_features`, partagé avec le batch. Au démarrage, les retards sans
historique restent NULL et le pipeline applique son imputation entraînée. Les
prédictions négatives sont conservées conformément au contrat ML.

La cible reste le créneau suivant celui qui vient de se fermer. La tolérance de
cinq minutes ajoute un retard de publication en temps événement; ce rejeu ne
garantit donc pas une prévision disponible avant le début du créneau cible.
Sans nouveaux événements, l'horloge ne progresse pas, même avec `-AvailableNow`.
Les derniers créneaux en attente ne sont pas artificiellement vidés à l'arrêt.
Le job n'utilise pas l'heure actuelle de 2026 pour fermer des observations de 2013.

Les logs JSON et les instantanés donnent les effectifs et taux par motif de rejet,
les événements acceptés, la frontière, les créneaux fermés et les prévisions écrites.
Une perte d'offset Kafka fait échouer le job au lieu de passer silencieusement
les événements manquants.

## Garantie de reprise

1. Spark prépare les offsets du micro-lot dans le checkpoint HDFS.
2. Le job calcule puis sauvegarde `application_state/<batch_id>.json` par renommage
   atomique HDFS. Le fichier contient la demande, les identifiants en attente, les
   prévisions et leur heure de calcul.
3. Le job publie les prévisions via les clés Cassandra `(zone_id, target_slot_start)`.
4. Le callback ne réussit qu'après toutes les écritures; Spark valide ensuite les offsets.

En cas de panne après une publication partielle, le même micro-lot recharge les
prévisions sauvegardées et réécrit les mêmes clés, sans recompter les courses ni
recalculer les prévisions. Il n'y a pas d'atomicité de visibilité de tout le lot :
une partie des lignes peut être visible pendant la panne. La livraison est au moins
une fois et son effet final est idempotent, conformément au fonctionnement de
[`foreachBatch` dans Spark](https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html#using-foreach-and-foreachbatch).

Conserver ensemble les offsets et `application_state`, et lancer un seul job par
checkpoint. Un changement du modèle, du référentiel, du topic, de la table ou du
contrat de configuration impose un nouveau checkpoint et une table distincte.
Une empreinte refuse la reprise d'un état incompatible.

L'état est coordonné sur le driver pour ce laboratoire : 5 000 entrées par lot,
100 000 départs en attente au maximum, configurables. Un dépassement échoue
explicitement. Les instantanés sont conservés pour l'audit; leur espace disque
croît avec le nombre de lots. Ce dispositif n'a pas été dimensionné pour un flux
urbain de production.

## Démonstration reproductible

```powershell
.\scripts\stream-demo.ps1
```

Le script utilise Kafka, le master et les deux workers Spark, HDFS et Cassandra.
Les messages sont des **fixtures synthétiques de protocole**, pas des courses
observées. Ils empruntent le même parseur, la même projection spatiale et le vrai
GBT que le flux Porto. Chaque exécution crée des ressources suffixées par un
identifiant unique et conserve les preuves sous `logs/streaming-demo-<id>/`.

La démonstration :

- publie un premier lot avec un doublon et une course invalide;
- termine brutalement le driver après la moitié des écritures Cassandra;
- vérifie les lignes partielles et l'absence de validation des offsets;
- redémarre avec le même checkpoint et vérifie les 32 lignes des deux créneaux;
- redémarre sans nouvelles données et compare toutes les valeurs, y compris `scored_at`;
- publie de nouveaux départs, un doublon et un événement tardif;
- vérifie les 48 clés attendues, les 16 zones, les comptes et les rejets;
- contrôle que l'identifiant de requête persiste tandis que les quatre identifiants
  d'exécution diffèrent.

Le hook Python `--fail-batch` sert uniquement à cette injection de panne. Le
lanceur normal ne l'active pas. Les topics, tables et checkpoints de démonstration
restent disponibles pour inspection; aucune donnée existante n'est effacée.
