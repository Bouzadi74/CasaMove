# Infrastructure

Le fichier `compose.yaml` fournit le cluster distribué demandé pour CasaMove avec des versions fixes.

Services attendus :

- Broker Kafka et initialisation des topics
- Un Spark master et deux workers
- Un NameNode HDFS et deux DataNodes, avec un facteur de réplication égal à 2
- Cassandra
- Grafana facultatif

N'utilisez pas de tags flottants comme `latest`. Les données des services doivent être conservées dans des volumes nommés. Ajoutez également des contrôles d'état avant d'activer les traitements du pipeline.

## Services de la semaine 1

- Kafka 4.3.1 en mode KRaft, accessible depuis l'hôte sur `localhost:9092`.
- Spark 3.5.1 avec un master et deux workers.
- Hadoop/HDFS 3.5.0 avec un NameNode, deux DataNodes et une réplication égale à 2.
- Un conteneur outil crée le topic `casamove.raw.trips`.
- Un producteur Python rejoue progressivement le fichier Porto dans Kafka.

Les trois services HDFS s'exécutent comme utilisateur `root` dans les conteneurs afin d'initialiser leurs volumes Docker nommés. Cette configuration est limitée au cluster pédagogique local et ne doit pas être reprise telle quelle en production.

## Lancement et vérification

Docker Desktop doit être démarré avant l'exécution.

```powershell
./scripts/week1-up.ps1
./scripts/week1-verify.ps1
```

Interfaces disponibles après le démarrage :

- Spark master : <http://localhost:8080>
- Spark worker 1 : <http://localhost:8081>
- Spark worker 2 : <http://localhost:8082>
- HDFS NameNode : <http://localhost:9870>
- HDFS DataNode 1 : <http://localhost:9864>
- HDFS DataNode 2 : <http://localhost:9865>

Pour arrêter les services sans supprimer les volumes :

```powershell
docker compose -f infra/compose.yaml down
```

# Tableau de bord des prédictions

Depuis la racine du dépôt, après la publication batch des prédictions :

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\dashboard-up.ps1
```

Ouvrir <http://localhost:3000/d/casamove-predictions>. La connexion locale utilise
`admin` et le mot de passe `admin` par défaut ; définir `GRAFANA_ADMIN_PASSWORD`
avant le premier démarrage pour choisir un autre mot de passe. Les volumes Grafana
et Prometheus conservent leur état entre les démarrages.

L'API en lecture seule de l'exporteur lit les prévisions Cassandra. Grafana présente
le classement des 16 arrondissements pour **un même créneau cible de 30 minutes** et
une courbe pour l'arrondissement sélectionné. La vue initiale montre la dernière
semaine du test batch historique. Choisir « Dernier créneau disponible »
pour suivre les nouvelles lignes Cassandra, ou « Historique » puis une plage de dates
pour explorer le test batch. En mode historique, la borne finale sélectionne le
créneau du classement ; la plage complète définit la courbe (31 jours au maximum).
Quand de nouveaux créneaux sont publiés, régler aussi la plage temporelle sur leurs
dates pour les voir sur la courbe.
L'horodatage est affiché en UTC. Les valeurs sont les sorties brutes du modèle.

Les données actuellement chargées viennent du test historique Porto projeté
académiquement sur Casablanca. Il ne s'agit pas de courses observées à Casablanca
ni d'un flux temps réel. Le mode « Dernier créneau disponible » lit actuellement
la table batch `demand_predictions`. Le job Kafka écrit séparément dans
`demand_predictions_stream` ; son affichage n'est pas encore raccordé au tableau
de bord. Prometheus conserve
les métriques techniques, mais le tableau de bord utilise les prévisions détaillées.

Pour vérifier la source du tableau de bord :

```powershell
docker compose -f .\infra\compose.yaml exec -T prometheus `
  wget -qO- 'http://prediction-exporter:8000/api/forecasts?mode=latest'
```

