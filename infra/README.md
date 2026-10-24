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

