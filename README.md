# CasaMove

> Pipeline Big Data académique de prévision de la demande de taxis à Casablanca.

CasaMove cherche à répondre à une question simple : **combien de courses de taxi commenceront dans chacun des 16 arrondissements de Casablanca pendant les 30 prochaines minutes ?**

Le projet transforme des trajectoires historiques en événements, les agrège par zone et par créneau temporel, puis compare plusieurs modèles de prévision. Il couvre toute la chaîne, depuis l'ingestion distribuée jusqu'à la restitution des prédictions.

> [!IMPORTANT]
> Les événements de mobilité proviennent du jeu de données **Porto Taxi Trajectories**. Leur utilisation avec la géographie de Casablanca est une adaptation académique : les courses n'ont pas été observées à Casablanca et le projet ne doit jamais les présenter comme telles.

## L'idée générale

```mermaid
flowchart LR
    A[Trajectoires de taxis<br/>Porto] --> B[Départs de courses<br/>horodatés]
    B --> C[Transposition spatiale<br/>académique]
    D[16 arrondissements<br/>de Casablanca] --> C
    C --> E[Comptage par zone<br/>toutes les 30 minutes]
    E --> F[Historique et variables<br/>sans fuite temporelle]
    F --> G[Modèles de prévision]
    G --> H[Demande prévue<br/>à +30 minutes]
```

Chaque ligne utile du jeu Porto devient un **événement de départ de course** :

- identifiant : `TRIP_ID` ;
- instant de l'événement : `TIMESTAMP` ;
- position d'origine : premier point de `POLYLINE` ;
- zone cible : arrondissement de Casablanca obtenu après la transposition spatiale documentée.

Les événements invalides sont rejetés avec traçabilité. CasaMove construit ensuite une grille complète `arrondissement × créneau de 30 minutes`, y compris les créneaux où aucune course n'est observée.

## Ce que le modèle apprend

Pour une zone et un créneau donnés, la cible `demand_next_30min` correspond au nombre de départs observés pendant le créneau suivant.

```mermaid
flowchart LR
    T2[Créneaux passés<br/>t-2, t-1] --> X[Variables disponibles<br/>à l'instant t]
    T1[Calendrier, zone<br/>et demande à t] --> X
    X --> M[Modèle]
    M --> Y[Prévision de la demande<br/>entre t+30 et t+60 min]
```

L'évaluation respecte l'ordre du temps : entraînement, validation puis test. Les transformations sont ajustées uniquement sur l'entraînement, et les variables retardées ou glissantes ne peuvent utiliser aucune information future.

Deux références naïves sont comparées à trois modèles Spark ML :

- régression linéaire ;
- Random Forest Regressor ;
- GBT Regressor.

Les performances sont mesurées avec la **RMSE** et la **MAE**, globalement et pour chaque arrondissement.

## Comment fonctionne CasaMove

```mermaid
flowchart TB
    P[Porto Taxi Trajectories] -->|relecture des événements| K[Kafka]
    K --> SS[Spark Structured Streaming]
    K --> BR[(HDFS · Bronze)]

    BR --> B[Spark SQL · Traitement batch]
    Z[Limites et attributs<br/>des arrondissements] --> B
    B --> SI[(HDFS · Silver)]
    SI --> GO[(HDFS · Gold)]
    GO --> FE[(HDFS · Features)]

    FE --> ML[Spark ML<br/>entraînement et évaluation]
    ML --> MD[(Modèle retenu)]
    MD --> SS
    SS --> CA[(Cassandra<br/>prédictions)]
    MD --> BP[Prédictions batch<br/>sur le test historique]
    BP --> CA
    CA --> DA[Grafana<br/>classement et évolution]
```

La plateforme comprend :

- Kafka pour transporter les événements ;
- HDFS/Parquet pour conserver les couches Bronze, Silver, Gold et Features ;
- Spark SQL pour les traitements distribués ;
- Spark ML pour l'entraînement et l'évaluation ;
- Spark Structured Streaming pour l'inférence continue ;
- Cassandra pour servir les prédictions ;
- Grafana pour comparer les prévisions par zone et suivre leur évolution.

Le cluster académique cible comporte un master Spark, deux workers, un NameNode HDFS et deux DataNodes avec un facteur de réplication égal à 2.

## Sources de données

- **Porto Taxi Trajectories** : unique source des événements de courses.
- **HCP RGPH 2024** : population, ménages, superficie et densité des zones.
- **Morocco Communes / OpenStreetMap** : référentiel et géométries des arrondissements.
- **Météo** : source optionnelle, conservée uniquement si elle améliore les résultats de validation.

Les datasets restent locaux dans `data/raw` et ne sont jamais versionnés dans Git. Seuls leur organisation et leur manifeste d'intégrité sont conservés dans le dépôt.

## Cycle de vie des données

```mermaid
flowchart LR
    R[Raw<br/>sources immuables] --> B[Bronze<br/>événements parsés]
    B --> S[Silver<br/>courses valides et zonées]
    S --> G[Gold<br/>grille zone-temps complète]
    G --> F[Features<br/>variables et cible ML]
    F --> P[Prédictions<br/>Cassandra]
```

## Organisation du dépôt

```text
config/                   Configuration centralisée
data/                     Zones Raw, Bronze, Silver, Gold et Features
docs/                     Architecture, contrats et décisions
infra/                    Kafka, Spark, HDFS et services Docker
notebooks/                Exploration, jamais logique de production
scripts/                  Installation et vérification du projet
src/casamove/             Package Python principal
  ingestion/              Relecture des courses et production Kafka
  batch/                  Nettoyage, zonage et agrégation
  ml/                     Entraînement et évaluation
  streaming/              Inférence Spark en continu
  serving/                Écriture des prédictions dans Cassandra
tests/                    Tests automatisés
```

## Ce que montre la démonstration

Pour un créneau de 30 minutes, le résultat est une estimation du **nombre de départs de taxi dans chaque arrondissement au créneau suivant**. Le tableau de bord classe les 16 arrondissements pour une même heure cible et affiche l'évolution d'une zone. Il permet de choisir entre les prévisions calculées sur le test historique et celles issues du rejeu Kafka.

Le rejeu Kafka parcourt des courses Porto historiques. Il permet de vérifier l'ingestion, l'inférence et la reprise après une panne ; il ne représente pas un flux de taxis observé aujourd'hui à Casablanca. Les scores RMSE/MAE mesurent la qualité de la prévision sur le jeu de test historique, selon un découpage chronologique.

## État du projet

Le pipeline de données, l'entraînement Spark ML, la publication des prévisions dans Cassandra et la démonstration de reprise du streaming ont été réalisés. Le modèle retenu est un GBT. Le rejeu complet des 1 710 670 courses Porto a produit 280 304 prévisions, sans rejet tardif. Le [bilan de validation](docs/validation-finale.md) décrit les preuves et les limites de cette démonstration académique.

## Explorer le dépôt

- [Architecture et choix techniques](docs/architecture.md)
- [Contrat des données](docs/data-contract.md) et [sources à installer](data/README.md)
- [Modélisation et évaluation](docs/modelisation.md)
- [Inférence Kafka et reprise](docs/streaming.md)
- [Bilan de validation de bout en bout](docs/validation-finale.md)
- [Infrastructure et tableau de bord](infra/README.md)
- [Décisions du projet](docs/decisions.md)

## Démarrage local

Prérequis : Docker Desktop. Python 3.11 ou 3.12 et Java 17 sont nécessaires pour exécuter les outils hors des conteneurs.

```powershell
Copy-Item .env.example .env
./scripts/bootstrap.ps1
./scripts/check.ps1
./scripts/week1-up.ps1
./scripts/week1-verify.ps1
```

Pour contrôler les sources placées dans `data/raw` :

```powershell
python -m casamove inspect-data
```

Les datasets et les modèles ne sont pas versionnés dans Git. Les placer selon le
[guide des données](data/README.md) avant les étapes qui en dépendent. Les commandes
du pipeline et les preuves de vérification se trouvent dans les guides liés ci-dessus.
