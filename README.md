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

## Architecture Big Data cible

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
    CA --> DA[Tableau de bord<br/>optionnel]
```

La plateforme finale comprend :

- Kafka pour transporter les événements ;
- HDFS/Parquet pour conserver les couches Bronze, Silver, Gold et Features ;
- Spark SQL pour les traitements distribués ;
- Spark ML pour l'entraînement et l'évaluation ;
- Spark Structured Streaming pour l'inférence continue ;
- Cassandra pour servir les prédictions ;
- Grafana en option pour leur visualisation.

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

## Progression du projet

```mermaid
flowchart LR
    S0[Étape 0<br/>cadrage] --> S1[Semaine 1<br/>plateforme]
    S1 --> S2[Ingestion et<br/>couche Bronze]
    S2 --> S3[Nettoyage et<br/>couche Silver]
    S3 --> S4[Agrégation et<br/>features]
    S4 --> S5[Modélisation<br/>Spark ML]
    S5 --> S6[Streaming et<br/>Cassandra]
    S6 --> S7[Évaluation et<br/>démonstration]
```

La semaine 1 valide déjà le socle distribué : Kafka, un master et deux workers Spark, un NameNode et deux DataNodes HDFS. Elle vérifie également la publication et la relecture d'événements Porto.

## Démarrage rapide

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

Les consignes de placement des fichiers sont détaillées dans [`data/README.md`](data/README.md). L'architecture, les contrats et l'avancement sont documentés dans [`docs/`](docs/).

## Principe directeur

CasaMove n'est pas uniquement un modèle entraîné dans un notebook. Le projet vise une chaîne reproductible, distribuée et vérifiable, dans laquelle chaque donnée, transformation, rejet et prédiction possède une place clairement définie.
## Semaines 3 et 4

Le [guide d’exécution](docs/semaine-3-4.md) décrit l’ingestion Porto complète,
la grille de 30 minutes et les vérifications Spark. Le
[contrat des données](docs/data-contract.md) fixe le schéma Parquet et les
bornes chronologiques pour les modèles.

## Streaming et reprise

Après installation du modèle de Saad, lancer `./scripts/stream-run.ps1` pour
l'inférence Kafka vers Cassandra. `./scripts/stream-demo.ps1` vérifie la reprise
après une panne réelle du processus entre deux écritures Cassandra, avec des
événements synthétiques isolés des données Porto. Les commandes, preuves et limites
sont décrites dans le [guide streaming](docs/streaming.md).
