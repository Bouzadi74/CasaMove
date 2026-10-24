# CasaMove

CasaMove est un pipeline Big Data académique qui prévoit, pour chacun des 16 arrondissements de Casablanca, le nombre de courses de taxi qui commenceront pendant les 30 minutes suivantes. L'historique des événements provient du jeu de données Porto Taxi Trajectories. L'utilisation de la géographie de Casablanca constitue une adaptation académique explicite et ne signifie pas que les courses ont réellement eu lieu à Casablanca.

## État actuel

L'étape 0 est définie et documentée. Ce dépôt contient la structure initiale, le contrat de configuration, le point d'entrée en ligne de commande, les zones de données, les tests et les limites d'implémentation du futur pipeline.

## Organisation du dépôt

```text
config/                   Configuration partagée du projet
data/                     Zones locales de données non suivies par Git
docs/                     Architecture, contrats et décisions
infra/                    Définitions des conteneurs et du cluster
notebooks/                Exploration temporaire uniquement
scripts/                  Scripts Windows d'installation et de vérification
src/casamove/             Package Python de production
  ingestion/              Relecture des fichiers et producteurs Kafka
  batch/                  Nettoyage, mapping, agrégation et variables
  ml/                     Entraînement et évaluation
  streaming/              Inférence avec Structured Streaming
  serving/                Adaptateurs de sortie vers Cassandra
tests/                    Tests automatisés rapides
output/docx/              Livrables académiques
```

## Démarrage rapide

Prérequis : Docker Desktop. Python 3.11 ou 3.12 et Java 17 sont également nécessaires pour exécuter les outils hors des conteneurs.

```powershell
Copy-Item .env.example .env
./scripts/bootstrap.ps1
./scripts/check.ps1
python -m casamove show-config
```

Pour démarrer et contrôler le jalon de la semaine 1 :

```powershell
./scripts/week1-up.ps1
./scripts/week1-verify.ps1
```

Pour générer le rapport d'inventaire complet des données :

```powershell
python -m casamove inspect-data
```

Placez les fichiers sources téléchargés selon les indications de `data/README.md`. Les jeux de données ne doivent pas être ajoutés à Git.

## Étapes prévues

1. Inventorier et valider toutes les sources téléchargées.
2. Implémenter le nettoyage des courses et l'extraction de leur point de départ.
3. Affecter les origines aux 16 zones cibles et construire la grille complète des créneaux de 30 minutes.
4. Construire les variables sans fuite de données et effectuer les découpages chronologiques entraînement/validation/test.
5. Entraîner les modèles de référence et les trois modèles de régression Spark ML.
6. Ajouter la relecture Kafka, la persistance HDFS, l'inférence en streaming, Cassandra et les tableaux de bord.

