# Organisation locale des données

Tous les fichiers ci-dessous restent locaux et sont ignorés par Git. Les sources téléchargées doivent rester intactes dans le dossier `raw`.

```text
data/
  raw/                                      # sources originales
    porto/train.csv
    morocco_communes/arrondissements.csv
    morocco_communes/arrondissements.geojson
  bronze/                                   # enregistrements sources interprétés
  silver/                                   # courses nettoyées et affectées aux zones
  gold/                                     # demande par zone et créneau de 30 minutes
  features/                                 # table ML sans fuite de données
  checkpoints/                              # points de reprise Spark Streaming
```

Le paquet UCI/Kaggle peut contenir des fichiers supplémentaires liés à la compétition. Dans un premier temps, CasaMove requiert uniquement le fichier des trajectoires d'entraînement. Conservez les licences des sources et enregistrez les sommes de contrôle dans `data/raw/manifest.sha256` lorsque la sélection des fichiers sera définitive.


## Téléchargement des sources

- Télécharger le paquet de l’[UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/339/taxi%2B), extraire l’archive interne `train.csv.zip`, puis placer `train.csv` dans `data/raw/porto/`.
- Télécharger le CSV des attributs et le GeoJSON des arrondissements dans [Communes du Maroc](https://communes.pages.dev/fr/docs/downloads/). Garder le CSV tel quel. Dans le GeoJSON, conserver les 16 entités dont le code figure dans les lignes CSV de la commune `06.141.01.0`, dans l’ordre du GeoJSON d’origine. Conserver les autres clés du document et sérialiser en UTF-8 sans espaces de mise en forme ni saut de ligne final.
- Comparer les trois empreintes SHA-256 à `data/raw/manifest.sha256` avant de reconstruire Silver, Gold et Features.
