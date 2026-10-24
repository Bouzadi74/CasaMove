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

