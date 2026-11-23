$ErrorActionPreference = 'Stop'
$compose = Join-Path (Split-Path -Parent $PSScriptRoot) 'infra/compose.yaml'
docker compose -f $compose build prediction-exporter
if ($LASTEXITCODE -ne 0) { throw 'Construction de l’exporteur impossible.' }
docker compose -f $compose up -d --wait cassandra prediction-exporter prometheus grafana
if ($LASTEXITCODE -ne 0) { throw 'Démarrage du tableau de bord impossible.' }
Write-Host 'Grafana : http://localhost:3000/d/casamove-predictions'
