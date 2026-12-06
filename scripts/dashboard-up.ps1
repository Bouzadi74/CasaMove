$ErrorActionPreference = 'Stop'
$compose = Join-Path (Split-Path -Parent $PSScriptRoot) 'infra/compose.yaml'
docker compose -f $compose build prediction-exporter
if ($LASTEXITCODE -ne 0) { throw 'Construction de l’exporteur impossible.' }
docker compose -f $compose up -d --wait cassandra prediction-exporter prometheus grafana
if ($LASTEXITCODE -ne 0) { throw 'Démarrage du tableau de bord impossible.' }
$demoUrl = 'http://localhost:3000/d/casamove-predictions/casamove-7c-demande-prevue-a-30-minutes?orgId=1&from=2014-06-24T00:00:00Z&to=2014-06-30T23:30:00Z&timezone=utc&var-source=stream&var-mode=historical&var-zone=06.141.01.03'
Write-Host 'Grafana (démonstration historique Porto, 24–30 juin 2014 UTC) :'
Write-Host $demoUrl
