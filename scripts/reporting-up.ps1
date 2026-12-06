$ErrorActionPreference = 'Stop'
$compose = Join-Path (Split-Path -Parent $PSScriptRoot) 'infra/compose.yaml'
docker compose -f $compose build reporting
if ($LASTEXITCODE -ne 0) { throw 'Construction de CasaMove Reporting impossible.' }
docker compose -f $compose up -d --wait kafka cassandra namenode datanode-1 datanode-2 spark-master spark-worker-1 spark-worker-2 reporting
if ($LASTEXITCODE -ne 0) { throw 'Démarrage de CasaMove Reporting impossible.' }
Write-Host 'CasaMove Reporting : http://localhost:8088'
