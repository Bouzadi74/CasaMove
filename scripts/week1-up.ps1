$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $repoRoot "infra\compose.yaml"

Push-Location $repoRoot
try {
    docker compose -f $compose build spark-master
    if ($LASTEXITCODE -ne 0) { throw "Échec de la construction de l'image Spark CasaMove." }
    docker compose -f $compose up -d kafka namenode datanode-1 datanode-2 spark-master spark-worker-1 spark-worker-2
    if ($LASTEXITCODE -ne 0) { throw "Échec du démarrage Docker Compose." }
    docker compose -f $compose --profile tools run --rm topic-init
    if ($LASTEXITCODE -ne 0) { throw "Échec de l'initialisation du topic Kafka." }
    docker compose -f $compose --profile tools build producer
    if ($LASTEXITCODE -ne 0) { throw "Échec de la construction du producteur." }
}
finally {
    Pop-Location
}

Write-Host "Infrastructure CasaMove démarrée."
Write-Host "Exécutez ./scripts/week1-verify.ps1 pour publier et vérifier les événements."

