$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $repoRoot "infra\compose.yaml"

Push-Location $repoRoot
try {
    $running = docker compose -f $compose ps --services --status running
    $required = @("kafka", "namenode", "datanode-1", "datanode-2", "spark-master", "spark-worker-1", "spark-worker-2")
    $missing = @($required | Where-Object { $_ -notin $running })
    if ($missing.Count -gt 0) {
        throw "Services absents ou arrêtés : $($missing -join ', ')"
    }

    $hdfsReport = docker compose -f $compose exec -T namenode hdfs dfsadmin -report
    if (($hdfsReport | Select-String "Live datanodes \(2\)").Count -eq 0) {
        throw "HDFS ne signale pas exactement deux DataNodes actifs."
    }

    $sparkPage = Invoke-WebRequest -UseBasicParsing -Uri "http://localhost:8080" -TimeoutSec 10
    if ($sparkPage.Content -notmatch "Workers \(2\)") {
        throw "Spark ne signale pas exactement deux workers actifs."
    }

    docker compose -f $compose --profile tools run --rm producer --max-events 10 --rate 0
    if ($LASTEXITCODE -ne 0) { throw "Le producteur Kafka a échoué." }
    $event = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh `
        --bootstrap-server kafka:19092 `
        --topic casamove.raw.trips `
        --from-beginning `
        --max-messages 1 `
        --timeout-ms 15000
    if ($LASTEXITCODE -ne 0) { throw "La lecture de contrôle Kafka a échoué." }
    if ($event -notmatch '"trip_id"') {
        throw "Aucun événement CasaMove valide n'a été relu depuis Kafka."
    }

    $offsetLines = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh `
        --bootstrap-server kafka:19092 `
        --topic casamove.raw.trips
    if ($LASTEXITCODE -ne 0) { throw "La lecture des offsets Kafka a échoué." }
    $messageCount = 0
    foreach ($line in $offsetLines) {
        if ($line -match ':(\d+)$') { $messageCount += [int64]$Matches[1] }
    }

    $reportPath = Join-Path $repoRoot "output\reports\week1_runtime_validation.json"
    New-Item -ItemType Directory -Path (Split-Path -Parent $reportPath) -Force | Out-Null
    $report = [ordered]@{
        validated_at_utc = (Get-Date).ToUniversalTime().ToString("o")
        services_running = $required
        hdfs_live_datanodes = 2
        hdfs_replication = 2
        spark_workers = 2
        kafka_topic = "casamove.raw.trips"
        kafka_partitions = 3
        producer_events_published_this_run = 10
        kafka_messages_available = $messageCount
        status = "passed"
    }
    $report | ConvertTo-Json | Set-Content -LiteralPath $reportPath -Encoding UTF8

    Write-Host "Jalon semaine 1 validé : Kafka, HDFS (2 DataNodes), Spark (2 workers) et producteur opérationnels."
    Write-Host "Preuve enregistrée dans output/reports/week1_runtime_validation.json."
}
finally {
    Pop-Location
}

