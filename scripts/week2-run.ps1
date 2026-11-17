param(
    [ValidateRange(1, 1000000)][int]$MaxEvents = 1000,
    [switch]$SkipProducer
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $repoRoot 'infra\compose.yaml'
$python = Join-Path $repoRoot '.venv\Scripts\python.exe'
Push-Location $repoRoot
try {
    if (-not (Test-Path -LiteralPath $python)) { throw 'Exécutez scripts/bootstrap.ps1 avant la semaine 2.' }
    $config = (& $python -m casamove show-config | Out-String | ConvertFrom-Json)
    if ($LASTEXITCODE -ne 0) { throw 'Lecture de la configuration impossible.' }
    $running = @(docker compose -f $compose ps --services --status running)
    foreach ($service in @('kafka', 'namenode', 'datanode-1', 'datanode-2', 'spark-master', 'spark-worker-1', 'spark-worker-2')) {
        if ($service -notin $running) { throw "Service absent : $service. Lancez scripts/week1-up.ps1." }
    }
    if (-not $SkipProducer) {
        docker compose -f $compose --profile tools run --rm producer --max-events $MaxEvents --rate 0
        if ($LASTEXITCODE -ne 0) { throw 'Publication Kafka échouée.' }
    }

    # Permissions de laboratoire uniquement: le processus Spark doit écrire dans HDFS.
    docker compose -f $compose exec -T namenode hdfs dfs -mkdir -p /casamove/bronze /casamove/silver /casamove/gold /casamove/checkpoints
    if ($LASTEXITCODE -ne 0) { throw 'Création des dossiers HDFS échouée.' }
    docker compose -f $compose exec -T namenode hdfs dfs -chmod -R 777 /casamove
    if ($LASTEXITCODE -ne 0) { throw 'Permissions HDFS échouées.' }

    $submit = @('/opt/spark/bin/spark-submit', '--master', 'spark://spark-master:7077',
        '--deploy-mode', 'client', '--conf', 'spark.executorEnv.PYTHONPATH=/opt/casamove/src',
        '--conf', 'spark.sql.shuffle.partitions=8',
        '--conf', 'spark.pyspark.python=python3', '--conf', 'spark.executorEnv.PYSPARK_PYTHON=python3')
    $archive = $submit + @('--conf', 'spark.jars.ivy=/tmp/casamove-ivy',
        '--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1',
        '/opt/casamove/src/casamove/streaming/archive_to_hdfs.py',
        '--bootstrap-servers', 'kafka:19092', '--topic', $config.streaming.raw_topic,
        '--starting-offsets', $config.streaming.starting_offsets,
        '--output', $config.hdfs.bronze_trips,
        '--rejected-output', $config.hdfs.rejected_json,
        '--checkpoint', $config.hdfs.bronze_checkpoint,
        '--available-now')
    docker compose -f $compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master @archive
    if ($LASTEXITCODE -ne 0) { throw 'Archivage Bronze échoué.' }
    $silver = $submit + @('/opt/casamove/src/casamove/batch/prepare_trips.py')
    docker compose -f $compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master @silver
    if ($LASTEXITCODE -ne 0) { throw 'Préparation Silver échouée.' }
    $kpis = $submit + @('/opt/casamove/src/casamove/batch/compute_kpis.py')
    docker compose -f $compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master @kpis
    if ($LASTEXITCODE -ne 0) { throw 'Calcul des KPI échoué.' }
    Write-Host 'Semaine 2 : Bronze, Silver et KPI terminés. Lancez scripts/week2-verify.ps1.'
}
finally { Pop-Location }
