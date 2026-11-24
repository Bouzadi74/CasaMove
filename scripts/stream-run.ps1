param(
    [switch]$AvailableNow,
    [switch]$PrepareOnly,
    [string]$Topic,
    [string]$Checkpoint,
    [string]$Table,
    [string]$StartUtc,
    [int]$MaxOffsets
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $repoRoot 'infra/compose.yaml'
docker compose -f $compose up -d --wait kafka cassandra namenode datanode-1 datanode-2 spark-master spark-worker-1 spark-worker-2
if ($LASTEXITCODE -ne 0) { throw 'Démarrage du cluster impossible.' }
docker compose -f $compose exec -T namenode hdfs dfs -mkdir -p /casamove/checkpoints
if ($LASTEXITCODE -ne 0) { throw 'Création du répertoire de checkpoints impossible.' }
docker compose -f $compose exec -T namenode hdfs dfs -chmod 777 /casamove/checkpoints
if ($LASTEXITCODE -ne 0) { throw 'Permissions du répertoire de checkpoints impossibles.' }
if ($PrepareOnly) { return }

if (-not $Topic) {
    $python = Join-Path $repoRoot '.venv/Scripts/python.exe'
    Push-Location $repoRoot
    try {
        $config = (& $python -m casamove show-config | Out-String | ConvertFrom-Json)
        if ($LASTEXITCODE -ne 0) { throw 'Lecture de la configuration impossible.' }
        $Topic = $config.streaming.raw_topic
    }
    finally { Pop-Location }
}
docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
    --bootstrap-server kafka:19092 --create --if-not-exists --topic $Topic `
    --partitions 3 --replication-factor 1
if ($LASTEXITCODE -ne 0) { throw 'Création du topic impossible.' }

$job = @('/opt/spark/bin/spark-submit', '--master', 'spark://spark-master:7077',
    '--conf', 'spark.executorEnv.PYTHONPATH=/opt/casamove/src',
    '--conf', 'spark.sql.shuffle.partitions=8',
    '--conf', 'spark.pyspark.python=python3',
    '--conf', 'spark.jars.ivy=/tmp/casamove-ivy',
    '--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1',
    '/opt/casamove/src/casamove/streaming/predict_demand.py',
    '--cassandra-host', 'cassandra')
if ($AvailableNow) { $job += '--available-now' }
if ($Topic) { $job += @('--topic', $Topic) }
if ($Checkpoint) { $job += @('--checkpoint', $Checkpoint) }
if ($Table) { $job += @('--table', $Table) }
if ($StartUtc) { $job += @('--start-utc', $StartUtc) }
if ($MaxOffsets) { $job += @('--max-offsets', $MaxOffsets) }
docker compose -f $compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master @job
if ($LASTEXITCODE -ne 0) { throw 'Inférence interrompue; relancez avec le même checkpoint.' }
