param(
    [ValidateSet('train', 'validation', 'test', 'all')][string]$Split = 'test'
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $repoRoot 'infra/compose.yaml'
$job = @(
    '/opt/spark/bin/spark-submit', '--master', 'spark://spark-master:7077',
    '--conf', 'spark.executorEnv.PYTHONPATH=/opt/casamove/src',
    '--conf', 'spark.sql.shuffle.partitions=8',
    '--conf', 'spark.pyspark.python=python3',
    '/opt/casamove/src/casamove/serving/batch_predictions.py',
    '--split', $Split,
    '--cassandra-host', 'cassandra',
    '--cassandra-port', '9042',
    '--config', '/opt/casamove/config/casamove.yaml'
)

docker compose -f $compose build spark-master
if ($LASTEXITCODE -ne 0) { throw 'Échec de construction de l’image Spark CasaMove.' }

docker compose -f $compose up -d --wait `
    cassandra namenode datanode-1 datanode-2 spark-master spark-worker-1 spark-worker-2
if ($LASTEXITCODE -ne 0) { throw 'Échec du démarrage du cluster ou de Cassandra.' }

docker compose -f $compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master @job
if ($LASTEXITCODE -ne 0) { throw "Échec de publication des prédictions ($Split)." }
