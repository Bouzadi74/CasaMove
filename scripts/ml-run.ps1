param(
    [Parameter(Mandatory)][ValidateSet('Baselines', 'Models', 'Evaluation', 'All')][string]$Stage,
    [switch]$Verify
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $repoRoot 'infra/compose.yaml'
$job = @(
    '/opt/spark/bin/spark-submit', '--master', 'spark://spark-master:7077',
    '--conf', 'spark.executorEnv.PYTHONPATH=/opt/casamove/src',
    '--conf', 'spark.sql.shuffle.partitions=8',
    '--conf', 'spark.pyspark.python=python3',
    '/opt/casamove/src/casamove/ml/forecast.py', $Stage,
    '--config', '/opt/casamove/config/casamove.yaml'
)
if ($Verify) { $job += '--verify' }
docker compose -f $compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master @job
if ($LASTEXITCODE -ne 0) { throw "Echec du traitement Spark ML : $Stage" }
