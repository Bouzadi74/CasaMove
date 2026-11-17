param(
    [Parameter(Mandatory)][ValidateSet('Silver', 'Grid', 'Features', 'All')][string]$Section
)

$ErrorActionPreference = 'Stop'
$compose = Join-Path (Split-Path -Parent $PSScriptRoot) 'infra/compose.yaml'
docker compose -f $compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master `
    /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
    --conf spark.executorEnv.PYTHONPATH=/opt/casamove/src --conf spark.sql.shuffle.partitions=8 `
    /opt/casamove/src/casamove/batch/verify_week3.py $Section --config /opt/casamove/config/casamove.yaml
if ($LASTEXITCODE -ne 0) { throw "Verification $Section echouee." }
