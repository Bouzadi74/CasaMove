$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $repoRoot 'infra\compose.yaml'
Push-Location $repoRoot
try {
    foreach ($path in @('/casamove/bronze/trips', '/casamove/silver/trips', '/casamove/gold/kpis/zone_totals', '/casamove/checkpoints/bronze-archive')) {
        docker compose -f $compose exec -T namenode hdfs dfs -test -e $path
        if ($LASTEXITCODE -ne 0) { throw "Chemin HDFS absent : $path" }
        Write-Host "Présent : $path"
    }
    $report = docker compose -f $compose exec -T namenode hdfs fsck /casamove/bronze/trips -files -blocks -locations
    if ($LASTEXITCODE -ne 0 -or (($report -join "`n") -notmatch 'Status: HEALTHY')) { throw 'Archive HDFS non saine.' }
    $replication = docker compose -f $compose exec -T namenode hdfs dfs -stat '%r' /casamove/bronze/trips/batch_id=*/event_year=*/event_month=*/*.parquet
    if ($LASTEXITCODE -ne 0 -or @($replication | Where-Object { $_ -ne '2' }).Count -gt 0) { throw 'Réplication HDFS différente de 2.' }
    docker compose -f $compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master `
        /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
        --conf spark.executorEnv.PYTHONPATH=/opt/casamove/src `
        --conf spark.pyspark.python=python3 `
        --conf spark.executorEnv.PYSPARK_PYTHON=python3 `
        --conf spark.sql.shuffle.partitions=8 `
        /opt/casamove/src/casamove/batch/verify_week2.py
    if ($LASTEXITCODE -ne 0) { throw 'Réconciliation Bronze/Silver/Gold échouée.' }
    & '.venv\Scripts\python.exe' -m pytest --basetemp tmp/pytest-week2-verify
    if ($LASTEXITCODE -ne 0) { throw 'Tests Python échoués.' }
    Write-Host 'Vérification semaine 2 réussie : chemins HDFS, santé, réplication et tests.'
}
finally { Pop-Location }
