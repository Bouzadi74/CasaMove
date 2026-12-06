$ErrorActionPreference = 'Stop'
$compose = Join-Path (Split-Path -Parent $PSScriptRoot) 'infra/compose.yaml'
docker compose -f $compose up -d --wait cassandra namenode datanode-1 datanode-2 spark-master spark-worker-1 spark-worker-2
if ($LASTEXITCODE -ne 0) { throw 'Cluster indisponible.' }
docker compose -f $compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master `
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
  --conf spark.executorEnv.PYTHONPATH=/opt/casamove/src `
  /opt/casamove/src/casamove/serving/actuals.py
if ($LASTEXITCODE -ne 0) { throw 'Publication des comptages Gold impossible.' }
