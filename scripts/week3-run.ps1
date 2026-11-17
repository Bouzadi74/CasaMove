param(
    [Parameter(Mandatory)][ValidateSet('Silver', 'Grid', 'Features')][string]$Stage,
    [switch]$FullDataset,
    [switch]$SkipProducer,
    [ValidateRange(0, 2147483647)][int]$StartRow = 0,
    [ValidateRange(1, 2147483647)][int]$MaxEvents = 1000
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $repoRoot 'infra/compose.yaml'
$configPath = 'config/casamove.yaml'
$python = Join-Path $repoRoot '.venv/Scripts/python.exe'

function Invoke-Compose {
    docker compose -f $compose @args
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose a échoué : $args" }
}

Push-Location $repoRoot
$timer = [Diagnostics.Stopwatch]::StartNew()
try {
    if ($Stage -eq 'Silver') {
        if (-not (Test-Path -LiteralPath $python)) { throw 'Exécutez scripts/bootstrap.ps1.' }
        $configJson = & $python -m casamove show-config --config $configPath
        if ($LASTEXITCODE -ne 0) { throw 'Configuration illisible. Vérifiez scripts/bootstrap.ps1.' }
        $config = $configJson | Out-String | ConvertFrom-Json
        $boundaries = $config.sources.arrondissement_boundaries
        if (-not (Test-Path -LiteralPath $boundaries -PathType Leaf)) {
            throw "Source locale absente : $boundaries"
        }
        if (-not $SkipProducer) {
            if (-not (Test-Path -LiteralPath $config.sources.porto_trips -PathType Leaf)) {
                throw "CSV Porto absent : $($config.sources.porto_trips)"
            }
            $producer = @('--source', $config.sources.porto_trips, '--topic', $config.streaming.raw_topic,
                '--bootstrap-servers', $config.streaming.lab_bootstrap_servers, '--start-row', $StartRow, '--rate', '0')
            if (-not $FullDataset) { $producer += @('--max-events', $MaxEvents) }
            Invoke-Compose --profile tools run --rm --build producer @producer
        }
        $directories = @('bronze_trips', 'rejected_json', 'bronze_checkpoint', 'silver_trips',
            'silver_rejections', 'gold_demand', 'ml_features') | ForEach-Object {
            $path = [uri]$config.hdfs.$_
            $path.AbsoluteUri.Substring(0, $path.AbsoluteUri.LastIndexOf('/'))
        } | Select-Object -Unique
        Invoke-Compose exec -T namenode hdfs dfs -mkdir -p @directories
        Invoke-Compose exec -T namenode hdfs dfs -chmod 777 @directories
    }

    $submit = @('/opt/spark/bin/spark-submit', '--master', 'spark://spark-master:7077',
        '--conf', 'spark.executorEnv.PYTHONPATH=/opt/casamove/src',
        '--conf', 'spark.sql.shuffle.partitions=8',
        '--conf', 'spark.pyspark.python=python3')
    if ($Stage -eq 'Silver') {
        $archive = $submit + @('--conf', 'spark.jars.ivy=/tmp/casamove-ivy',
            '--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1',
            '/opt/casamove/src/casamove/streaming/archive_to_hdfs.py',
            '--bootstrap-servers', $config.streaming.lab_bootstrap_servers, '--topic', $config.streaming.raw_topic,
            '--starting-offsets', $config.streaming.starting_offsets,
            '--output', $config.hdfs.bronze_trips, '--rejected-output', $config.hdfs.rejected_json,
            '--checkpoint', $config.hdfs.bronze_checkpoint,
            '--max-offsets-per-trigger', $config.streaming.archive_max_offsets_per_trigger,
            '--strict-offsets', '--available-now')
        Invoke-Compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master @archive
        Invoke-Compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master @submit /opt/casamove/src/casamove/batch/prepare_trips.py --config "/opt/casamove/$configPath"
    } else {
        Invoke-Compose exec -T -e PYTHONPATH=/opt/casamove/src spark-master @submit /opt/casamove/src/casamove/batch/demand.py $Stage --config "/opt/casamove/$configPath"
    }
    Write-Host "$Stage termine. Duree : $($timer.Elapsed). Fin UTC : $([datetime]::UtcNow.ToString('o'))"
} finally {
    Pop-Location
}
