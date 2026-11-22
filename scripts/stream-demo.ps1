$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
& "$PSScriptRoot/stream-run.ps1" -PrepareOnly
Push-Location $repoRoot
try {
    & "$repoRoot/.venv/Scripts/python.exe" -m casamove.streaming.verify_restart
    if ($LASTEXITCODE -ne 0) { throw 'Échec de la démonstration; consulter logs/streaming-demo-*.' }
}
finally { Pop-Location }
