$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
$python = Join-Path $repoRoot ".venv\Scripts\python.exe"

if (-not (Test-Path -LiteralPath $python)) {
    throw "Virtual environment not found. Run ./scripts/bootstrap.ps1 first."
}

Push-Location $repoRoot
try {
    & $python -m ruff check .
    & $python -m pytest
    & $python -m casamove show-config | Out-Null
}
finally {
    Pop-Location
}

Write-Host "CasaMove checks passed."

