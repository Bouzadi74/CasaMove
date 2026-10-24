$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
$venvPath = Join-Path $repoRoot ".venv"

if (-not (Test-Path -LiteralPath $venvPath)) {
    python -m venv $venvPath
}

$python = Join-Path $venvPath "Scripts\python.exe"
& $python -m pip install --upgrade pip
& $python -m pip install -e "$repoRoot[dev]"

Write-Host "CasaMove development environment is ready."
Write-Host "Activate it with: .\.venv\Scripts\Activate.ps1"

