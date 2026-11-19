param(
    [Parameter(Mandatory)][ValidateSet('Baselines', 'Models', 'Evaluation', 'All')][string]$Section
)

$ErrorActionPreference = 'Stop'
& "$PSScriptRoot/ml-run.ps1" -Stage $Section -Verify
