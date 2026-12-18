param([switch]$Demo)
$ErrorActionPreference = 'Stop'
$repo = $PSScriptRoot
$tools = Join-Path $repo '..\..\work'
$dotnet = Join-Path $tools 'dotnet\dotnet.exe'
if (-not (Test-Path $dotnet)) { $dotnet = (Get-Command dotnet -ErrorAction Stop).Source }
$python = Join-Path $tools 'python\python.exe'
if (-not (Test-Path $python)) { $python = (Get-Command python -ErrorAction Stop).Source }
$env:AIOPS_PYTHON = $python
$env:AIOPS_WORKER = Join-Path $repo 'worker\worker.py'
$env:AIOPS_TWIN = Join-Path $repo 'lab\twin.py'
if (-not $env:AIOPS_DATA) { $env:AIOPS_DATA = Join-Path $repo '.local' }
$env:DOTNET_CLI_TELEMETRY_OPTOUT = '1'
Push-Location $repo
try {
    $project = Join-Path $repo 'src\AiOps.Core\AiOps.Core.csproj'
    if ($Demo) { & $dotnet run --project $project --no-launch-profile -- --demo }
    else { & $dotnet run --project $project --no-launch-profile }
    if ($LASTEXITCODE -ne 0) { throw "dotnet exited with $LASTEXITCODE" }
} finally { Pop-Location }
