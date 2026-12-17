param([ValidateSet("setup","test","dashboard","snapshot","health","integration")][string]$Action="test",
[string]$EnvironmentPath="D:\DevTools\FactoryPulse-v1")
$ErrorActionPreference="Stop"
$python=Join-Path $EnvironmentPath "Scripts\python.exe"
$previousIntegration=$env:FACTORYPULSE_INTEGRATION
Push-Location (Join-Path $PSScriptRoot "..")
try {
switch ($Action) {
"setup" {
if (!(Test-Path $python)) {
    if ($env:FACTORYPULSE_PYTHON) { & $env:FACTORYPULSE_PYTHON -m venv $EnvironmentPath }
    else { py -3.13 -m venv $EnvironmentPath }
}
& $python -m pip install -e ".[dev,dashboard]" --cache-dir (Join-Path $EnvironmentPath "cache")
}
"dashboard" { & $python -m streamlit run dashboard/app.py }
"test" { & $python -m pytest -q -m "not integration" }
"snapshot" { & $python scripts/snapshot.py }
"health" {
docker compose --env-file docker/.env -f docker/docker-compose.yml ps
(Invoke-RestMethod http://127.0.0.1:8083/connectors/factorypulse-sqlserver/status).tasks | Select-Object id,state
}
"integration" {
$env:FACTORYPULSE_INTEGRATION="1"
& $python -m pytest -q -m integration
}
}
if ($LASTEXITCODE) {throw "FactoryPulse command failed"}
} finally {
    $env:FACTORYPULSE_INTEGRATION=$previousIntegration
    Pop-Location
}
