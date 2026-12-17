$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$workspaceRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$dbxExe = $env:DATABRICKS_CLI
if (-not $dbxExe) {
    $databricksCommand = Get-Command databricks -ErrorAction SilentlyContinue
    if ($databricksCommand) { $dbxExe = $databricksCommand.Source }
}
if (-not $dbxExe) { throw 'Set DATABRICKS_CLI or add the Databricks CLI to PATH.' }
$profileName = if ($env:DATABRICKS_PROFILE) { $env:DATABRICKS_PROFILE } else { 'FACTORYPULSE' }
$hostUrl = $env:DATABRICKS_HOST
$kafkaBootstrap = $env:FACTORYPULSE_KAFKA_BOOTSTRAP
$kafkaUsername = $env:FACTORYPULSE_KAFKA_USERNAME
$assetRoot = if ($env:FACTORYPULSE_VOLUME) { $env:FACTORYPULSE_VOLUME.TrimEnd('/') } else { '/Volumes/workspace/fp_integration_setup/assets' }
$wheelLocal = Join-Path $workspaceRoot 'dist\factorypulse-1.0.0-py3-none-any.whl'
$wheelVolume = "$assetRoot/factorypulse-1.0.0-py3-none-any.whl"
$fixtureVolume = "$assetRoot/events.jsonl"

if (-not (Test-Path -LiteralPath $dbxExe)) { throw "Databricks CLI not found at $dbxExe" }
if (-not $kafkaBootstrap) { throw 'Set FACTORYPULSE_KAFKA_BOOTSTRAP to your SASL_SSL broker host:port.' }
if (-not $kafkaUsername) { throw 'Set FACTORYPULSE_KAFKA_USERNAME to the Aiven service user.' }
$pythonPath = $env:FACTORYPULSE_PYTHON
if (-not $pythonPath) {
    $pythonCommand = Get-Command python -ErrorAction SilentlyContinue
    if ($pythonCommand) { $pythonPath = $pythonCommand.Source }
}
if (-not $pythonPath -or -not (Test-Path -LiteralPath $pythonPath)) {
    throw 'Set FACTORYPULSE_PYTHON to a Python executable or add Python to PATH.'
}

$env:PYTHONPATH = @(
    (Join-Path $workspaceRoot 'src'),
    (Join-Path $workspaceRoot '.local-deps'),
    (Join-Path $workspaceRoot '.build-deps')
) -join ';'

function Invoke-Dbx {
    param([Parameter(ValueFromRemainingArguments = $true)][string[]]$CliArguments)
    & $dbxExe @CliArguments
    if ($LASTEXITCODE -ne 0) {
        throw "Databricks CLI failed with exit code $LASTEXITCODE"
    }
}

Write-Host 'Checking the secure Databricks CLI profile...'
& $dbxExe auth describe --profile $profileName *> $null
if ($LASTEXITCODE -ne 0) {
    if (-not $hostUrl) { throw 'Set DATABRICKS_HOST when browser sign-in is required.' }
    Write-Host 'Complete the Databricks browser sign-in. The CLI will use Windows secure token storage.'
    Invoke-Dbx auth login --profile $profileName --host $hostUrl --timeout 5m --configure-cluster=false --configure-serverless=false
}

Write-Host 'Updating the topic-scoped Kafka username in Databricks Secrets...'
Invoke-Dbx secrets put-secret factorypulse-kafka kafka-username --string-value $kafkaUsername --profile $profileName
Write-Host "Enter the password for Aiven service user $kafkaUsername at the hidden Databricks CLI prompt. Do not paste it into chat."
Invoke-Dbx secrets put-secret factorypulse-kafka kafka-password --profile $profileName

Write-Host 'Building the FactoryPulse wheel...'
Push-Location $workspaceRoot
try {
    & $pythonPath -m build --wheel
    if ($LASTEXITCODE -ne 0) { throw 'Wheel build failed.' }

    Write-Host 'Uploading the wheel and validating the Free Edition bundle...'
    Invoke-Dbx fs cp $wheelLocal "dbfs:$wheelVolume" --overwrite --profile $profileName
    $bundleVariables = @(
        '--var', "wheel_path=$wheelVolume",
        '--var', "input_path=$fixtureVolume",
        '--var', "kafka_bootstrap=$kafkaBootstrap",
        '--var', "test_checkpoint=$assetRoot/checkpoints/factorypulse-release"
    )
    Invoke-Dbx bundle validate --target free --profile $profileName @bundleVariables
    Invoke-Dbx bundle deploy --target free --select jobs.aiven_kafka_bronze --profile $profileName @bundleVariables

    Write-Host 'Running the Kafka-to-Bronze integration job. It publishes and consumes twenty synthetic events using the topic-scoped Databricks secret...'
    $runArguments = @('bundle', 'run', '--target', 'free', '--profile', $profileName) + $bundleVariables + @('aiven_kafka_bronze')
    Invoke-Dbx @runArguments
} finally {
    Pop-Location
}
