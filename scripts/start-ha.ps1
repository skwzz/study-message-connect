#Requires -Version 5.1
[CmdletBinding()]
param([switch]$Clean)

$ErrorActionPreference = 'Stop'
$composeFile = Join-Path (Split-Path -Parent $PSScriptRoot) 'infra/docker-compose.yml'

if ($Clean) {
    # Reset both profiles, including the shared PostgreSQL volume.
    & (Join-Path $PSScriptRoot 'stop-infra.ps1') -Volumes
}

$services = @('kafka-ha-1', 'kafka-ha-2', 'kafka-ha-3', 'kafka-ha-init-topics', 'postgres', 'kafka-ui-ha')
docker compose -f $composeFile --profile ha up -d @services
if ($LASTEXITCODE -ne 0) { throw "HA infrastructure startup failed (exit $LASTEXITCODE)." }

Write-Host 'Kafka HA     localhost:19092,localhost:29092,localhost:39092'
Write-Host 'Kafka UI HA  http://localhost:8990'
Write-Host 'Postgres     localhost:5432'
Write-Host 'Broker failover commands'
$command = "docker compose -f `"$composeFile`" --profile ha"
foreach ($broker in @('kafka-ha-2', 'kafka-ha-3')) {
    Write-Host "  $command stop $broker"
    Write-Host "  $command start $broker"
}

