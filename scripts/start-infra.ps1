#Requires -Version 5.1
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$composeFile = Join-Path (Split-Path -Parent $PSScriptRoot) 'infra/docker-compose.yml'

docker compose -f $composeFile up -d
if ($LASTEXITCODE -ne 0) { throw "Default infrastructure startup failed (exit $LASTEXITCODE)." }

docker compose -f $composeFile ps --all
if ($LASTEXITCODE -ne 0) { throw "Unable to read Compose status (exit $LASTEXITCODE)." }

Write-Host 'Kafka     localhost:9092'
Write-Host 'Kafka UI  http://localhost:8989'
Write-Host 'Postgres  localhost:5432'

