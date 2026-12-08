#Requires -Version 5.1
[CmdletBinding()]
param([switch]$Volumes)

$ErrorActionPreference = 'Stop'
$composeFile = Join-Path (Split-Path -Parent $PSScriptRoot) 'infra/docker-compose.yml'
$downArgs = @('down')
if ($Volumes) { $downArgs += '-v' }

# Enabling ha includes both the unprofiled services and the HA services.
docker compose -f $composeFile --profile ha @downArgs
if ($LASTEXITCODE -ne 0) { throw "Infrastructure shutdown failed (exit $LASTEXITCODE)." }

Write-Host 'Default and HA infrastructure stopped.'
if ($Volumes) { Write-Host 'Compose volumes removed.' }

