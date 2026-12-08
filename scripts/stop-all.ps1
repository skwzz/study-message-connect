#Requires -Version 5.1
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$pidFile = Join-Path $PSScriptRoot 'logs/pids.json'
if (-not (Test-Path -LiteralPath $pidFile -PathType Leaf)) {
    Write-Host 'No application processes are registered.'
    return
}

$processes = Get-Content -LiteralPath $pidFile -Raw -Encoding UTF8 | ConvertFrom-Json
$failed = @()
foreach ($entry in $processes) {
    $process = Get-Process -Id $entry.Pid -ErrorAction SilentlyContinue
    # Match the creation time as Windows can reuse a PID after a process exits.
    if (-not $process -or $process.HasExited -or
        $process.StartTime.ToUniversalTime().Ticks -ne [long]$entry.StartTicks) {
        continue
    }

    taskkill.exe /PID "$($entry.Pid)" /T /F
    if ($LASTEXITCODE -ne 0 -and -not $process.HasExited) {
        $failed += $entry.Service
    }
}

if ($failed.Count -gt 0) {
    throw "Unable to stop $($failed -join ', '). The PID file was kept for retry."
}

Remove-Item -LiteralPath $pidFile
Write-Host 'Application process trees stopped and PID file removed.'

