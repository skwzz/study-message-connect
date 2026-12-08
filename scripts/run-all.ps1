#Requires -Version 5.1
[CmdletBinding()]
param(
    [ValidateSet('default', 'ha')]
    [string]$Profile = 'default',
    [switch]$SkipBuild
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$frontend = Join-Path $repoRoot 'frontend'
$logs = Join-Path $PSScriptRoot 'logs'
$pidFile = Join-Path $logs 'pids.json'

function Test-Java21 {
    param([string]$Executable)

    # java -version writes to stderr even on success.
    $ErrorActionPreference = 'Continue'
    $version = & $Executable -version 2>&1 | Out-String
    return ($LASTEXITCODE -eq 0 -and $version -match '(?m)version "21(?:[.+"-])')
}

$javaPaths = @()
if ($env:JAVA_HOME) { $javaPaths += (Join-Path $env:JAVA_HOME 'bin/java.exe') }
$javaOnPath = Get-Command java.exe -ErrorAction SilentlyContinue
if ($javaOnPath) { $javaPaths += $javaOnPath.Source }
$javaPaths += 'C:/java/jdk-21/bin/java.exe'
$java = $null
foreach ($candidate in $javaPaths) {
    if ((Test-Path -LiteralPath $candidate -PathType Leaf) -and (Test-Java21 $candidate)) {
        $java = $candidate
        break
    }
}
if (-not $java) { throw 'Java 21 is required. Set JAVA_HOME to a JDK 21 installation.' }

$node = (Get-Command node.exe -ErrorAction Stop).Source
& $node --version
if ($LASTEXITCODE -ne 0) { throw "Node.js check failed (exit $LASTEXITCODE)." }

docker compose version
if ($LASTEXITCODE -ne 0) { throw "Docker Compose check failed (exit $LASTEXITCODE)." }
docker info --format '{{.ServerVersion}}'
if ($LASTEXITCODE -ne 0) { throw "Docker daemon check failed (exit $LASTEXITCODE)." }

if (Test-Path -LiteralPath $pidFile) {
    throw 'Run stop-all.ps1 before starting another application session.'
}

if (-not $SkipBuild) {
    $previousJavaHome = $env:JAVA_HOME
    Push-Location -LiteralPath $repoRoot
    try {
        $env:JAVA_HOME = Split-Path -Parent (Split-Path -Parent $java)
        & .\backend\gradlew.bat -p backend bootJar --no-daemon
        if ($LASTEXITCODE -ne 0) { throw "Gradle bootJar failed (exit $LASTEXITCODE)." }
    } finally {
        $env:JAVA_HOME = $previousJavaHome
        Pop-Location
    }
}

if (-not (Test-Path -LiteralPath (Join-Path $frontend 'node_modules') -PathType Container)) {
    Push-Location -LiteralPath $frontend
    try {
        npm.cmd install
        if ($LASTEXITCODE -ne 0) { throw "npm install failed (exit $LASTEXITCODE)." }
    } finally {
        Pop-Location
    }
}

$services = @(
    @{ Name = 'order-service'; Label = 'Order'; Port = 8081 }
    @{ Name = 'payment-service'; Label = 'Payment'; Port = 8082 }
    @{ Name = 'inventory-service'; Label = 'Inventory'; Port = 8083 }
    @{ Name = 'observatory-service'; Label = 'Observatory API'; Port = 8080 }
    @{ Name = 'frontend'; Label = 'Frontend Studio'; Port = 5173 }
)

foreach ($service in $services) {
    $service.Url = "http://localhost:$($service.Port)"
    $service.Health = "$($service.Url)/actuator/health"
    $service.Executable = $java
    $service.WorkingDirectory = $repoRoot
    if ($service.Name -eq 'frontend') {
        $vite = Join-Path $frontend 'node_modules/vite/bin/vite.js'
        if (-not (Test-Path -LiteralPath $vite -PathType Leaf)) {
            throw 'Vite is missing. Run npm install in frontend.'
        }

        $service.Health = $service.Url
        $service.Executable = $node
        $service.WorkingDirectory = $frontend
        $service.Arguments = "`"$vite`" --port 5173 --strictPort"
        continue
    }

    $jar = Get-ChildItem -LiteralPath (Join-Path $repoRoot "backend/$($service.Name)/build/libs") -Filter '*.jar' -File -ErrorAction SilentlyContinue |
        Where-Object { $_.Name -notmatch '-(?:plain|sources|javadoc)\.jar$' } |
        Sort-Object LastWriteTimeUtc -Descending |
        Select-Object -First 1
    if (-not $jar) { throw "Boot JAR for $($service.Name) is missing. Run without -SkipBuild." }

    $service.Arguments = "-jar `"$($jar.FullName)`""
    if ($Profile -eq 'ha') { $service.Arguments += ' --spring.profiles.active=ha' }
}

New-Item -ItemType Directory -Path $logs -Force | Out-Null
# Reserve the PID file before launching any process.
New-Item -ItemType File -Path $pidFile -Value '[]' | Out-Null
$started = @()
try {
    foreach ($service in $services) {
        $startOptions = @{
            FilePath = $service.Executable
            ArgumentList = $service.Arguments
            WorkingDirectory = $service.WorkingDirectory
            WindowStyle = 'Hidden'
            RedirectStandardOutput = Join-Path $logs "$($service.Name).log"
            RedirectStandardError = Join-Path $logs "$($service.Name).err.log"
            PassThru = $true
        }
        $process = Start-Process @startOptions
        $started += [pscustomobject]@{
            Service = $service.Name
            Pid = $process.Id
            StartTicks = $process.StartTime.ToUniversalTime().Ticks
        }
        ConvertTo-Json -InputObject $started | Set-Content -LiteralPath $pidFile -Encoding UTF8
        $service.Process = $process
    }
} catch {
    $launchError = $_
    ConvertTo-Json -InputObject $started | Set-Content -LiteralPath $pidFile -Encoding UTF8
    & (Join-Path $PSScriptRoot 'stop-all.ps1')
    throw $launchError
}

$deadline = [datetime]::UtcNow.AddSeconds(30)
$pending = $services
do {
    $pending = @($pending | Where-Object {
        if ($_.Process.HasExited) { return $true }
        try {
            $response = Invoke-WebRequest -Uri $_.Health -UseBasicParsing -TimeoutSec 2
            return ($response.StatusCode -ne 200)
        } catch {
            return $true
        }
    })
    if ($pending.Count -eq 0) { break }
    Start-Sleep -Seconds 1
} while ([datetime]::UtcNow -lt $deadline)

foreach ($service in $services) {
    Write-Host ('{0,-16} {1}' -f $service.Label, $service.Url)
}
Write-Host "Logs and process IDs are in $logs"
if ($pending.Count -gt 0) {
    Write-Warning "Health checks timed out for $($pending.Name -join ', '). See the service logs for details."
}

