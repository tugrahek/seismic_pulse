# Wrapper for the Seismic Pulse cluster.
# Fixes the project name and loads the course compose file plus docker/compose.override.yml, then forwards all
# arguments to "docker compose". Examples:
#   .\scripts\compose.ps1 config -q
#   .\scripts\compose.ps1 up -d
#   .\scripts\compose.ps1 ps
#   .\scripts\compose.ps1 stop          # halts the cluster, keeps containers and data
# "down" removes the containers and is refused unless -Force is given.

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot

$force = $false
$forward = @()
foreach ($a in $args) {
    if ($a -ceq '-Force') { $force = $true } else { $forward += $a }
}

if (($forward -contains 'down') -and -not $force) {
    [Console]::Error.WriteLine("compose.ps1: refusing 'down' (it removes the containers; with -v it also removes the data volumes).")
    [Console]::Error.WriteLine("Use 'stop' to halt the cluster, or add -Force if you really mean it.")
    exit 2
}

# Docker Desktop's CLI folder may be missing from PATH in some shells; add it for this process only.
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    foreach ($dir in @("$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin", 'C:\Program Files\Docker\Docker\resources\bin')) {
        if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path"; break }
    }
}

$base     = Join-Path $root 'course-assets-v1/docker/docker-compose.yml'
$override = Join-Path $root 'docker/compose.override.yml'

# Compose writes progress to stderr; with 'Stop' PowerShell 5.1 would turn that into a terminating error.
$ErrorActionPreference = 'Continue'
& docker compose -p seismic -f $base -f $override @forward
exit $LASTEXITCODE
