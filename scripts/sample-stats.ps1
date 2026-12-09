# Samples container memory of the whole project until a marker file appears (or -MaxSeconds passes) and appends CSV rows
# "utc timestamp,container,usage / limit" to -Out. Used to record peak memory during a test:
#   Start-Process powershell -ArgumentList '-File','scripts\sample-stats.ps1','-Out','out\logs\stats_x.csv','-Marker','out\logs\stats_x.stop'
#   New-Item out\logs\stats_x.stop    # ends the sampling
param(
    [Parameter(Mandatory)][string]$Out,
    [string]$Marker = '',
    [int]$MaxSeconds = 1800,
    [int]$IntervalSeconds = 2
)
$ErrorActionPreference = 'Continue'
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
$end = (Get-Date).AddSeconds($MaxSeconds)
while ((Get-Date) -lt $end) {
    if ($Marker -and (Test-Path -LiteralPath $Marker)) { break }
    $ts = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss')
    $rows = & docker stats --no-stream --format '{{.Name}},{{.MemUsage}}' 2>$null
    foreach ($r in $rows) { if ($r) { Add-Content -LiteralPath $Out -Value "$ts,$r" -Encoding ascii } }
    Start-Sleep -Seconds $IntervalSeconds
}
