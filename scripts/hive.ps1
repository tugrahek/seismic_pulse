# Runs HiveQL through beeline inside the HiveServer2 container.
#   .\scripts\hive.ps1 -Query 'SHOW TABLES IN spike'
#   .\scripts\hive.ps1 -File sql\phase1_spike.sql
# Output is tab-separated with a header row; progress noise goes to stderr and is dropped.
param(
    [string]$Query,
    [string]$File,
    [string]$Format = 'tsv2'
)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
$beeline = @('exec', 'seismic-hiveserver2-1', 'beeline', '-u', 'jdbc:hive2://localhost:10000', '-n', 'hive', '--silent=true', "--outputformat=$Format")
if ($File) {
    # A PowerShell pipe would prepend a BOM that beeline rejects, so the file is copied into the container instead.
    $name = '/tmp/' + [IO.Path]::GetFileName($File)
    & docker cp (Join-Path $root $File) ('seismic-hiveserver2-1:' + $name) 2>$null
    & docker @beeline -f $name 2>$null
} elseif ($Query) {
    & docker @beeline -e $Query 2>$null
} else {
    [Console]::Error.WriteLine('usage: hive.ps1 -Query <sql> | -File <path>'); exit 2
}
exit $LASTEXITCODE
