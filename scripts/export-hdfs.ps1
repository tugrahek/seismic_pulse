# Copies an HDFS directory to out\export\<Name>\ (through the namenode container), for the scorer and the comparisons.
#   .\scripts\export-hdfs.ps1 -Path /spike/phase2/hour -Name hour-1
param(
    [Parameter(Mandatory)][string]$Path,
    [Parameter(Mandatory)][string]$Name
)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
$dest = Join-Path $root "out\export\$Name"
if (Test-Path -LiteralPath $dest) { [Console]::Error.WriteLine("$dest exists: use a new name"); exit 2 }
New-Item -ItemType Directory -Force (Join-Path $root 'out\export') | Out-Null
$tmp = "/tmp/export-$Name"
& docker exec seismic-namenode-1 sh -c "mkdir $tmp && hdfs dfs -get $Path $tmp/"
if ($LASTEXITCODE -ne 0) { [Console]::Error.WriteLine("hdfs dfs -get $Path failed"); exit 1 }
& docker cp "seismic-namenode-1:$tmp" $dest
$rc = $LASTEXITCODE
& docker exec seismic-namenode-1 rm -rf $tmp   # the temporary copy in the container, not HDFS
exit $rc
