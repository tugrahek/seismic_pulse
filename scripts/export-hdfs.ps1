# Copies an HDFS directory to out\export\<Name>\ for the scorer and the comparisons: a throwaway client container (Hadoop image,
# 384 MiB, -Xmx128m) runs hdfs dfs -get into a bind mount of the destination; nothing is stored in the NameNode's container. The result
# is <Name>\<last part of Path>\...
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
New-Item -ItemType Directory -Force $dest | Out-Null
& docker run --rm --name seismic-hdfsclient --network seismic_default --memory 384m --memory-swap 384m -e HADOOP_CLIENT_OPTS=-Xmx128m `
    -e HADOOP_CONF_DIR=/c -e HOME=/tmp -v "$(Join-Path $root 'course-assets-v1/docker/conf'):/c:ro" -v "$($dest):/out" `
    --entrypoint bash apache/hadoop:3.4.1 -c "hdfs dfs -get $Path /out/" 2>$null
if ($LASTEXITCODE -ne 0) { [Console]::Error.WriteLine("hdfs dfs -get $Path failed; $dest is incomplete"); exit 1 }
exit 0
