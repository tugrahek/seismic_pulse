# Runs HiveQL through beeline in a throwaway client container: the Hive image on the compose network, 512 MiB of memory,
# -Xmx256m, removed when the query ends (no volume; the memory counts against the client, not against HiveServer2).
#   .\scripts\hive.ps1 -Query 'SHOW TABLES IN spike'
#   .\scripts\hive.ps1 -File sql\phase1_spike.sql
# Output is tab-separated with a header row; progress noise goes to stderr and is dropped. When the client fails, one line on stderr
# names the exit code (the query failed or HiveServer2 is not reachable). Every session runs in UTC
# (hive.local.time.zone), so unix_timestamp() of a TIMESTAMP does not depend on where HiveServer2 runs.
# Queries run one at a time (the container has a fixed name, which sample-stats.ps1 then shows as one line); after an
# interrupted run, remove a leftover with 'docker rm -f seismic-hiveclient'.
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
$network = 'seismic_default'   # compose project "seismic" (scripts/compose.ps1)
$image = 'apache/hive:4.0.1'
$run = @('run', '--rm', '--name', 'seismic-hiveclient', '--network', $network, '--memory', '512m', '--memory-swap', '512m',
         '-e', 'HADOOP_CLIENT_OPTS=-Xmx256m', '-e', 'HOME=/tmp', '--entrypoint', 'beeline')
$beeline = @('-u', 'jdbc:hive2://hiveserver2:10000/default?hive.local.time.zone=UTC', '-n', 'hive', '--silent=true',
             "--outputformat=$Format")
if ($File) {
    # the file is mounted read-only; a PowerShell pipe would prepend a BOM that beeline rejects
    $full = Join-Path $root $File
    $folder = Split-Path -Parent $full
    $name = Split-Path -Leaf $full
    & docker @run -v "$($folder):/in:ro" $image @beeline -f "/in/$name" 2>$null
} elseif ($Query) {
    & docker @run $image @beeline -e $Query 2>$null
} else {
    [Console]::Error.WriteLine('usage: hive.ps1 -Query <sql> | -File <path>'); exit 2
}
$rc = $LASTEXITCODE
# beeline's own messages are dropped above; on a failure one line says so (stderr only: stdout and the exit code stay as they are). 8j drill 2:
# with HiveServer2 down the query printed nothing at all
if ($rc -ne 0) { [Console]::Error.WriteLine("hive.ps1: the Hive client ended with exit code $rc - the query failed or HiveServer2 is not reachable; check it with scripts\demo-start.ps1") }
exit $rc
