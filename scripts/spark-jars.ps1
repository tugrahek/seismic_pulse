# Puts the jars that the Spark 4.0.2 distribution does not ship (Kafka source and sink, Avro data source) into cache\jars,
# where docker/spark/Dockerfile copies them from. It resolves docker/spark/pom.xml with Maven into cache\jars-all (local
# Maven repository cache\m2), then copies exactly the files listed in docker/spark/jars.lock and checks their size and
# SHA-256. The other jars that Maven resolves are already part of Spark and are not copied.
# Needs Maven 3.9 and a JDK on PATH. Run from any folder:
#   .\scripts\spark-jars.ps1
# Exit code 0 when all locked jars are in cache\jars with the locked hash, 1 otherwise.
param([string]$Maven = 'mvn')
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$pom = Join-Path $root 'docker\spark\pom.xml'
$lock = Join-Path $root 'docker\spark\jars.lock'
$all = Join-Path $root 'cache\jars-all'
$repo = Join-Path $root 'cache\m2'
$dest = Join-Path $root 'cache\jars'

if (-not (Get-Command $Maven -ErrorAction SilentlyContinue)) { Write-Host "FAIL  Maven not found ('$Maven'): install Maven 3.9 and a JDK, or pass -Maven <path to mvn.cmd>"; exit 1 }

# Each -D argument is quoted: unquoted, PowerShell splits -Dmaven.repo.local=... at the dot.
& $Maven -B -ntp -q -f $pom dependency:copy-dependencies '-DincludeScope=runtime' "-DoutputDirectory=$all" "-Dmaven.repo.local=$repo"
if ($LASTEXITCODE -ne 0) { Write-Host "FAIL  Maven exit $LASTEXITCODE"; exit 1 }

New-Item -ItemType Directory -Force $dest | Out-Null
$bad = 0; $n = 0
foreach ($line in Get-Content $lock) {
    if ($line -notmatch '^([0-9a-f]{64})\s+(\d+)\s+(\S+)$') { continue }
    $sha = $Matches[1]; $size = [int64]$Matches[2]; $name = $Matches[3]; $n++
    $src = Join-Path $all $name
    if (-not (Test-Path $src)) { Write-Host "FAIL  $name not resolved by Maven"; $bad++; continue }
    Copy-Item -Force $src (Join-Path $dest $name)
    $got = Get-Item (Join-Path $dest $name)
    $h = (Get-FileHash $got.FullName -Algorithm SHA256).Hash.ToLower()
    if ($h -ne $sha -or $got.Length -ne $size) { Write-Host "FAIL  $name (sha256 $h, $($got.Length) bytes; locked $sha, $size bytes)"; $bad++ }
    else { Write-Host "ok    $name" }
}
if ($n -eq 0) { Write-Host 'FAIL  no jar listed in docker/spark/jars.lock'; exit 1 }
Write-Host ("jars: {0}  failed: {1}  dest: {2}" -f $n, $bad, $dest)
if ($bad -gt 0) { exit 1 }
exit 0
