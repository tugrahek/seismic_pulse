# Phase 8g: one command from a cold machine to a ready demo cluster. Only 'compose start' of EXISTING containers (never up, never down, never a new container), checks
# before and after, and a readiness summary. Safe to run twice (a running, healthy service is left as it is).
#   .\scripts\demo-start.ps1                 the five services (NameNode, DataNode, Kafka, metastore, HiveServer2)
#   .\scripts\demo-start.ps1 -NoHive         without metastore and HiveServer2 (no Hive checks)
# The checks, in this order (one line each in the summary, OK or FAIL and the seconds; the first failure stops the script, nothing later is started):
#   power       mains power (the demo must not run on battery: Windows would suspend the containers)
#   keepawake   this script asks Windows to stay awake while it runs (SetThreadExecutionState)
#   space       C: at least 4 GB free (-MinFreeCGB) and D: at least 10 GB (-MinFreeDGB)
#   docker      the engine answers; if Docker Desktop is not running it is started and awaited (-DockerTimeoutSec, 300)
#   images      seismic-spark:4.0.2 and seismic-replay:1 are present (nothing is built or pulled)
#   rules       conf/rules.v1.json has the accepted SHA-256 (scripts/p8g_ready.py RULES_SHA256)
#   jobs        no job container (UC1/UC2/UC4/UC3/finalize, any seismic-* container that is not one of the five services) is running
#   services    NameNode, then DataNode, then Kafka: compose start and wait until healthy (-CoreHealthSec, 300 per service)
#   hive        metastore, then HiveServer2: compose start and wait until healthy (-HiveHealthSec, 600 per service)
#   hdfs        safe mode OFF and Missing blocks 0 (hdfs dfsadmin in a throwaway client container, retried until -HdfsSec, 180)
#   seismic     /seismic can be listed
#   kafka       the topic list can be read
#   tables      SHOW TABLES has the 9 tables of the serving layer (retried until -HiveQuerySec, 180)
#   runs        experiment_runs has one row for each of the two evidence run ids p8-0717-live and p8-0717-bounded
# Exit code 0 only for READY. The log and the results are written below out\demo (not committed); the pure logic is scripts/p8g_ready.py (tests/test_p8g.py).
# HDFS only through scripts/hdfs-client.ps1 and Hive only through scripts/hive.ps1 (throwaway client containers), as in every other script of the project.
param([switch]$NoHive, [int]$DockerTimeoutSec = 300, [int]$CoreHealthSec = 300, [int]$HiveHealthSec = 600, [int]$HdfsSec = 180, [int]$HiveQuerySec = 180,
      [double]$MinFreeCGB = 4, [double]$MinFreeDGB = 10, [string]$ResultsFile = '')
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
[Environment]::CurrentDirectory = $root   # Set-Location does not move the .NET process folder; relative [IO.File] paths
                                          # (Read-OomScan, ReadLines) resolve against it (rehearsal 2026-12-25, try 1)
$py = Join-Path $root '.venv\Scripts\python.exe'
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\demo' | Out-Null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$logFile = "out\demo\start_$stamp`_log.txt"
if (-not $ResultsFile) { $ResultsFile = "out\demo\start_$stamp`_results.jsonl" }
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$hiveq = Join-Path $PSScriptRoot 'hive.ps1'
$core = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$hiveSvc = 'seismic-metastore-1', 'seismic-hiveserver2-1'
$script:required = if ($NoHive) { 'power,keepawake,space,docker,images,rules,jobs,services,hdfs,seismic,kafka' } else { 'power,keepawake,space,docker,images,rules,jobs,services,hive,hdfs,seismic,kafka,tables,runs' }
$script:t0 = Get-Date

function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l
    for ($i = 0; $i -lt 25; $i++) { try { Add-Content $logFile $l -Encoding ascii -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 } }
}
function Save([string]$name, $text) {      # raw text for scripts\p8g_ready.py (UTF-8 without BOM)
    $p = Join-Path $root "out\demo\start_$stamp`_$name.txt"
    [IO.File]::WriteAllText($p, (@($text) -join "`n"), (New-Object Text.UTF8Encoding($false)))
    return $p
}
function Judge([string]$name, [string[]]$more, [datetime]$since) {
    $line = (& $py -B scripts\p8g_ready.py check $name @more) -join ''
    try { $r = $line | ConvertFrom-Json } catch { $r = [pscustomobject]@{ name = $name; ok = $false; detail = "the check program gave no answer: $line"; hint = 'run the script again' } }
    return $r
}
function Record($r, [datetime]$since) {
    $sec = [math]::Round(((Get-Date) - $since).TotalSeconds, 1)
    $o = [ordered]@{ name = $r.name; ok = [bool]$r.ok; detail = [string]$r.detail; hint = [string]$r.hint; seconds = $sec }
    for ($i = 0; $i -lt 25; $i++) { try { Add-Content $ResultsFile (($o | ConvertTo-Json -Compress)) -Encoding ascii -ErrorAction Stop; break } catch { Start-Sleep -Milliseconds 200 } }
    Say ("{0} {1} ({2} s): {3}" -f $(if ($r.ok) { 'OK  ' } else { 'FAIL' }), $r.name, $sec.ToString('0.0', [Globalization.CultureInfo]::InvariantCulture), $r.detail)
    if (-not $r.ok) { Finish }
}
function Finish {
    Say '---- readiness summary'
    $text = & $py -B scripts\p8g_ready.py summary --file $ResultsFile --required $script:required
    $rc = $LASTEXITCODE
    foreach ($l in @($text)) { Say $l }
    Say ("total {0} s; log {1}; results {2}" -f ([math]::Round(((Get-Date) - $script:t0).TotalSeconds, 1)).ToString('0.0', [Globalization.CultureInfo]::InvariantCulture), $logFile, $ResultsFile)
    exit $rc
}
function Health([string[]]$names) {
    $h = @()
    foreach ($n in $names) {
        $s = (& docker inspect $n --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' 2>$null)
        if (-not $s) { $s = 'missing' }
        $h += "${n}:$s"
    }
    return $h
}
# start ONE existing container with compose start, then wait until it is healthy; returns $true or $false
function Start-One([string]$service, [string]$container, [int]$timeoutSec) {
    $t = Get-Date
    & "$PSScriptRoot\compose.ps1" start $service *> $null
    $rc = $LASTEXITCODE
    while (((Get-Date) - $t).TotalSeconds -lt $timeoutSec) {
        if ((Health @($container)) -eq "${container}:healthy") { Say ("{0} healthy after {1} s" -f $container, [math]::Round(((Get-Date) - $t).TotalSeconds)); return $true }
        if ($rc -ne 0 -and ((Health @($container)) -like '*:missing')) { break }
        Start-Sleep -Seconds 2
    }
    Say ("{0} not healthy: {1} (compose start exit {2}, limit {3} s)" -f $container, ((Health @($container)) -join ' '), $rc, $timeoutSec)
    return $false
}

Say "demo-start: $(if ($NoHive) { 'without Hive (-NoHive)' } else { 'with Hive' }); log $logFile"

# ---- power, keep-awake, space
$t = Get-Date
. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
$line = Get-PowerLine
Record (Judge 'power' @('--text', (Save 'power' $line)) $t) $t
$t = Get-Date
try {
    if (-not ('Native.Power' -as [type])) { Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);' }
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Record (Judge 'keepawake' @('--arg', "flag=$kept") $t) $t
$t = Get-Date
$c = [math]::Round((Get-PSDrive C).Free / 1GB, 2); $d = [math]::Round((Get-PSDrive D).Free / 1GB, 2)
Record (Judge 'space' @('--arg', "c=$c", '--arg', "d=$d", '--arg', "minc=$MinFreeCGB", '--arg', "mind=$MinFreeDGB") $t) $t

# ---- Docker: reachable, else start Docker Desktop and wait
$t = Get-Date
& docker info *> $null
$rc = $LASTEXITCODE
if ($rc -ne 0) {
    $exe = "$env:LOCALAPPDATA\Programs\DockerDesktop\Docker Desktop.exe"
    if (-not (Get-Process -Name 'Docker Desktop' -ErrorAction SilentlyContinue)) {
        if (Test-Path -LiteralPath $exe) { Start-Process -FilePath $exe; Say 'the engine does not answer: Docker Desktop started' } else { Say "Docker Desktop is not installed at $exe" }
    } else { Say 'Docker Desktop is running but its engine does not answer yet' }
    while (((Get-Date) - $t).TotalSeconds -lt $DockerTimeoutSec) {
        Start-Sleep -Seconds 5
        & docker info *> $null
        $rc = $LASTEXITCODE
        if ($rc -eq 0) { break }
    }
}
$ver = if ($rc -eq 0) { (& docker version --format '{{.Server.Version}}' 2>$null) -join '' } else { '' }
$r = Judge 'docker' @('--arg', "rc=$rc", '--arg', "version=Docker Engine $ver") $t
if ($rc -ne 0) { $r.detail += " after $DockerTimeoutSec s"; $r.hint = 'start Docker Desktop by hand, wait until its engine is running, and run again' }
Record $r $t

# ---- images, rules hash, old job containers
$t = Get-Date
$a = @()
foreach ($img in 'seismic-spark:4.0.2', 'seismic-replay:1') { & docker image inspect $img *> $null; $a += '--arg', ("{0}={1}" -f $img, $(if ($LASTEXITCODE -eq 0) { '1' } else { '0' })) }
Record (Judge 'images' $a $t) $t
$t = Get-Date
$h = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower()
Record (Judge 'rules' @('--arg', "hash=$h") $t) $t
$t = Get-Date
$names = (& docker ps --format '{{.Names}}') -join "`n"
Record (Judge 'jobs' @('--text', (Save 'jobs' $names)) $t) $t
$foreign = @((& docker ps --format '{{.Names}}') | Where-Object { $_ -and $_ -notmatch '^seismic-' })
Say "foreign containers running (listed, never touched): $($foreign.Count) [$($foreign -join '; ')]"

# ---- the services, in order: NameNode, DataNode, Kafka; then metastore and HiveServer2
$t = Get-Date
$okCore = $true
foreach ($p in @(@('namenode', 'seismic-namenode-1'), @('datanode', 'seismic-datanode-1'), @('kafka', 'seismic-kafka-1'))) {
    if (-not (Start-One $p[0] $p[1] $CoreHealthSec)) { $okCore = $false; break }
}
$st = (Health $core) -join ' '
$r = Judge 'services' @('--text', (Save 'core' $st), '--arg', ('wanted=' + ($core -join ','))) $t
if (-not $okCore -and $r.ok) { $r.ok = $false; $r.detail = 'a start step failed'; $r.hint = 'see docker logs for the container named above' }
Record $r $t
if (-not $NoHive) {
    $t = Get-Date
    $okHive = $true
    foreach ($p in @(@('metastore', 'seismic-metastore-1'), @('hiveserver2', 'seismic-hiveserver2-1'))) {
        if (-not (Start-One $p[0] $p[1] $HiveHealthSec)) { $okHive = $false; break }
    }
    $r = Judge 'hive' @('--text', (Save 'hive' ((Health $hiveSvc) -join ' ')), '--arg', ('wanted=' + ($hiveSvc -join ','))) $t
    if (-not $okHive -and $r.ok) { $r.ok = $false; $r.detail = 'a start step failed' }
    Record $r $t
}

# ---- HDFS: safe mode OFF and 0 missing blocks (retried while the NameNode leaves safe mode), /seismic, Kafka
$t = Get-Date
$r = $null
while ($true) {
    $o = & $hdfs -Command 'hdfs dfsadmin -safemode get; hdfs dfsadmin -report | grep -i missing'
    $f = Save 'hdfs' $o
    $r = Judge 'hdfs' @('--text', $f, '--text2', $f) $t
    if ($r.ok -or ((Get-Date) - $t).TotalSeconds -gt $HdfsSec) { break }
    Say "HDFS not ready yet ($($r.detail)); trying again in 10 s"
    Start-Sleep -Seconds 10
}
if (-not $r.ok) { $r.detail += " (timeout $HdfsSec s)" }
Record $r $t
$t = Get-Date
$o = & $hdfs -Command 'hdfs dfs -ls /seismic'
$rc = $LASTEXITCODE
Record (Judge 'seismic' @('--text', (Save 'seismic' $o), '--arg', "rc=$rc") $t) $t
$t = Get-Date
$o = & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
$rc = $LASTEXITCODE
Record (Judge 'kafka' @('--text', (Save 'kafka' $o), '--arg', "rc=$rc") $t) $t

# ---- Hive: the tables and one small query (a throwaway client container, one query at a time)
if (-not $NoHive) {
    $t = Get-Date
    $r = $null
    while ($true) {
        $o = & $hiveq -Query 'SHOW TABLES'
        $rc = $LASTEXITCODE
        $r = Judge 'tables' @('--text', (Save 'tables' $o)) $t
        if (($rc -eq 0 -and $r.ok) -or ((Get-Date) - $t).TotalSeconds -gt $HiveQuerySec) { break }
        Say "Hive did not answer the table list yet (exit $rc); trying again in 10 s"
        & docker rm -f seismic-hiveclient *> $null
        Start-Sleep -Seconds 10
    }
    if (-not $r.ok) { $r.detail += " (timeout $HiveQuerySec s)" }
    Record $r $t
    $t = Get-Date
    $q = "SELECT run_id, count(*) AS n FROM experiment_runs WHERE run_id IN ('p8-0717-live', 'p8-0717-bounded') GROUP BY run_id ORDER BY run_id"
    $o = & $hiveq -Query $q
    Record (Judge 'runs' @('--text', (Save 'runs' $o)) $t) $t
}
Finish
