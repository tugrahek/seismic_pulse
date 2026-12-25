# Phase 8i: the Hive part of the demo in one command, after scripts\demo-run.ps1 has ended.
#   .\scripts\demo-hive.ps1                  the latest completed demo run (out\demo\demo_<tag>_summary.json with completed true)
#   .\scripts\demo-hive.ps1 -Tag 20261222-190500
# The sequence: refuse while a container of a demo run still runs (UC1, UC2+UC4, the Kafka follower, a demo producer) -> demo-start with Hive (full READY:
# metastore and HiveServer2 are started now, after the live jobs) -> every existing table of database demo that is about to be pointed at the run must be EXTERNAL
# and must not purge its files (DESCRIBE FORMATTED) -> sql/demo.sql, filled in for the tag and checked by the database guard of scripts/demo_lib.py (it refuses any
# statement that changes a table outside database demo), creates database demo if needed, points the five external tables at /spike/demo/<tag>/out and registers
# their partitions (MSCK REPAIR) -> the prepared queries, each printed with its SQL text: the rows per table (compared with the rows read from the output files by
# demo-run), the triggers by station and time, the candidates with their number of stations, the magnitude prediction, and the M7.1 of the finished evidence run
# p7-exp1b-0706-live on the contract tables with its catalog match. Sessions are UTC (scripts/hive.ps1). Nothing is written to /seismic and no table of the
# default database is changed. The cluster stays up; stop it with scripts\demo-stop.ps1. Logs: out\demo\demo_<tag>_hive_* (not committed).
# Every phase ends by itself (scripts\demo_bounded.ps1): demo-start 1800 s, the DDL 900 s, each Hive query 600 s, each docker or python call 30 to 120 s; a limit
# that is reached stops the script with "TIMEOUT after N s: <what>" and exit code 1.
param([string]$Tag = '', [int]$StartTimeoutSec = 1800, [int]$DdlTimeoutSec = 900, [int]$QueryTimeoutSec = 600)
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
$hive = Join-Path $PSScriptRoot 'hive.ps1'
. (Join-Path $PSScriptRoot 'demo_bounded.ps1')
if (-not $Tag) {
    $rl = Invoke-Native -Exe $py -Arguments @('-B', 'scripts\demo_lib.py', 'latest', '--dir', 'out\demo') -TimeoutSec 60
    $Tag = ($rl.Lines -join '').Trim()
    if ($rl.Exit -ne 0 -or -not $Tag) { Write-Host 'no completed demo run in out\demo: run scripts\demo-run.ps1 first, or give -Tag'; exit 2 }
}
$rn = Invoke-Native -Exe $py -Arguments @('-B', 'scripts\demo_lib.py', 'names', '--tag', $Tag) -TimeoutSec 60
$N = $null; if ($rn.Exit -eq 0) { $N = ($rn.Lines -join '') | ConvertFrom-Json }
if (-not $N) { Write-Host "not a demo tag: $Tag"; exit 2 }
$log = "$($N.log)_hive"; $events = "$log`_events.txt"
$H = [ordered]@{ tag = $Tag; run_id = $N.run_id; location = $N.out; times = [ordered]@{}; queries = @(); ok = $false }
function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l
    for ($i = 0; $i -lt 25; $i++) { try { Add-Content $events $l -Encoding ascii -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 } }
}
function Stamp([string]$key) { $H.times[$key] = (Get-Date).ToString('yyyy-MM-ddTHH:mm:ss.fff') }
function Save { [IO.File]::WriteAllText((Join-Path $root "$log`_summary.json"), ($H | ConvertTo-Json -Depth 8), (New-Object Text.UTF8Encoding($false))) }
function Fail([string]$why) {
    Say "STOPPED: $why"
    $H.failed = $why
    if ($script:sampler) { New-Item -ItemType File -Force "$log`_samples.stop" | Out-Null }
    Save
    exit 1
}
# bounded calls: a timeout ends the script (Fail, exit 1); $LASTEXITCODE carries the exit code of the call
function Nat([int]$sec, [string]$what, [object[]]$arguments, [string]$exe = 'docker') {
    $r = Invoke-Native -Exe $exe -Arguments $arguments -TimeoutSec $sec -What $what
    if ($r.TimedOut) { Fail "TIMEOUT after $sec s: $what" }
    $global:LASTEXITCODE = $r.Exit
    return $r.Lines
}
function Ps1([int]$sec, [string]$what, [string]$command, [object[]]$arguments, [switch]$Stream) {
    $r = Invoke-Bounded -Command $command -Arguments $arguments -TimeoutSec $sec -What $what -Stream:$Stream
    if ($r.TimedOut) { Fail "TIMEOUT after $sec s: $what (a seismic-hiveclient container may be left: docker rm -f seismic-hiveclient)" }
    $global:LASTEXITCODE = $r.Exit
    return $r.Lines
}
function Write-Text([string]$rel, $lines) { [IO.File]::WriteAllText((Join-Path $root $rel), (@($lines) -join "`n"), (New-Object Text.UTF8Encoding($false))) }
if (Test-Path -LiteralPath $events) { Write-Host "$events exists: the Hive part of $Tag ran before (its tables can be pointed again from a new run)"; exit 2 }
if (-not (Test-Path -LiteralPath "$($N.log)_run.json")) { Write-Host "$($N.log)_run.json is missing: demo-run of $Tag did not finish"; exit 2 }
Stamp 'command_start'
$t0 = Get-Date
Say "demo-hive ${Tag}: external tables of database demo -> $($N.out); run id $($N.run_id)"

# ---- refuse while a demo job runs
$null = Nat 120 'docker info' @('info', '--format', '{{.ServerVersion}}')
if ($LASTEXITCODE -eq 0) {
    Write-Text "$log`_ps.txt" (Nat 60 'docker ps' @('ps', '--no-trunc', '--format', '{{.Names}}|{{.Image}}|{{.Command}}'))
    $jobs = (Nat 60 'demo_lib demo-jobs' @('-B', 'scripts\demo_lib.py', 'demo-jobs', '--text', "$log`_ps.txt") $py) -join ' '
    if ($LASTEXITCODE -ne 0) { Say "REFUSED: a demo job still runs ($jobs): wait until scripts\demo-run.ps1 has ended"; $H.refused = $jobs; Save; exit 2 }
    $script:sampler = Start-Process $py -ArgumentList @('-B', 'scripts\p7c_sample.py', '--out', "$log`_samples.jsonl", '--marker', "$log`_samples.stop", '--max-seconds', '2400') -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_sampler_out.txt" -RedirectStandardError "$log`_sampler_err.txt"
}

# ---- demo-start with Hive (full READY)
Say 'demo-start (with Hive)'
$null = Ps1 $StartTimeoutSec 'demo-start with Hive (READY)' "$PSScriptRoot\demo-start.ps1" @('-ResultsFile', "$log`_start_results.jsonl") -Stream
$H.demo_start_exit = $LASTEXITCODE
Stamp 'hive_ready'
$H.start_to_ready_s = [math]::Round(((Get-Date) - $t0).TotalSeconds, 1)
if ($H.demo_start_exit -ne 0) { Fail "demo-start did not reach READY (exit $($H.demo_start_exit))" }
Say "READY after $($H.start_to_ready_s) s"
if (-not $script:sampler) {
    $script:sampler = Start-Process $py -ArgumentList @('-B', 'scripts\p7c_sample.py', '--out', "$log`_samples.jsonl", '--marker', "$log`_samples.stop", '--max-seconds', '2400') -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_sampler_out.txt" -RedirectStandardError "$log`_sampler_err.txt"
}

# ---- the SQL of the tag, checked by the guard; existing demo tables must be external and keep their files
$r = (Nat 60 'demo_lib render' @('-B', 'scripts\demo_lib.py', 'render', '--tag', $Tag, '--dir', 'out\demo') $py) -join ''
if ($LASTEXITCODE -ne 0) { Fail "sql/demo.sql refused by the database guard: $r" }
$files = ($r | ConvertFrom-Json).files
$dbs = Ps1 $QueryTimeoutSec 'SHOW DATABASES' $hive @('-Query', "SHOW DATABASES LIKE 'demo'")
if ($LASTEXITCODE -ne 0) { Fail 'SHOW DATABASES failed' }
if (@($dbs | Where-Object { $_.Trim() -eq 'demo' }).Count) {
    $shown = Ps1 $QueryTimeoutSec 'SHOW TABLES IN demo' $hive @('-Query', 'SHOW TABLES IN demo')
    if ($LASTEXITCODE -ne 0) { Fail 'SHOW TABLES IN demo failed' }
    $existing = @($shown | Select-Object -Skip 1 | ForEach-Object { $_.Trim() } | Where-Object { $_ })
    Say "database demo exists with $($existing.Count) table(s): $($existing -join ', ')"
    foreach ($t in $existing) {
        $d = Ps1 $QueryTimeoutSec "DESCRIBE FORMATTED demo.$t" $hive @('-Query', "DESCRIBE FORMATTED demo.$t")
        Write-Text "$log`_describe_$t.txt" $d
        $why = (Nat 60 'demo_lib external' @('-B', 'scripts\demo_lib.py', 'external', '--text', "$log`_describe_$t.txt") $py) -join ' '
        if ($LASTEXITCODE -ne 0) { Fail "demo.$t cannot be pointed at another run: $why (nothing was changed)" }
    }
} else { Say 'database demo does not exist yet: it is created' }
$ddl = @($files | Where-Object { $_.kind -eq 'ddl' })[0]
Say "external tables of database demo -> $($N.out) (sql/demo.sql, $([IO.Path]::GetFileName($ddl.file)))"
$o = Ps1 $DdlTimeoutSec 'the DDL of database demo' $hive @('-File', $ddl.file)
$rc = $LASTEXITCODE
Write-Text "$log`_ddl_out.txt" $o
if ($rc -ne 0) { Fail "the DDL failed (exit $rc), see $log`_ddl_out.txt" }
Stamp 'tables_ready'
Say 'tables pointed and partitions registered'

# ---- the prepared queries, each with its SQL text
$allOk = $true
foreach ($q in @($files | Where-Object { $_.kind -eq 'query' })) {
    $sql = (Get-Content -LiteralPath $q.file -Raw).Trim()
    Write-Host ''
    Say "==== $($q.title)"
    foreach ($l in $sql -split "`n") { Write-Host "  SQL> $l"; Add-Content $events "  SQL> $l" -Encoding ascii }
    $tq = Get-Date
    $fmt = if ($q.name -eq 'counts') { 'tsv2' } else { 'table' }
    $rows = Ps1 $QueryTimeoutSec "query $($q.name)" $hive @('-File', $q.file, '-Format', $fmt)
    $rc = $LASTEXITCODE
    $sec = [math]::Round(((Get-Date) - $tq).TotalSeconds, 1)
    Write-Text "$log`_q_$($q.name).txt" $rows
    foreach ($l in @($rows)) { Write-Host "  $l"; Add-Content $events "  $l" -Encoding ascii }
    $entry = [ordered]@{ name = $q.name; title = $q.title; exit = $rc; seconds = $sec; rows = @($rows).Count }
    if ($rc -ne 0) { $allOk = $false; Say "query $($q.name) failed (exit $rc)" }
    if ($q.name -eq 'counts' -and $rc -eq 0) {
        $c = (Nat 60 'demo_lib hive-counts' @('-B', 'scripts\demo_lib.py', 'hive-counts', '--text', "$log`_q_counts.txt", '--summary', "$($N.log)_run.json") $py) -join ''
        $entry.counts = $c | ConvertFrom-Json
        $eq = $LASTEXITCODE -eq 0
        if (-not $eq) { $allOk = $false }
        Say ("row counts Hive against the output files: {0} ({1})" -f $(if ($eq) { 'equal' } else { 'DIFFERENT' }), (($entry.counts.rows | ForEach-Object { "$($_.table) $($_.hive)/$($_.files)" }) -join ', '))
    }
    Say "($sec s)"
    $H.queries += $entry
}
Stamp 'queries_end'

# ---- memory: HiveServer2's cgroup (the only command run inside it) and the sampler
$o = foreach ($f in 'memory.peak', 'memory.max', 'memory.events') { "== $f"; Nat 60 "cgroup $f of HiveServer2" @('exec', 'seismic-hiveserver2-1', 'cat', "/sys/fs/cgroup/$f") }
Write-Text "$log`_cgroup_hs2.txt" $o
$H.hiveserver2_cgroup = ($o -join ' ')
New-Item -ItemType File -Force "$log`_samples.stop" | Out-Null
if ($script:sampler -and -not $script:sampler.WaitForExit(30000)) { Stop-ProcessTree $script:sampler.Id; Say 'TIMEOUT after 30 s: the sampler did not end on its marker and was ended' }
$hs2 = 0.0; $stack = 0.0
foreach ($l in @(Get-Content "$log`_samples.jsonl" -ErrorAction SilentlyContinue | Where-Object { $_ })) {
    try { $st = ($l | ConvertFrom-Json).stats } catch { continue }
    $hv = [double]$st.'seismic-hiveserver2-1'; if ($hv -gt $hs2) { $hs2 = $hv }
    $s = 0.0; foreach ($p in $st.PSObject.Properties) { if ($p.Name -like 'seismic-*') { $s += [double]$p.Value } }; if ($s -gt $stack) { $stack = $s }
}
$H.hiveserver2_peak_mib_sampler = $hs2; $H.stack_peak_mib_sampler = [math]::Round($stack)
$H.total_seconds = [math]::Round(((Get-Date) - $t0).TotalSeconds, 1)
$H.ok = $allOk
Save
Say ("RESULT: {0}; Hive READY after {1} s, total {2} s; HiveServer2 peak {3} MiB (sampler), stack {4} MiB; stop the cluster with .\scripts\demo-stop.ps1" -f $(if ($allOk) { 'OK' } else { 'CHECK' }), $H.start_to_ready_s, $H.total_seconds, $hs2, [math]::Round($stack))
exit $(if ($allOk) { 0 } else { 1 })
