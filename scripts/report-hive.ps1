# Phase 9: the Hive evidence pack for the report screenshots. One session: demo-start with Hive (full READY), the database "report" and its
# external tables over existing scratch folders (sql/report/ddl-*.sql, partitions registered one by one, no MSCK) and the model registry
# file (put once into the new folder /spike/report/model_registry, never over an existing file), then the screenshot queries one at a time
# (sql/report/<id>.sql), each printed in table form, saved as text and compared with the committed results.
#   .\scripts\report-hive.ps1                 the whole pack, in the order of the report (the cluster is started if needed and stays up)
#   .\scripts\report-hive.ps1 -Only exp4-duplicates   repeat one query (no DDL); Hive must already be READY or is started first
#   .\scripts\report-hive.ps1 -Interactive    the owner's screenshot session: registers only what is missing, then per query clears the
#                                             screen, prints id, run_id scope and SQL, runs it, prints the table and waits for Enter
#   .\scripts\report-hive.ps1 -Interactive -From exp2-cells    continue the screenshot session at one query
# Stop the cluster afterwards with scripts\demo-stop.ps1 (this script never stops it).
# Nothing is written to /seismic, no table of the default database or of database demo is changed, no job runs: every SQL file is checked by
# scripts\report_hive_lib.py guard before it runs (only objects of database report; EXTERNAL tables with external.table.purge false; no
# DROP DATABASE, PURGE, MSCK, INSERT or LOAD). Creating the database makes one new empty folder, /spike/report/report.db, and one empty folder per
# table below it; no data is copied, apart from the 7-line registry file (docs/results/p9-model-registry.tsv).
# HiveServer2 runs close to its limit (1,506 of 1,536 MiB in 8e): one query at a time; before every statement file and every query the memory of
# HiveServer2 is read (docker stats); above -Hs2LimitMiB (1,450) the pack stops with a clear message and exit code 1 instead of sending more.
# Every wait and call has a limit (scripts\demo_bounded.ps1): demo-start 1800 s, each DDL file -DdlTimeoutSec (900), each query
# -QueryTimeoutSec (600), each docker call 30 to 120 s. Only the wait for Enter in -Interactive has no limit. Logs and outputs:
# out\report\<stamp>_* (not committed); -Interactive also writes <stamp>_interactive_log.tsv (id, start and end time with offset, seconds,
# exit, equal to the committed results) to match the screenshot files by their time.
param([string]$Only = '', [switch]$Interactive, [string]$From = '', [int]$StartTimeoutSec = 1800, [int]$DdlTimeoutSec = 900,
      [int]$QueryTimeoutSec = 600, [double]$Hs2LimitMiB = 1450)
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
. (Join-Path $PSScriptRoot 'demo_bounded.ps1')
$hive = Join-Path $PSScriptRoot 'hive.ps1'
New-Item -ItemType Directory -Force 'out\report' | Out-Null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$base = "out\report\$stamp"
$logFile = "$base`_log.txt"
$R = [ordered]@{ stamp = $stamp; only = $Only; interactive = [bool]$Interactive; ddl = @(); registry = $null; queries = @(); hs2_peak_mib = 0.0; ok = $false }

function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    if (-not $Interactive) { Write-Host $l }
    for ($i = 0; $i -lt 25; $i++) { try { Add-Content $logFile $l -Encoding utf8 -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 } }
}
function Show([string]$m) { Write-Host $m; Say $m }
function Save { [IO.File]::WriteAllText((Join-Path $root "$base`_result.json"), ($R | ConvertTo-Json -Depth 8), (New-Object Text.UTF8Encoding($false))) }
function Fail([string]$why) { Show "STOPPED: $why"; $R.failed = $why; Save; exit 1 }
function Nat([int]$sec, [string]$what, [object[]]$arguments, [string]$exe = 'docker') {
    $res = Invoke-Native -Exe $exe -Arguments $arguments -TimeoutSec $sec -What $what
    if ($res.TimedOut) { Fail "TIMEOUT after $sec s: $what" }
    return $res
}
function Hs2-MiB {
    # HiveServer2 memory as docker stats shows it (MiB); 0 when it does not run
    $res = Nat 60 'docker stats of HiveServer2' @('stats', '--no-stream', '--format', '{{.MemUsage}}', 'seismic-hiveserver2-1')
    $t = ($res.Lines -join ' ')
    if ($t -match '([\d.]+)\s*(MiB|GiB)') { $v = [double]::Parse($Matches[1], [Globalization.CultureInfo]::InvariantCulture); if ($Matches[2] -eq 'GiB') { $v *= 1024 }; return [math]::Round($v, 1) }
    return 0.0
}
function Memory-Gate([string]$before) {
    $m = Hs2-MiB
    if ($m -gt $R.hs2_peak_mib) { $R.hs2_peak_mib = $m }
    if ($m -gt $Hs2LimitMiB) { Fail ("HiveServer2 uses {0} MiB, more than {1} MiB, before {2}: nothing more is sent (stop with scripts\demo-stop.ps1)" -f $m, $Hs2LimitMiB, $before) }
    return $m
}
function Run-Hive([string]$file, [string]$fmt, [int]$sec, [string]$what) {
    $t = Get-Date
    $res = Invoke-Bounded -Command $hive -Arguments @('-File', $file, '-Format', $fmt) -TimeoutSec $sec -What $what
    if ($res.TimedOut) { $null = Invoke-Native -Exe docker -Arguments @('rm', '-f', 'seismic-hiveclient') -TimeoutSec 30; Fail "TIMEOUT after $sec s: $what" }
    return [pscustomobject]@{ Exit = $res.Exit; Lines = @($res.Lines); Seconds = [math]::Round(((Get-Date) - $t).TotalSeconds, 1); Start = $t; End = Get-Date }
}
function Run-HiveQuery([string]$sql, [int]$sec, [string]$what) {
    $res = Invoke-Bounded -Command $hive -Arguments @('-Query', $sql, '-Format', 'tsv2') -TimeoutSec $sec -What $what
    if ($res.TimedOut) { $null = Invoke-Native -Exe docker -Arguments @('rm', '-f', 'seismic-hiveclient') -TimeoutSec 30; Fail "TIMEOUT after $sec s: $what" }
    return $res
}
function Write-Utf8([string]$path, [string[]]$lines) { [IO.File]::WriteAllText((Join-Path $root $path), ($lines -join "`n"), (New-Object Text.UTF8Encoding($false))) }
function Put-Registry {
    # the registry file into its own new folder below /spike/report, only if it is not there (no -f: an existing file is never replaced)
    $dir = $plan.registry_dir
    $name = Split-Path -Leaf $plan.registry_file
    $sh = "hdfs dfs -test -e $dir/model_registry.tsv && echo REGISTRY_EXISTS || (hdfs dfs -mkdir -p $dir && hdfs dfs -Ddfs.replication=1 -put /d/$name $dir/model_registry.tsv && echo REGISTRY_PUT); hdfs dfs -ls $dir"
    $put = @('run', '--rm', '--name', 'seismic-hdfsclient', '--network', 'seismic_default', '--memory', '384m', '--memory-swap', '384m',
             '-e', 'HADOOP_CLIENT_OPTS=-Xmx128m', '-e', 'HADOOP_CONF_DIR=/c', '-e', 'HOME=/tmp', '-e', 'HADOOP_USER_NAME=spark',
             '-v', "$(Join-Path $root 'course-assets-v1/docker/conf'):/c:ro", '-v', "$(Join-Path $root (Split-Path -Parent $plan.registry_file)):/d:ro",
             '--entrypoint', 'bash', 'apache/hadoop:3.4.1', '-c', $sh)
    $res = Nat 120 'put of the model registry file' $put
    Write-Utf8 "$base`_registry_put.txt" (@($res.Lines) + @($res.Err))
    $state = $(if ($res.Lines -contains 'REGISTRY_PUT') { 'put' } elseif ($res.Lines -contains 'REGISTRY_EXISTS') { 'existed, not replaced' } else { 'failed' })
    $R.registry = [ordered]@{ dir = $dir; state = $state; exit = $res.Exit }
    Say "model registry file: $state ($dir)"
    if ($state -eq 'failed') { Fail "the registry file could not be put (exit $($res.Exit)); see $base`_registry_put.txt" }
}
function Run-Ddl {
    Put-Registry
    foreach ($f in @($plan.ddl)) {
        $m = Memory-Gate $f
        $hr = Run-Hive $f 'tsv2' $DdlTimeoutSec "DDL $f"
        Write-Utf8 "$base`_$([IO.Path]::GetFileNameWithoutExtension($f)).txt" $hr.Lines
        $R.ddl += [ordered]@{ file = $f; exit = $hr.Exit; seconds = $hr.Seconds; hs2_mib_before = $m }
        Say "DDL $f exit $($hr.Exit) ($($hr.Seconds) s, HiveServer2 $m MiB before)"
        if ($hr.Exit -ne 0) { Fail "the DDL $f failed (exit $($hr.Exit)); see $base`_$([IO.Path]::GetFileNameWithoutExtension($f)).txt" }
    }
}
function Check-Output([string]$id, [string]$out) {
    $c = Nat 60 "check $id" @('-B', 'scripts\report_hive_lib.py', 'check', '--id', $id, '--out', $out) $py
    try { return (($c.Lines -join '') | ConvertFrom-Json) } catch { return [pscustomobject]@{ ok = $false; rows = 0; problems = @("no check result: $($c.Lines -join ' ')"); screen = $null } }
}
function Sql-Text([string]$file) {
    # the statement without its comment lines, folded into lines of at most 158 characters (one screen is 160 columns)
    $words = ((Get-Content -LiteralPath $file | Where-Object { $_ -notmatch '^\s*--' }) -join ' ') -split '\s+' | Where-Object { $_ }
    $out = @(); $line = ''
    foreach ($w in $words) { if (($line.Length + $w.Length + 1) -gt 158) { $out += $line; $line = $w } elseif ($line) { $line += " $w" } else { $line = $w } }
    if ($line) { $out += $line }
    return $out
}

Say "report-hive $stamp (only: $(if ($Only) { $Only } else { 'all' }); interactive: $([bool]$Interactive); from: $From); log $logFile"
if ($Only -and $Interactive) { Fail '-Only and -Interactive do not go together (use -Interactive -From <id>)' }
if ($From -and -not $Interactive) { Fail '-From belongs to -Interactive' }
# ---- refuse while a job or demo container runs (the stack must not hold Spark and Hive at the same time)
$ps = Nat 60 'docker ps' @('ps', '--format', '{{.Names}}')
$busy = @($ps.Lines | Where-Object { $_ -match '^seismic-(uc\d|demoview|spark)' })
if ($busy.Count) { Show "REFUSED: a job container runs ($($busy -join ', ')): wait until it has ended"; exit 2 }
$foreign = @($ps.Lines | Where-Object { $_ -and $_ -notmatch '^seismic-' })
Say "foreign containers running (listed, never touched): $($foreign.Count) [$($foreign -join '; ')]"

# ---- the plan and the guard of every file
$plan = (Nat 60 'report_hive_lib plan' @('-B', 'scripts\report_hive_lib.py', 'plan') $py).Lines -join ''
try { $plan = $plan | ConvertFrom-Json } catch { Fail "no plan from scripts\report_hive_lib.py: $plan" }
$queries = @($plan.queries)
if ($Only) { $queries = @($queries | Where-Object { $_.id -eq $Only }); if (-not $queries.Count) { Fail "no screenshot query with the id $Only (see sql\report)" } }
if ($Interactive) {
    $byId = @{}; foreach ($q in $queries) { $byId[$q.id] = $q }
    $queries = @($plan.light_to_heavy | ForEach-Object { $byId[$_] })
    if ($From) {
        $at = [array]::IndexOf(@($plan.light_to_heavy), $From)
        if ($at -lt 0) { Fail "no screenshot query with the id $From (order: $(@($plan.light_to_heavy) -join ', '))" }
        $queries = @($queries[$at..($queries.Count - 1)])
    }
}
foreach ($f in @($plan.ddl) + @($queries | ForEach-Object { $_.file })) {
    $g = Nat 60 "guard $f" @('-B', 'scripts\report_hive_lib.py', 'guard', '--file', $f) $py
    if ($g.Exit -ne 0) { Fail "$f refused by the guard: $($g.Lines -join ' ')" }
}
Say "guard: $(@($plan.ddl).Count + $queries.Count) SQL file(s) allowed"

# ---- Hive READY (demo-start is safe to run twice)
$st = Nat 60 'inspect HiveServer2' @('inspect', '--format', '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}', 'seismic-hiveserver2-1')
if ((-not $Only -and -not $Interactive) -or ($st.Lines -join ' ') -notmatch 'running healthy') {
    Show 'demo-start (with Hive): this takes a few minutes'
    $t0 = Get-Date
    $ds = Invoke-Bounded -Command "$PSScriptRoot\demo-start.ps1" -Arguments @('-ResultsFile', "$base`_start_results.jsonl") -TimeoutSec $StartTimeoutSec -What 'demo-start' -Stream
    if ($ds.TimedOut) { Fail "TIMEOUT after $StartTimeoutSec s: demo-start" }
    $R.start_seconds = [math]::Round(((Get-Date) - $t0).TotalSeconds, 1)
    if ($ds.Exit -ne 0) { Fail "demo-start did not reach READY (exit $($ds.Exit))" }
    Show "READY after $($R.start_seconds) s"
}

# ---- database report: everything in the full pack; in the screenshot session only when a table is missing (every statement is IF NOT EXISTS)
if (-not $Only -and -not $Interactive) { Run-Ddl }
if ($Interactive) {
    $m = Memory-Gate 'SHOW TABLES IN report'
    $tb = Run-HiveQuery 'SHOW TABLES IN report' 120 'SHOW TABLES IN report'
    Write-Utf8 "$base`_tables.txt" $tb.Lines
    $miss = (Nat 60 'tables' @('-B', 'scripts\report_hive_lib.py', 'tables', '--out', "$base`_tables.txt") $py).Lines -join ''
    try { $miss = $miss | ConvertFrom-Json } catch { $miss = [pscustomobject]@{ all_present = $false; missing = @('unknown') } }
    if ($tb.Exit -eq 0 -and $miss.all_present) { Show 'database report: every table exists, nothing is registered' }
    else { Show "database report: missing $(@($miss.missing) -join ', '): registering (a few minutes)"; Run-Ddl }
    if ($Host.UI.RawUI.WindowSize.Width -lt 160 -or $Host.UI.RawUI.WindowSize.Height -lt 46) {
        Show ("the window is {0} x {1}; make it at least 160 columns and 46 lines (or a smaller font) before the first screenshot, then press Enter" -f `
            $Host.UI.RawUI.WindowSize.Width, $Host.UI.RawUI.WindowSize.Height)
        [void](Read-Host)
    }
    Write-Utf8 "$base`_interactive_log.tsv" @("id`tstart`tend`tseconds`texit`tequal_to_committed")
}

# ---- the screenshot queries, one at a time
$allOk = $true
$n = 0
foreach ($q in $queries) {
    $n++
    $m = Memory-Gate $q.id
    $out = "$base`_$($q.id).txt"
    if ($Interactive) {
        Clear-Host
        Write-Host ("[{0}/{1}] {2}: {3}" -f $n, $queries.Count, $q.id, $q.title)
        Write-Host ("run_id: {0}" -f $q.scope)
        foreach ($l in (Sql-Text $q.file)) { Write-Host $l -ForegroundColor DarkGray }
    } else {
        Write-Host ''
        Say "==== $($q.id): $($q.title)"
    }
    $hr = Run-Hive $q.file 'table' $QueryTimeoutSec "query $($q.id)"
    Write-Utf8 $out $hr.Lines
    foreach ($l in $hr.Lines) { Write-Host $(if ($Interactive) { $l } else { "  $l" }) }
    $cr = Check-Output $q.id $out
    $ok = ($hr.Exit -eq 0 -and $cr.ok)
    if (-not $ok) { $allOk = $false }
    $R.queries += [ordered]@{ id = $q.id; exit = $hr.Exit; seconds = $hr.Seconds; start = $hr.Start.ToString('o'); rows = $cr.rows; equal_to_committed = $cr.ok
                              problems = @($cr.problems); screen = $cr.screen; hs2_mib_before = $m; output = $out }
    Save
    if ($Interactive) {
        Add-Content -LiteralPath (Join-Path $root "$base`_interactive_log.tsv") -Encoding utf8 -Value `
            ("{0}`t{1}`t{2}`t{3}`t{4}`t{5}" -f $q.id, $hr.Start.ToString('o'), $hr.End.ToString('o'), $hr.Seconds, $hr.Exit, $cr.ok)
        $verdict = $(if ($ok) { "equal to the committed results ($($hr.Seconds) s)" } else { "CHECK: $(@($cr.problems) -join '; ') ($($hr.Seconds) s)" })
        Say "$($q.id): $verdict"
        Write-Host "$verdict | screenshot now, then press Enter" -ForegroundColor Yellow -NoNewline
        [void][Console]::ReadLine()
    } elseif ($ok) {
        Say ("READY FOR SCREENSHOT {0} ({1} s): the result above equals the committed results. Take the screenshot now; repeat it with .\scripts\report-hive.ps1 -Only {0}" -f $q.id, $hr.Seconds)
    } else {
        Say ("CHECK {0} ({1} s, exit {2}): {3}" -f $q.id, $hr.Seconds, $hr.Exit, (@($cr.problems) -join '; '))
    }
}

# ---- memory at the end: HiveServer2's cgroup (read once)
$o = foreach ($f in 'memory.peak', 'memory.events') { "== $f"; (Nat 60 "cgroup $f of HiveServer2" @('exec', 'seismic-hiveserver2-1', 'cat', "/sys/fs/cgroup/$f")).Lines }
$R.hiveserver2_cgroup = ($o -join ' ')
$R.ok = $allOk
Save
if ($Interactive) { Clear-Host }
Show ("RESULT: {0}; {1} quer(y/ies), HiveServer2 peak {2} MiB (docker stats before each step); cgroup: {3}" -f `
    $(if ($allOk) { 'OK' } else { 'CHECK' }), $queries.Count, $R.hs2_peak_mib, $R.hiveserver2_cgroup)
if ($Interactive) { Show "screenshot times: $base`_interactive_log.tsv" }
Show 'the cluster stays up: stop it now with .\scripts\demo-stop.ps1'
exit $(if ($allOk) { 0 } else { 1 })
