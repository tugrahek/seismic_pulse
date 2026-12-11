# The Hive part of Phase 4d: the output of p4-hour.ps1 read through Hive in a UTC session. Applies sql/serving.sql (hive-register.ps1),
# puts scratch tables in database spike over the folders of the run (same columns as the serving and contract tables, so the TIMESTAMP
# twins are the declared ones), registers their partitions with Hive's default validation, and queries them. Nothing is written to HDFS.
# HiveServer2 and the metastore must be up (and no Spark job: the stack would not fit the memory budget). Logs: out/logs/p4d_<Tag>_hive_*.
#   .\scripts\p4-hive.ps1 -Tag a
param([Parameter(Mandatory)][string]$Tag)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
}
$log = "out\logs\p4d_$Tag`_hive"
$hs2 = 'seismic-hiveserver2-1'; $meta = 'seismic-metastore-1'
$out = "/spike/phase4/hour-$Tag"
$t = $Tag.ToLower()
if (Test-Path -LiteralPath "$log`_events.txt") { Write-Host "$log`_* exists: use a new -Tag"; exit 2 }

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) { Say $why; New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null; exit 1 }
function Query([string]$tag, [string]$sql) {
    $rows = & "$PSScriptRoot\hive.ps1" -Query $sql
    $rc = $LASTEXITCODE
    @("hive> $sql") + $rows | Set-Content "$log`_$tag.tsv" -Encoding ascii
    if ($rc -ne 0) { Stop-All "query $tag failed (exit $rc): $sql" }
    Say "ok: $tag"
}
function Cgroup([string]$container, [string]$tag) {
    $o = foreach ($f in 'memory.current', 'memory.peak', 'memory.max', 'memory.events', 'memory.stat') { "== $f"; & docker exec $container cat "/sys/fs/cgroup/$f" }
    $o | Set-Content "$log`_cgroup_$tag.txt" -Encoding ascii
}

function Foreign([string]$tag) {
    # containers that are not part of this project (other sessions); only read, never stopped
    $names = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
    $lines = @("foreign containers running: $($names.Count)")
    if ($names.Count) { $lines += & docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' @names }
    $lines | Set-Content "$log`_foreign_$tag.txt" -Encoding ascii
    Say ($lines -join '; ')
}

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Add-Type -AssemblyName System.Windows.Forms
$power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
Say "keep-awake request accepted: $kept; power line: $power"
if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }

Foreign 'start'
& docker cp 'scripts\cgroup-memory.sh' "$hs2`:/tmp/cgroup-memory.sh"
& docker cp 'scripts\cgroup-memory.sh' "$meta`:/tmp/cgroup-memory.sh"
foreach ($c in $hs2, $meta) { & docker exec -d $c sh -c 'sh /tmp/cgroup-memory.sh > /tmp/cgroup-memory.log' }
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop" -WindowStyle Hidden | Out-Null

& "$PSScriptRoot\hive-register.ps1" | Set-Content "$log`_register.txt" -Encoding ascii
if ($LASTEXITCODE -ne 0) { Stop-All 'hive-register.ps1 failed' }
Say 'serving layer applied and registered'

# scratch tables over the run's folders: name, table to copy the columns from, folder
$scratch = [ordered]@{
    "bounded_triggers"   = @('triggers_pq', "$out/bounded/triggers_avro")
    "bounded_health"     = @('station_health_pq', "$out/bounded/station_health_avro")
    "bounded_candidates" = @('candidates_pq', "$out/bounded/candidates_avro")
    "live_triggers"      = @('triggers_avro', "$out/live/triggers_avro")
    "live_health"        = @('station_health_avro', "$out/live/station_health_avro")
    "live_candidates"    = @('candidates_avro', "$out/live/candidates_avro")
    "transitions"        = @('candidate_transitions_avro', "$out/side/candidate_transitions_avro")
    "runs"               = @('experiment_runs', "$out/bounded/experiment_runs")
    "segments"           = @('experiment_runs', "$out/side/experiment_run_segments")
}
foreach ($name in $scratch.Keys) {
    $table = "spike.p4d_$t`_$name"
    Query "create_$name" "CREATE EXTERNAL TABLE IF NOT EXISTS $table LIKE default.$($scratch[$name][0]) LOCATION '$($scratch[$name][1])'"
    if ($name -notin 'runs', 'segments') { Query "msck_$name" "MSCK REPAIR TABLE $table" }   # default validation
}
$fmt = "'yyyy-MM-dd HH:mm:ss.SSS'"
function TsCheck([string]$table, [string[]]$columns) {
    $parts = foreach ($c in $columns) {
        $ms = "$c`_ms"; $ts = "$c`_ts"
        "count($ts), sum(CASE WHEN unix_timestamp($ts) * 1000 + CAST(date_format($ts, 'SSS') AS INT) = $ms THEN 0 ELSE 1 END), " +
        "sum(CASE WHEN unix_timestamp($ts) = $ms DIV 1000 THEN 0 ELSE 1 END), min($ms), max($ms), date_format(min($ts), $fmt), date_format(max($ts), $fmt)"
    }
    return "SELECT run_id, count(*), $($parts -join ', ') FROM $table GROUP BY run_id"
}
Query 'session_zone' 'SET hive.local.time.zone'
foreach ($name in 'bounded_triggers', 'bounded_health', 'bounded_candidates', 'live_triggers', 'live_health', 'live_candidates', 'transitions') {
    Query "count_$name" "SELECT run_id, count(*) FROM spike.p4d_$t`_$name GROUP BY run_id"
}
Query 'candidates_distinct' "SELECT run_id, count(DISTINCT candidate_id) FROM spike.p4d_$t`_bounded_candidates GROUP BY run_id"
Query 'ts_triggers' (TsCheck "spike.p4d_$t`_bounded_triggers" 'trigger_event', 'emitted_wall')
Query 'ts_health' (TsCheck "spike.p4d_$t`_bounded_health" 'minute_event')
Query 'ts_candidates' (TsCheck "spike.p4d_$t`_bounded_candidates" 'first_trigger_event')
Query 'ts_sample' "SELECT trigger_id, trigger_event_ms, date_format(trigger_event_ts, $fmt), emitted_wall_ms, date_format(emitted_wall_ts, $fmt), unix_timestamp(trigger_event_ts), trigger_event_ms DIV 1000 FROM spike.p4d_$t`_bounded_triggers ORDER BY emitted_wall_ms, trigger_id LIMIT 20"
Query 'runs' "SELECT run_id, run_kind, code_commit, reorder_lateness_ms, replay_offset_ms, CAST(start_time AS STRING), CAST(end_time AS STRING), source_offsets FROM spike.p4d_$t`_runs ORDER BY run_id"
Query 'segments' "SELECT run_id, run_kind, code_commit, reorder_lateness_ms, replay_offset_ms, CAST(start_time AS STRING), CAST(end_time AS STRING) FROM spike.p4d_$t`_segments ORDER BY run_id, start_time"
Query 'control_zone' ("SET hive.local.time.zone=America/Los_Angeles; SELECT run_id, count(*), sum(CASE WHEN unix_timestamp(trigger_event_ts) = trigger_event_ms DIV 1000 THEN 0 ELSE 1 END) FROM spike.p4d_$t`_bounded_triggers GROUP BY run_id")

Foreign 'end'
Cgroup $hs2 'hs2_end'; Cgroup $meta 'meta_end'
& docker cp "$hs2`:/tmp/cgroup-memory.log" "$log`_hs2_memory.log"
& docker cp "$meta`:/tmp/cgroup-memory.log" "$log`_meta_memory.log"
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
& "$root\.venv\Scripts\python.exe" -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
Say 'done'
