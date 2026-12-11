# Registers the serving layer and queries it, several rounds in one HiveServer2 lifetime, while recording the memory of
# HiveServer2 and the metastore. NameNode, DataNode, metastore and HiveServer2 must be up; nothing is written to HDFS.
# Every query runs in a throwaway client container (scripts/hive.ps1). check_serving.py then compares the results with an
# export of /seismic. Logs: out/logs/<Name>_*.
#   .\scripts\check-serving.ps1 -Name p4c2
# Container memory is measured as "docker stats" shows it (memory.current - inactive_file), sampled five times a second
# inside the container; the client container is sampled by sample-stats.ps1, like the rest of the stack.
param([Parameter(Mandatory)][string]$Name, [int]$Rounds = 3)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
}
$log = "out\logs\$Name"
$hs2 = 'seismic-hiveserver2-1'
$meta = 'seismic-metastore-1'
New-Item -ItemType Directory -Force 'out\logs' | Out-Null
if (Test-Path -LiteralPath "$log`_events.txt") { Write-Host "$log`_* exists: use a new -Name"; exit 2 }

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
    $out = foreach ($f in 'memory.current', 'memory.peak', 'memory.max', 'memory.events', 'memory.stat') {
        "== $f"; & docker exec $container cat "/sys/fs/cgroup/$f"
    }
    $out | Set-Content "$log`_cgroup_$tag.txt" -Encoding ascii
}

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Add-Type -AssemblyName System.Windows.Forms
$power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
Say "keep-awake request accepted: $kept; power line: $power"
if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }

$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
Cgroup $hs2 'hs2_start'
Cgroup $meta 'meta_start'
foreach ($c in $hs2, $meta) {
    & docker cp 'scripts\cgroup-memory.sh' "$c`:/tmp/cgroup-memory.sh"
    & docker exec -d $c sh -c 'sh /tmp/cgroup-memory.sh > /tmp/cgroup-memory.log'
}
& docker cp 'scripts\jmx.sh' "$hs2`:/tmp/jmx.sh"
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop" -WindowStyle Hidden | Out-Null

# what is in Hive before the script has run (views of an earlier attempt may be left)
Query 'tables_before' 'SHOW TABLES'
Query 'views_before' 'SHOW VIEWS'
& "$PSScriptRoot\hive-register.ps1" | Set-Content "$log`_register.txt" -Encoding ascii
if ($LASTEXITCODE -ne 0) { Stop-All 'hive-register.ps1 failed' }
Say 'serving tables created and registered'
$views = 'triggers_pq_v', 'candidates_pq_v', 'station_health_pq_v', 'experiment_runs_by_run'
foreach ($v in $views) { Query "views_a_$v" "SHOW CREATE TABLE $v" }

$partitioned = 'triggers_avro', 'candidates_avro', 'station_health_avro', 'predictions_avro', 'region_profiles_pq',
    'candidate_transitions_avro', 'triggers_pq', 'candidates_pq', 'station_health_pq'
$counted = 'triggers_avro', 'candidates_avro', 'station_health_avro', 'candidate_transitions_avro', 'triggers_pq',
    'candidates_pq', 'station_health_pq', 'experiment_runs'
$history = "SELECT run_id, state, from_unixtime(state_event_ms DIV 1000) AS state_time_utc, catalog_event_id, catalog_version " +
           "FROM candidate_transitions_avro WHERE rule_version='v1' AND dt='2019-07-06' AND run_id='p3-live-dev-a' AND candidate_id="
$fmt = "'yyyy-MM-dd HH:mm:ss.SSS'"
# all rows of a view, per time column: TIMESTAMPs present; read back with other functions equal to the milliseconds; and
# unix_timestamp() equal to the milliseconds divided by 1000; the extremes as numbers and as text
function TsCheck([string]$view, [string[]]$columns) {
    $parts = foreach ($c in $columns) {
        $ms = "$c`_ms"; $ts = "$c`_ts"
        "count($ts), sum(CASE WHEN unix_timestamp($ts) * 1000 + CAST(date_format($ts, 'SSS') AS INT) = $ms THEN 0 ELSE 1 END), " +
        "sum(CASE WHEN unix_timestamp($ts) = $ms DIV 1000 THEN 0 ELSE 1 END), " +
        "min($ms), max($ms), date_format(min($ts), $fmt), date_format(max($ts), $fmt)"
    }
    return "SELECT run_id, count(*), $($parts -join ', ') FROM $view GROUP BY run_id"
}
$runs = "SELECT run_id, CAST(start_time AS STRING), CAST(end_time AS STRING), unix_timestamp(start_time), unix_timestamp(end_time) FROM experiment_runs"

foreach ($r in 1..$Rounds) {
    Say "round $r"
    Query "r$r`_session_zone" 'SET hive.local.time.zone'
    foreach ($t in $partitioned) { Query "r$r`_msck_$t" "MSCK REPAIR TABLE $t" }
    foreach ($t in $partitioned) { Query "r$r`_partitions_$t" "SHOW PARTITIONS $t" }
    foreach ($t in $counted) { Query "r$r`_count_$t" "SELECT run_id, count(*) FROM $t GROUP BY run_id" }
    foreach ($t in 'predictions_avro', 'region_profiles_pq') { Query "r$r`_count_$t" "SELECT count(*) FROM $t" }
    Query "r$r`_revised" "$history'000f7c910e147c86' ORDER BY state_time_utc, catalog_version"
    Query "r$r`_late" "$history'5e3d001466157a75' ORDER BY state_time_utc, catalog_version"
    Query "r$r`_contract_rows" "SELECT run_id, candidate_id, state, first_trigger_event_ms, stations, catalog_event_id, catalog_version FROM candidates_avro WHERE rule_version='v1' AND dt='2019-07-06' AND run_id='p3-live-dev-a' AND candidate_id='5e3d001466157a75'"
    Query "r$r`_ts_triggers" (TsCheck 'triggers_pq_v' 'trigger_event', 'emitted_wall')
    Query "r$r`_ts_candidates" (TsCheck 'candidates_pq_v' 'first_trigger_event')
    Query "r$r`_ts_health" (TsCheck 'station_health_pq_v' 'minute_event')
    Query "r$r`_ts_sample" "SELECT trigger_id, trigger_event_ms, date_format(trigger_event_ts, $fmt), emitted_wall_ms, date_format(emitted_wall_ts, $fmt), unix_timestamp(trigger_event_ts), trigger_event_ms DIV 1000, trigger_event_ms / 1000 FROM triggers_pq_v WHERE run_id='p3-bounded-dev-a' ORDER BY emitted_wall_ms, trigger_id LIMIT 20"
    Query "r$r`_runs_by_run" 'SELECT * FROM experiment_runs_by_run ORDER BY run_id'
    Query "r$r`_runs_time" $runs
}
# control: the same unix_timestamp() check in a session that is not UTC must fail, or the check proves nothing
Query 'control_zone' ("SET hive.local.time.zone=America/Los_Angeles; " +
    "SELECT run_id, count(*), sum(CASE WHEN unix_timestamp(trigger_event_ts) = trigger_event_ms DIV 1000 THEN 0 ELSE 1 END) FROM triggers_pq_v GROUP BY run_id")

# the script alone reproduces the views: apply it again and compare their definitions
& "$PSScriptRoot\hive-register.ps1" | Set-Content "$log`_register_again.txt" -Encoding ascii
if ($LASTEXITCODE -ne 0) { Stop-All 'second hive-register.ps1 failed' }
foreach ($v in $views) { Query "views_b_$v" "SHOW CREATE TABLE $v" }

# failures must be loud: a scratch table with an empty run folder (default validation), and a table that does not exist
$null = & "$PSScriptRoot\hive.ps1" -Query 'MSCK REPAIR TABLE spike.chunk_index_runs_avro'
Say "MSCK with default validation on spike.chunk_index_runs_avro (has an empty run folder): exit $LASTEXITCODE"
& "$PSScriptRoot\hive-register.ps1" -Tables 'no_such_table' 2>$null | Out-Null
Say "hive-register.ps1 on a table that does not exist: exit $LASTEXITCODE"

# HiveServer2 from the inside: heap, non-heap, buffers, threads, and what the process holds
foreach ($q in @(@('memory', 'java.lang:type=Memory'), @('pools', 'java.lang:type=MemoryPool,*'),
                 @('buffers', 'java.lang:type=BufferPool,*'), @('threads', 'java.lang:type=Threading'))) {
    & docker exec $hs2 bash /tmp/jmx.sh localhost $q[1] | Set-Content "$log`_jmx_$($q[0]).json" -Encoding ascii
}
& docker exec $hs2 cat /proc/1/status | Set-Content "$log`_hs2_proc_status.txt" -Encoding ascii

Cgroup $hs2 'hs2_end'
Cgroup $meta 'meta_end'
& docker cp "$hs2`:/tmp/cgroup-memory.log" "$log`_hs2_memory.log"
& docker cp "$meta`:/tmp/cgroup-memory.log" "$log`_meta_memory.log"
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
$state = foreach ($c in $hs2, $meta) { "$c " + (& docker inspect $c --format 'running={{.State.Running}} oom_killed={{.State.OOMKilled}} restarts={{.RestartCount}} limit={{.HostConfig.Memory}}') }
@("oom events: $($oom.Count)") + $state | Set-Content "$log`_oom.txt" -Encoding ascii
Say "oom events: $($oom.Count)"
& "$root\.venv\Scripts\python.exe" -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
Say "power line at the end: $([System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus)"
Say 'done'
