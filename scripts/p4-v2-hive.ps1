# Phase 4f, Hive part (scratch database spike only; nothing below /seismic, no contract table is altered):
#  1. v1 against v2: scratch tables over the v1 live run of Phase 4d (spike.p4d_a_live_*) and over the v2 run of p4-v2.ps1
#     (spike.p4f_<Tag>_v2_*), counts side by side;
#  2. the view spike.triggers_current: v1, switched to v2, switched back, counts after each step;
#  3. schema evolution: synthetic Avro files (scripts/p4_evo.py) with the contract schema of predictions_avro and with one more field
#     are put into /spike/phase4/evo/predictions_evo (HDFS client container), and the scratch table spike.predictions_evo reads them,
#     first with plain DDL columns, then with the new schema as avro.schema.literal.
# HiveServer2, the metastore, namenode and datanode must be up (no Spark job). Logs: out/logs/p4f_<Tag>_hive_*. A repetition needs a new -Tag.
#   .\scripts\p4-v2-hive.ps1 -Tag a
param([Parameter(Mandatory)][string]$Tag, [string]$SourceTag = 'a')
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
}
$log = "out\logs\p4f_$Tag`_hive"
$hs2 = 'seismic-hiveserver2-1'; $meta = 'seismic-metastore-1'; $nn = 'seismic-namenode-1'
$t = $Tag.ToLower(); $s = $SourceTag.ToLower()
$v2 = "/spike/phase4/hour-f-$Tag/live"
$evo = '/spike/phase4/evo/predictions_evo'
$py = Join-Path $root '.venv\Scripts\python.exe'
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
function Query-File([string]$tag, [string]$file) {
    $rows = & "$PSScriptRoot\hive.ps1" -File $file
    $rc = $LASTEXITCODE
    @("hive> -f $file") + (Get-Content $file) + $rows | Set-Content "$log`_$tag.tsv" -Encoding ascii
    if ($rc -ne 0) { Stop-All "script $tag failed (exit $rc): $file" }
    Say "ok: $tag"
}
function Cgroup([string]$container, [string]$tag) {
    $o = foreach ($f in 'memory.current', 'memory.peak', 'memory.max', 'memory.events', 'memory.stat') { "== $f"; & docker exec $container cat "/sys/fs/cgroup/$f" }
    $o | Set-Content "$log`_cgroup_$tag.txt" -Encoding ascii
}
function Foreign([string]$tag) {
    $names = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
    $lines = @("foreign containers running: $($names.Count)")
    if ($names.Count) { $lines += & docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' @names }
    $lines | Set-Content "$log`_foreign_$tag.txt" -Encoding ascii
    Say ($lines -join '; ')
}
function NameNode-Sample([string]$label) {
    "#### $label $((Get-Date).ToUniversalTime().ToString('HH:mm:ss'))Z" | Add-Content "$log`_namenode_jmx.txt" -Encoding ascii
    & docker exec $nn sh /tmp/namenode-mem.sh | Add-Content "$log`_namenode_jmx.txt" -Encoding ascii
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
& docker cp 'scripts\cgroup-memory.sh' "$nn`:/tmp/cgroup-memory.sh"
& docker cp 'scripts\namenode-mem.sh' "$nn`:/tmp/namenode-mem.sh"
& docker exec $nn sh -c 'rm -f /tmp/nn_cg.txt'
foreach ($c in $hs2, $meta) { & docker exec -d $c sh -c 'sh /tmp/cgroup-memory.sh > /tmp/cgroup-memory.log' }
& docker exec -d $nn sh -c 'sh /tmp/cgroup-memory.sh > /tmp/nn_cg.txt'
Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop" -WindowStyle Hidden | Out-Null
NameNode-Sample 'start'

# ------------------------------------------------------------ 1. v1 against v2
Query 'create_v2_triggers' "CREATE EXTERNAL TABLE IF NOT EXISTS spike.p4f_$t`_v2_triggers LIKE default.triggers_avro LOCATION '$v2/triggers_avro'"
Query 'create_v2_health' "CREATE EXTERNAL TABLE IF NOT EXISTS spike.p4f_$t`_v2_health LIKE default.station_health_avro LOCATION '$v2/station_health_avro'"
Query 'msck_v2_triggers' "MSCK REPAIR TABLE spike.p4f_$t`_v2_triggers"
Query 'msck_v2_health' "MSCK REPAIR TABLE spike.p4f_$t`_v2_health"
$v1T = "spike.p4d_$s`_live_triggers"; $v2T = "spike.p4f_$t`_v2_triggers"
$v1H = "spike.p4d_$s`_live_health"; $v2H = "spike.p4f_$t`_v2_health"
function Side([string]$what, [string]$a, [string]$b) {
    return "SELECT '$what' AS tbl, 'v1' AS side, run_id, count(*) AS n, count(DISTINCT seed_id) AS stations FROM $a GROUP BY run_id " +
           "UNION ALL SELECT '$what', 'v2', run_id, count(*), count(DISTINCT seed_id) FROM $b GROUP BY run_id ORDER BY 1, 2"
}
Query 'side_by_side_triggers' (Side 'triggers' $v1T $v2T)
Query 'side_by_side_health' (Side 'health' $v1H $v2H)
$kinds = "SELECT 'v1' AS side, rule_version, kind, count(*) AS n, round(min(peak_ratio), 3) AS min_ratio, round(max(peak_ratio), 3) AS max_ratio FROM $v1T GROUP BY rule_version, kind " +
         "UNION ALL SELECT 'v2', rule_version, kind, count(*), round(min(peak_ratio), 3), round(max(peak_ratio), 3) FROM $v2T GROUP BY rule_version, kind ORDER BY 1, 3"
Query 'side_by_side_kinds' $kinds
# the same trigger of v1 is also in v2? (on the key seed_id + trigger_event_ms + kind): how many v1 rows have no v2 row, how many v2 rows are new
$cmp = "SELECT count(*) AS v1_rows, sum(CASE WHEN b.seed_id IS NULL THEN 1 ELSE 0 END) AS v1_without_v2, " +
       "(SELECT count(*) FROM $v2T) - sum(CASE WHEN b.seed_id IS NULL THEN 0 ELSE 1 END) AS v2_only " +
       "FROM $v1T a LEFT JOIN $v2T b ON a.seed_id = b.seed_id AND a.kind = b.kind AND a.trigger_event_ms = b.trigger_event_ms"
Query 'v1_in_v2' $cmp

# ------------------------------------------------------------ 2. the view that is switched
$cnt = "SELECT rule_version, run_id, kind, count(*) AS n FROM spike.triggers_current GROUP BY rule_version, run_id, kind ORDER BY 1, 3"
Query 'view_drop' 'DROP VIEW IF EXISTS spike.triggers_current'
Query 'view_create_v1' "CREATE VIEW spike.triggers_current AS SELECT * FROM $v1T"
Query 'view_count_v1' $cnt
Query 'view_total_v1' 'SELECT count(*) AS n FROM spike.triggers_current'
Query 'view_switch_v2' "ALTER VIEW spike.triggers_current AS SELECT * FROM $v2T"
Query 'view_count_v2' $cnt
Query 'view_total_v2' 'SELECT count(*) AS n FROM spike.triggers_current'
Query 'view_switch_back_v1' "ALTER VIEW spike.triggers_current AS SELECT * FROM $v1T"
Query 'view_count_back_v1' $cnt
Query 'view_total_back_v1' 'SELECT count(*) AS n FROM spike.triggers_current'

# ------------------------------------------------------------ 3. schema evolution
Remove-Item -Recurse -Force 'out\p4f_evo' -ErrorAction SilentlyContinue
& $py -B scripts\p4_evo.py --out out\p4f_evo | Set-Content "$log`_evo_expected.json" -Encoding ascii
if ($LASTEXITCODE -ne 0) { Stop-All 'p4_evo.py failed' }
Say ("synthetic files: " + (Get-Content "$log`_evo_expected.json"))
& "$PSScriptRoot\hdfs-client.ps1" -Script hdfs-exists.sh -Path $evo | Out-Null
if ($LASTEXITCODE -eq 0) { Stop-All "$evo exists" }
$run = @('run', '--rm', '--name', 'seismic-hdfsclient', '--network', 'seismic_default', '--memory', '384m', '--memory-swap', '384m',
         '-e', 'HADOOP_CLIENT_OPTS=-Xmx128m', '-e', 'HADOOP_CONF_DIR=/c', '-e', 'HOME=/tmp', '-e', 'HADOOP_USER_NAME=root',
         '-v', "$(Join-Path $root 'course-assets-v1/docker/conf'):/c:ro", '-v', "$(Join-Path $root 'out\p4f_evo\files'):/evo:ro",
         '--entrypoint', 'bash', 'apache/hadoop:3.4.1', '-c', "hdfs dfs -mkdir -p $evo && hdfs dfs -Ddfs.replication=1 -put /evo/* $evo/ && hdfs dfs -ls -R $evo")
& docker @run 2>$null | Set-Content "$log`_evo_put.txt" -Encoding ascii
if ($LASTEXITCODE -ne 0) { Stop-All 'put of the synthetic files failed' }
Say 'synthetic files are in HDFS'
& "$PSScriptRoot\hdfs-client.ps1" -Script list-hdfs.sh -Path $evo -Out "$log`_evo_listing.txt"

$e = 'spike.predictions_evo'
Query 'evo_drop' "DROP TABLE IF EXISTS $e"
Query 'evo_create' "CREATE EXTERNAL TABLE $e LIKE default.predictions_avro LOCATION '$evo'"
Query 'evo_add_column' "ALTER TABLE $e ADD COLUMNS (calibration STRING)"
Query 'evo_msck' "MSCK REPAIR TABLE $e"
Query 'evo_partitions' "SHOW PARTITIONS $e"
$evoRows = "SELECT run_id, model_version, dt, count(*) AS n, sum(CASE WHEN calibration IS NULL THEN 1 ELSE 0 END) AS calibration_null, " +
           "sum(CASE WHEN calibration IS NOT NULL THEN 1 ELSE 0 END) AS calibration_set, min(calibration) AS min_cal, max(calibration) AS max_cal " +
           "FROM $e GROUP BY run_id, model_version, dt ORDER BY run_id, model_version, dt"
Query 'evo_plain_ddl_total' "SELECT count(*) AS n FROM $e"
Query 'evo_plain_ddl_rows' $evoRows
Query-File 'evo_set_literal' 'out\p4f_evo\set_literal.hql'
Query 'evo_literal_total' "SELECT count(*) AS n FROM $e"
Query 'evo_literal_rows' $evoRows
Query 'evo_literal_sample' "SELECT run_id, entity_id, model_version, dt, calibration FROM $e ORDER BY run_id, dt, entity_id LIMIT 12"

NameNode-Sample 'end'
Foreign 'end'
Cgroup $hs2 'hs2_end'; Cgroup $meta 'meta_end'
& docker cp "$hs2`:/tmp/cgroup-memory.log" "$log`_hs2_memory.log"
& docker cp "$meta`:/tmp/cgroup-memory.log" "$log`_meta_memory.log"
& docker exec $nn sh -c 'pkill -f cgroup-memory.sh; true'
& docker cp "$nn`:/tmp/nn_cg.txt" "$log`_namenode_cgroup.txt"
& docker exec $nn cat /sys/fs/cgroup/memory.events | Set-Content "$log`_namenode_memory_events.txt" -Encoding ascii
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
& $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
Say 'done'
