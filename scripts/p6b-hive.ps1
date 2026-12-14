# The Hive part of Phase 6b: the live output of p6b.ps1 -Tag <Tag> read through Hive in a UTC session (scripts/hive.ps1, a throwaway client
# container). Scratch tables in database spike, built with LIKE the contract tables over the folders of the run, partitions registered
# with MSCK REPAIR TABLE; counts against the rows of the check file, the features map of one prediction, the order of the three wall
# clock columns. HiveServer2 and the metastore must be up and no Spark job running (the stack would not fit the memory budget).
# Nothing is written to HDFS; the only command run inside the HiveServer2 container reads its cgroup memory files. Logs: out/logs/p6b_<Tag>_hive_*.
#   .\scripts\p6b-hive.ps1 -Tag a
param([Parameter(Mandatory)][string]$Tag)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path" }
$log = "out\logs\p6b_$Tag`_hive"
$hs2 = 'seismic-hiveserver2-1'; $meta = 'seismic-metastore-1'
$out = "/spike/phase6/hour-$Tag"; $t = $Tag.ToLower(); $liveRun = "p6b-live-$Tag"
if (Test-Path -LiteralPath "$log`_events.txt") { Write-Host "$log`_* exists: use a new -Tag"; exit 2 }
function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) { Say $why; New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null; exit 1 }
function Query([string]$tag, [string]$sql) {
    $rows = & "$PSScriptRoot\hive.ps1" -Query $sql
    $rc = $LASTEXITCODE
    @("hive> $sql") + $rows | Set-Content "$log`_$tag.tsv" -Encoding ascii
    if ($rc -ne 0) { Stop-All "query $tag failed (exit $rc): $sql" }
    Say "ok: $tag"
    return $rows
}
# Raw cgroup counters of HiveServer2 (memory.peak is the high-water mark since its container started): the only thing run inside its
# container is a read of four files; no client, no sampler process.
function Cgroup([string]$container, [string]$tag) {
    $o = foreach ($f in 'memory.current', 'memory.peak', 'memory.max', 'memory.events') { "== $f"; & docker exec $container cat "/sys/fs/cgroup/$f" }
    $o | Set-Content "$log`_cgroup_$tag.txt" -Encoding ascii
}
try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Add-Type -AssemblyName System.Windows.Forms
$power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
Say "keep-awake request accepted: $kept; power line: $power"
if ($power -ne 'Online' -or -not $kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
$names = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
Say "foreign containers running: $($names.Count)"
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop" -WindowStyle Hidden | Out-Null

$tables = [ordered]@{ 'predictions' = @('predictions_avro', "$out/live/predictions_avro"); 'candidates' = @('candidates_avro', "$out/live/candidates_avro");
                      'triggers' = @('triggers_avro', "$out/live/triggers_avro"); 'transitions' = @('candidate_transitions_avro', "$out/side/candidate_transitions_avro") }
foreach ($name in $tables.Keys) {
    $table = "spike.p6b_$t`_$name"
    $null = Query "create_$name" "CREATE EXTERNAL TABLE IF NOT EXISTS $table LIKE default.$($tables[$name][0]) LOCATION '$($tables[$name][1])'"
    $null = Query "msck_$name" "MSCK REPAIR TABLE $table"
}
$null = Query 'session_zone' 'SET hive.local.time.zone'
$check = Get-Content "out\logs\p6b_$Tag`_check.json" -Raw | ConvertFrom-Json
$n = [int]$check.predictions_live.rows
$rows = Query 'count_predictions' "SELECT run_id, model_name, model_version, count(*), count(DISTINCT entity_id) FROM spike.p6b_$t`_predictions GROUP BY run_id, model_name, model_version"
$line = @($rows | Where-Object { $_ -like "$liveRun*" })
if ($line.Count -ne 1 -or $line[0].Split("`t")[3] -ne "$n" -or $line[0].Split("`t")[4] -ne "$n") { Stop-All "Hive count of predictions is not $n distinct rows of $liveRun`: $line" }
Say "Hive: $n predictions for $liveRun, $n distinct candidates, equal to the files"
$rows = Query 'order_wall' "SELECT count(*), sum(CASE WHEN third_chunk_arrival_wall_ms <= ready_wall_ms AND ready_wall_ms <= emitted_wall_ms THEN 0 ELSE 1 END), sum(CASE WHEN alerted THEN 1 ELSE 0 END) FROM spike.p6b_$t`_predictions WHERE run_id = '$liveRun'"
$null = Query 'one_row' "SELECT entity_id, features['mean_log_pd'], features['mean_tauc'], features['mean_log_dist'], prediction, alerted, event_ms, from_unixtime(event_ms DIV 1000) FROM spike.p6b_$t`_predictions WHERE run_id = '$liveRun' ORDER BY event_ms LIMIT 3"
$null = Query 'joined' "SELECT count(*) FROM spike.p6b_$t`_predictions p JOIN spike.p6b_$t`_candidates c ON p.entity_id = c.candidate_id AND c.state = 'PRELIMINARY' AND c.run_id = p.run_id WHERE p.run_id = '$liveRun'"
$null = Query 'count_candidates' "SELECT run_id, state, count(*) FROM spike.p6b_$t`_candidates GROUP BY run_id, state"
$null = Query 'count_triggers' "SELECT run_id, kind, count(*) FROM spike.p6b_$t`_triggers GROUP BY run_id, kind"
$null = Query 'count_transitions' "SELECT run_id, count(*) FROM spike.p6b_$t`_transitions GROUP BY run_id"
foreach ($c in $hs2) { Cgroup $c 'hs2' }
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
& $((Join-Path $root '.venv\Scripts\python.exe')) -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
