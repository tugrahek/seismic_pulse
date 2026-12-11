# Phase 4g: the full Dev day into the contract tables under /seismic (append only), through the Phase 4 code. One tag, two run ids:
#   p4-live-dev-<Tag>     live: UC1 (publishing its triggers) and UC2 side by side over p2.dev.waveform.chunks and p3.catalog.feed
#   p4-bounded-dev-<Tag>  bounded: UC1, then UC2, over the same topics
# then finalize_run for each (one experiment_runs row per run), the HDFS listing before and after, an export of /seismic, the serving
# layer in Hive (hive-register.ps1, counts, partitions, TIMESTAMP checks in a UTC session), and on the host the checks of the day
# (check_uc2_day.py), the live against bounded reconciliation, the TIMESTAMP twins and the course scorer for both runs.
# The tree must be clean and unchanged from the first Spark job to the last (each run records its commit; "-dirty" fails the run).
# Checkpoints and staging go to /spike/phase4; the derived trigger topics are p3.dev.p4live-<Tag>.triggers and p3.dev.p4bounded-<Tag>.triggers.
# A tag whose run ids, topics or checkpoints exist is refused. Nothing is deleted or retried: after a failure the rows stay (append only)
# and the next attempt needs a new tag. Needs kafka, namenode and datanode up (the Hive services are started by the script after the
# Spark jobs), the dry runs out/replay/p2_dev_dryrun.jsonl and p3_catalog_dryrun.jsonl, and mains power. Logs: out/logs/p4g_<Tag>_*.
# HDFS commands run in client containers (scripts/hdfs-client.ps1), never in the NameNode's container; the NameNode is sampled five
# times a second from inside (cgroup) and by JMX every 30 s. The verdict is scripts/check_p4g.py.
#   .\scripts\p4-day.ps1 -Tag a
param([Parameter(Mandatory)][string]$Tag)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
}
$py = "$root\.venv\Scripts\python.exe"
$log = "out\logs\p4g_$Tag"
New-Item -ItemType Directory -Force 'out\logs', 'docs\results' | Out-Null
$wave = 'p2.dev.waveform.chunks'; $catalog = 'p3.catalog.feed'
$messages = 1468800
$liveRun = "p4-live-dev-$Tag"; $boundedRun = "p4-bounded-dev-$Tag"
$liveTriggers = "p3.dev.p4live-$Tag.triggers"; $boundedTriggers = "p3.dev.p4bounded-$Tag.triggers"
$commit = (& git rev-parse --short HEAD).Trim()
$uc1Name = "seismic-uc1-p4g-$Tag"; $uc2Name = "seismic-uc2-p4g-$Tag"
$replayLog = '/out/replay/p2_dev_log.jsonl'
$work = '/spike/phase4'
$export = "out\export\p4g-$Tag"
$nn = 'seismic-namenode-1'; $hs2 = 'seismic-hiveserver2-1'; $meta = 'seismic-metastore-1'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker kill $uc1Name $uc2Name 2>$null | Out-Null
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
function Clean-Tree {
    $head = (& git rev-parse --short HEAD).Trim()
    if ($head -ne $commit -or (& git status --porcelain)) { Stop-All "tree is not clean at $commit (HEAD $head)" }
}
function Topics { & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list }
function New-Topic([string]$name) {
    & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $name `
        --partitions 1 --replication-factor 1 --config retention.ms=-1 | Out-Null
    Must "create $name"
}
function End-Offsets([string]$name) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $name)) {
        $sum += [long]($line.Split(':')[-1])
    }
    return $sum
}
function ReadLines([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite')
    try { $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd() } finally { $fs.Dispose() }
    return @($t -split "`r?`n")
}
function Consumed([string]$path) {
    $last = @(ReadLines $path | Where-Object { $_ -like 'BATCH *' }) | Select-Object -Last 1
    if (-not $last) { return 0 }
    $end = ($last.Substring(6) | ConvertFrom-Json).end | ConvertFrom-Json
    $sum = 0
    foreach ($topic in $end.PSObject.Properties) { foreach ($p in $topic.Value.PSObject.Properties) { $sum += [long]$p.Value } }
    return $sum
}
$script:nextJmx = 0.0
function NameNode-Sample([string]$label) {
    "#### $label $((Get-Date).ToUniversalTime().ToString('HH:mm:ss'))Z" | Add-Content "$log`_namenode_jmx.txt" -Encoding ascii
    & docker exec $nn sh /tmp/namenode-mem.sh | Add-Content "$log`_namenode_jmx.txt" -Encoding ascii
}
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date; $sinceJmx = 0.0
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return }
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds
        if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s while waiting for $what" } else { $awake += $step; $sinceJmx += $step }
        $last = $now
        if ($sinceJmx -ge 30) { NameNode-Sample "waiting for $what"; $sinceJmx = 0.0 }
    }
    Stop-All "TIMEOUT waiting for $what"
}
function Start-Spark([string]$container, [string]$driverMemory, [string[]]$arguments, [string]$name) {
    Clean-Tree
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $driverMemory
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$name`_out.txt" -RedirectStandardError "$log`_$name`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null
    Say "$name started"
    return $p
}
function Spark-Wait([string]$name, [string[]]$arguments, [int]$timeoutSec) {
    $job = Start-Spark "seismic-p4g-$name-$Tag" '896m' $arguments $name
    Wait-Until { $job.HasExited } $timeoutSec $name
    Say "$name exit $($job.ExitCode)"
    if ($job.ExitCode -ne 0) { Stop-All "$name failed" }
}
function Close-Topic([string]$topic, [string]$name) {
    & "$root\scripts\replay.ps1" feed_uc2 --topic $topic --end-of-input *> "$log`_$name`_eoi.txt"
    Must "end of input on $topic"
}
function Uc1([string]$mode, [string]$run, [string]$topic) {
    $a = @('uc1_triggers', '--mode', $mode, '--topic', $wave, '--run-id', $run, '--output-root', '/seismic', '--work-root', $work,
           '--replay-log', $replayLog, '--triggers-topic', $topic)
    if ($mode -eq 'live') { $a += @('--stop-at-offset-sum', "$messages") }
    return $a
}
function Uc2([string]$mode, [string]$run, [string]$topic) {
    return @('uc2_candidates', '--mode', $mode, '--triggers-topic', $topic, '--catalog-topic', $catalog, '--run-id', $run,
             '--output-root', '/seismic', '--work-root', $work, '--replay-log', $replayLog)
}
function Foreign([string]$tag) {
    # containers that are not part of this project (other sessions); only read, never stopped
    $names = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
    $lines = @("foreign containers running: $($names.Count)")
    if ($names.Count) { $lines += & docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' @names }
    $lines | Set-Content "$log`_foreign_$tag.txt" -Encoding ascii
    Say ($lines -join '; ')
}
function Cgroup([string]$container, [string]$tag) {
    $o = foreach ($f in 'memory.current', 'memory.peak', 'memory.max', 'memory.events', 'memory.stat') { "== $f"; & docker exec $container cat "/sys/fs/cgroup/$f" }
    $o | Set-Content "$log`_cgroup_$tag.txt" -Encoding ascii
}
function Query([string]$tag, [string]$sql) {
    $rows = & "$PSScriptRoot\hive.ps1" -Query $sql
    $rc = $LASTEXITCODE
    @("hive> $sql") + $rows | Set-Content "$log`_hive_$tag.tsv" -Encoding ascii
    if ($rc -ne 0) { Stop-All "query $tag failed (exit $rc): $sql" }
    Say "ok: $tag"
}

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Add-Type -AssemblyName System.Windows.Forms
$power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
Say "keep-awake request accepted: $kept; power line: $power; commit $commit"
if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }
Clean-Tree
Foreign 'start'

# ------------------------------------------------------------ nothing of these runs may exist yet
$existing = Topics
foreach ($t in $liveTriggers, $boundedTriggers) { if ($existing -contains $t) { Stop-All "$t exists: use a new -Tag" } }
foreach ($run in $liveRun, $boundedRun) {
    foreach ($ckpt in "$work/checkpoints/uc1/$run", "$work/checkpoints/uc2/$run") {
        & $hdfs -Script hdfs-exists.sh -Path $ckpt | Out-Null
        if ($LASTEXITCODE -eq 0) { Stop-All "checkpoint $ckpt exists: use a new -Tag" }
    }
}
& $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"
Must 'listing of /seismic before'
$before = Get-Content "$log`_seismic_before.txt"
foreach ($run in $liveRun, $boundedRun) {
    if (@($before | Where-Object { $_ -like "*part-$run-*" -or $_ -like "*part-$run.*" }).Count) { Stop-All "files of $run exist in /seismic: use a new -Tag" }
}
$seis = @($existing | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii
& "$root\scripts\replay.ps1" verify_topic --topic $wave --compare /out/replay/p2_dev_dryrun.jsonl *> "$log`_input_waveform.txt"
Must "$wave check"
& "$root\scripts\replay.ps1" verify_topic --topic $catalog --compare /out/replay/p3_catalog_dryrun.jsonl *> "$log`_input_catalog.txt"
Must "$catalog check"
Say 'input topics equal their dry runs'

& docker cp 'scripts\namenode-mem.sh' "$nn`:/tmp/namenode-mem.sh"
& docker cp 'scripts\cgroup-memory.sh' "$nn`:/tmp/cgroup-memory.sh"
& docker exec $nn sh -c 'rm -f /tmp/nn_cg.txt'
& docker exec -d $nn sh -c 'sh /tmp/cgroup-memory.sh > /tmp/nn_cg.txt'
Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '5400' -WindowStyle Hidden | Out-Null
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
NameNode-Sample 'start'

# ------------------------------------------------------------ live
New-Topic $liveTriggers
$job1 = Start-Spark $uc1Name '896m' (Uc1 'live' $liveRun $liveTriggers) 'live_uc1'
$job2 = Start-Spark $uc2Name '768m' (Uc2 'live' $liveRun $liveTriggers) 'live_uc2'
Wait-Until { $job1.HasExited } 1800 'live UC1'
Say "live UC1 exit $($job1.ExitCode)"
if ($job1.ExitCode -ne 0) { Stop-All 'live UC1 failed' }
Close-Topic $liveTriggers 'live'
$target = (End-Offsets $liveTriggers) + (End-Offsets $catalog)
Say "trigger topic closed; UC2 has to reach offset sum $target"
Wait-Until { $job2.HasExited -or (Consumed "$log`_live_uc2_out.txt") -ge $target } 900 'live UC2 to read both topics'
& docker exec $uc2Name touch /tmp/stop | Out-Null
Wait-Until { $job2.HasExited } 180 'live UC2 stop'
Say "live UC2 exit $($job2.ExitCode), consumed $(Consumed "$log`_live_uc2_out.txt") of $target"
if ($job2.ExitCode -ne 0) { Stop-All 'live UC2 failed' }
Foreign 'after_live'

# ------------------------------------------------------------ bounded
New-Topic $boundedTriggers
$job = Start-Spark $uc1Name '896m' (Uc1 'bounded' $boundedRun $boundedTriggers) 'bounded_uc1'
Wait-Until { $job.HasExited } 1800 'bounded UC1'
Say "bounded UC1 exit $($job.ExitCode)"
if ($job.ExitCode -ne 0) { Stop-All 'bounded UC1 failed' }
Close-Topic $boundedTriggers 'bounded'
$job = Start-Spark $uc2Name '768m' (Uc2 'bounded' $boundedRun $boundedTriggers) 'bounded_uc2'
Wait-Until { $job.HasExited } 900 'bounded UC2'
Say "bounded UC2 exit $($job.ExitCode)"
if ($job.ExitCode -ne 0) { Stop-All 'bounded UC2 failed' }

# ------------------------------------------------------------ one experiment_runs row per run
foreach ($run in $liveRun, $boundedRun) {
    Spark-Wait "finalize_$run" @('finalize_run', '--run-id', $run, '--output-root', '/seismic', '--work-root', $work) 600
}
Clean-Tree
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
Say "oom events (Spark stage): $($oom.Count)"
$oom | Set-Content "$log`_oom_spark.txt" -Encoding ascii
NameNode-Sample 'after the Spark jobs'
Foreign 'end_spark'
& $hdfs -Script list-seismic.sh -Out "$log`_seismic_after.txt"
Must 'listing of /seismic after'
& $hdfs -Script list-hdfs.sh -Path $work -Out "$log`_phase4_after.txt"
$seis = @(Topics | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
& "$PSScriptRoot\export-hdfs.ps1" -Path /seismic -Name "p4g-$Tag"
Must 'export of /seismic'
Say "exported to $export"
& docker exec $nn sh -c 'pkill -f cgroup-memory.sh; true'
& docker cp "$nn`:/tmp/nn_cg.txt" "$log`_namenode_cgroup.txt"
Cgroup $nn 'namenode_end'

# ------------------------------------------------------------ the serving layer in Hive (the Spark jobs are over)
& "$PSScriptRoot\compose.ps1" start metastore hiveserver2 *> "$log`_hive_start.txt"
$ok = $false
foreach ($i in 1..60) {
    if ((& docker inspect $hs2 --format '{{.State.Health.Status}}' 2>$null) -eq 'healthy') { $ok = $true; break }
    Start-Sleep -Seconds 5
}
if (-not $ok) { Stop-All 'HiveServer2 did not become healthy' }
Say 'Hive services are healthy'
foreach ($c in $hs2, $meta) {
    & docker cp 'scripts\cgroup-memory.sh' "$c`:/tmp/cgroup-memory.sh"
    & docker exec -d $c sh -c 'sh /tmp/cgroup-memory.sh > /tmp/cgroup-memory.log'
}
& "$PSScriptRoot\hive-register.ps1" | Set-Content "$log`_hive_register.txt" -Encoding ascii
if ($LASTEXITCODE -ne 0) { Stop-All 'hive-register.ps1 failed' }
Say 'serving layer applied, partitions registered'
$partitioned = 'triggers_avro', 'candidates_avro', 'station_health_avro', 'predictions_avro', 'region_profiles_pq',
    'candidate_transitions_avro', 'triggers_pq', 'candidates_pq', 'station_health_pq'
$counted = 'triggers_avro', 'candidates_avro', 'station_health_avro', 'candidate_transitions_avro', 'triggers_pq',
    'candidates_pq', 'station_health_pq', 'experiment_runs'
Query 'session_zone' 'SET hive.local.time.zone'
foreach ($t in $partitioned) { Query "partitions_$t" "SHOW PARTITIONS $t" }
foreach ($t in $counted) { Query "count_$t" "SELECT run_id, count(*) FROM $t GROUP BY run_id" }
foreach ($t in 'predictions_avro', 'region_profiles_pq') { Query "count_$t" "SELECT count(*) FROM $t" }
Query 'candidates_distinct' 'SELECT run_id, count(DISTINCT candidate_id) FROM candidates_avro GROUP BY run_id'
$fmt = "'yyyy-MM-dd HH:mm:ss.SSS'"
function TsCheck([string]$table, [string[]]$columns, [string]$run) {
    $parts = foreach ($c in $columns) {
        $ms = "$c`_ms"; $ts = "$c`_ts"
        "count($ts), sum(CASE WHEN unix_timestamp($ts) * 1000 + CAST(date_format($ts, 'SSS') AS INT) = $ms THEN 0 ELSE 1 END), " +
        "sum(CASE WHEN unix_timestamp($ts) = $ms DIV 1000 THEN 0 ELSE 1 END), min($ms), max($ms), date_format(min($ts), $fmt), date_format(max($ts), $fmt)"
    }
    return "SELECT run_id, count(*), $($parts -join ', ') FROM $table WHERE run_id='$run' GROUP BY run_id"
}
# the physical *_ts columns of the bounded run, read from the tables (not from the views that would fill them in)
Query 'ts_triggers' (TsCheck 'triggers_pq' 'trigger_event', 'emitted_wall' $boundedRun)
Query 'ts_health' (TsCheck 'station_health_pq' 'minute_event' $boundedRun)
Query 'ts_candidates' (TsCheck 'candidates_pq' 'first_trigger_event' $boundedRun)
Query 'runs' "SELECT run_id, run_kind, code_commit, rule_version, CAST(start_time AS STRING), CAST(end_time AS STRING), unix_timestamp(start_time), unix_timestamp(end_time) FROM experiment_runs WHERE run_id LIKE 'p4-%' ORDER BY run_id"
Query 'runs_by_run' "SELECT * FROM experiment_runs_by_run WHERE run_id LIKE 'p4-%' ORDER BY run_id"
Query 'control_zone' ("SET hive.local.time.zone=America/Los_Angeles; SELECT run_id, count(*), sum(CASE WHEN unix_timestamp(trigger_event_ts) = trigger_event_ms DIV 1000 THEN 0 ELSE 1 END) FROM triggers_pq WHERE run_id='$boundedRun' GROUP BY run_id")
Foreign 'end_hive'
Cgroup $hs2 'hs2_end'; Cgroup $meta 'meta_end'
& docker cp "$hs2`:/tmp/cgroup-memory.log" "$log`_hs2_memory.log"
& docker cp "$meta`:/tmp/cgroup-memory.log" "$log`_meta_memory.log"
& docker volume ls -q | Set-Content "$log`_volumes_after.txt" -Encoding ascii
@(& docker ps -a --filter 'name=seismic-hiveclient' --filter 'name=seismic-hdfsclient' --format '{{.Names}}').Count | Set-Content "$log`_client_after.txt" -Encoding ascii
$state = foreach ($c in $nn, $hs2, $meta) { "$c " + (& docker inspect $c --format 'running={{.State.Running}} oom_killed={{.State.OOMKilled}} restarts={{.RestartCount}} limit={{.HostConfig.Memory}}') }
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
@("oom events: $($oom.Count)") + $state | Set-Content "$log`_oom.txt" -Encoding ascii
Say "oom events (whole run): $($oom.Count)"
NameNode-Sample 'end'
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
& $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)

# ------------------------------------------------------------ the host checks (no cluster needed from here on)
Clean-Tree
$start = '2019-07-06T00:00:00Z'; $end = '2019-07-07T00:00:00Z'
& $py -B src\replay\check_timestamps.py --export $export --bounded $boundedRun --live $liveRun --out "$log`_timestamps.json" | Out-Null
Say "TIMESTAMP twins and schemas: exit $LASTEXITCODE"
& $py -B src\replay\reconcile.py --export $export --live-run-id $liveRun --bounded-run-id $boundedRun --out "docs\results\reconcile-p4-dev-$Tag.json" *> "$log`_reconcile.txt"
Say "reconcile live against bounded: exit $LASTEXITCODE"
& $py -B scripts\check_uc2_day.py --export $export --live $liveRun --bounded $boundedRun --uc1-reference p2-uc1-bounded-dev-a --commit $commit `
    --expect 986 709 637 --before "$log`_seismic_before.txt" --after "$log`_seismic_after.txt" --out "$log`_day_check.json" *> "$log`_day_check.txt"
Say "day check: exit $LASTEXITCODE"
foreach ($run in $liveRun, $boundedRun) {
    & $py -B src\replay\score_uc2.py --export $export --run-id $run --start $start --end $end *>> "$log`_score.txt"
    Say "scorer $run : exit $LASTEXITCODE"
}
& $py -B scripts\check_p4g.py --tag $Tag --commit $commit --export $export --out "$log`_verdict.json"
Say "verdict: exit $LASTEXITCODE (cluster still running: stop it with scripts\compose.ps1 stop)"
