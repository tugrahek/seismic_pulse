# Phase 5b: the UC3 Spark job (src/jobs/uc3_forecast.py) on scratch topics p5.* and scratch folders under /spike/phase5. Nothing is written
# under /seismic or to the topics seis.*; /seismic is listed before and after.
#   -Stage probe  runtime check: the first year of the feed (2000) into a topic, one bounded run, and the numbers to extrapolate the
#                 run time of the full backtest and of the training-set run (scripts/p5b_extrapolate.py reads the logs)
#   -Stage main   the whole feed into a topic (history producer 2000-01-01..2019-06-04, then the unchanged reference producer), checked
#                 against dry runs; the live and the bounded run over the window live14; the revision fixtures through Kafka and Spark;
#                 listings, export of the output for the host checks
#   -Stage hive   the course catalog CSV as an external table in /spike and the n_30d query, the live predictions through Hive (UTC
#                 session, queries in client containers); starts the Hive services (no Spark job runs then)
# Needs kafka, namenode and datanode up (not the Hive services, except in -Stage hive, which starts them). A repetition needs a new -Tag.
# Standby freezes the containers, so the script asks Windows to stay awake and stops on battery power; timeouts count awake time only.
#   .\scripts\p5b.ps1 -Tag a -Stage probe
# Logs: out/logs/p5b_<Tag>_*. HDFS commands run in client containers (scripts/hdfs-client.ps1); the NameNode is sampled five times a
# second from inside (cgroup) and by JMX every 30 s.
param([Parameter(Mandatory)][string]$Tag, [Parameter(Mandatory)][ValidateSet('probe', 'main', 'hive')][string]$Stage,
      [string]$DriverMemory = '1024m', [int]$ProbeMaxOffsets = 10000)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
}
$py = "$root\.venv\Scripts\python.exe"
$log = "out\logs\p5b_$Tag`_$Stage"
New-Item -ItemType Directory -Force 'out\logs', 'out\replay' | Out-Null
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$nn = 'seismic-namenode-1'; $hs2 = 'seismic-hiveserver2-1'; $meta = 'seismic-metastore-1'
$model = '/work/conf/models/forecast_m3_7d.p5b-probe.json'
$config = '/work/conf/uc3.v1.json'
$work = '/spike/phase5'
$kafkaTopics = '/opt/kafka/bin/kafka-topics.sh'
$full = "p5.catalog-$Tag.feed"; $probeTopic = "p5.rt-$Tag.catalog"
$liveRun = "p5b-live-$Tag"; $boundedRun = "p5b-bounded-$Tag"; $probeRun = "p5b-probe-$Tag"
$liveOut = "$work/live-$Tag"; $boundedOut = "$work/bounded-$Tag"; $probeOut = "$work/probe-$Tag"
$fixtures = 'base', 'm29', 'moves', 'dup'

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker ps --format '{{.Names}}' | Where-Object { $_ -like "seismic-p5b-*-$Tag" } | ForEach-Object { & docker kill $_ | Out-Null }
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
function Topics { & docker exec seismic-kafka-1 $kafkaTopics --bootstrap-server kafka:19092 --list }
function End-Offset([string]$name) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $name)) { $sum += [long]($line.Split(':')[-1]) }
    return $sum
}
function Exists([string]$path) { & $hdfs -Script hdfs-exists.sh -Path $path | Out-Null; return ($LASTEXITCODE -eq 0) }
function Foreign([string]$tag) {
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
function NameNode-Sample([string]$label) {
    "#### $label $((Get-Date).ToUniversalTime().ToString('HH:mm:ss'))Z" | Add-Content "$log`_namenode_jmx.txt" -Encoding ascii
    & docker exec $nn sh /tmp/namenode-mem.sh | Add-Content "$log`_namenode_jmx.txt" -Encoding ascii
}
function Wait-Process-Awake($p, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date; $sinceJmx = 0.0
    while (-not $p.HasExited) {
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds; $last = $now
        if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s while waiting for $what" } else { $awake += $step; $sinceJmx += $step }
        if ($sinceJmx -ge 30 -and $Stage -ne 'hive') { NameNode-Sample "waiting for $what"; $sinceJmx = 0.0 }
        if ($awake -gt $timeoutSec) { Stop-All "TIMEOUT waiting for $what" }
    }
    return $awake
}
function Spark-Job([string]$name, [string[]]$arguments, [int]$timeoutSec) {
    $container = "seismic-p5b-$name-$Tag"
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $DriverMemory
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1', 'uc3_forecast') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$name`_out.txt" -RedirectStandardError "$log`_$name`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null
    Say "$name started"
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $awake = Wait-Process-Awake $p $timeoutSec $name
    Say "$name exit $($p.ExitCode) after $([int]$sw.Elapsed.TotalSeconds) s ($([int]$awake) s awake)"
    if ($p.ExitCode -ne 0) { Stop-All "$name failed" }
    return $sw.Elapsed.TotalSeconds
}
function Job-Args([string]$run, [string]$topic, [string]$window, [string]$mode, [string]$out, [string[]]$extra, [bool]$withModel = $true) {
    $a = @('--mode', $mode, '--topic', $topic, '--window', $window, '--config', $config, '--run-id', $run, '--output-root', $out, '--work-root', $work)
    if ($withModel) { $a += @('--model', $model) }
    return $a + $extra
}
function Stage-Start {
    try {
        Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
        $script:kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
    } catch { $script:kept = $false }
    Add-Type -AssemblyName System.Windows.Forms
    $power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
    Say "keep-awake request accepted: $script:kept; power line: $power; stage $Stage tag $Tag"
    if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }
    Foreign 'start'
}
function Start-Samplers {
    & docker cp 'scripts\namenode-mem.sh' "$nn`:/tmp/namenode-mem.sh"
    & docker cp 'scripts\cgroup-memory.sh' "$nn`:/tmp/cgroup-memory.sh"
    & docker exec $nn sh -c 'rm -f /tmp/nn_cg.txt'
    & docker exec -d $nn sh -c 'sh /tmp/cgroup-memory.sh > /tmp/nn_cg.txt'
    Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
    Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '7200' -WindowStyle Hidden | Out-Null
    NameNode-Sample 'start'
    $script:since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
}
function Stop-Samplers {
    NameNode-Sample 'end'
    & docker exec $nn sh -c 'pkill -f cgroup-memory.sh; true'
    & docker cp "$nn`:/tmp/nn_cg.txt" "$log`_namenode_cgroup.txt"
    Cgroup $nn 'namenode_end'
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    $until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
    $oom = @(& docker events --since $script:since --until $until --filter event=oom 2>$null | Where-Object { $_ })
    @("oom events: $($oom.Count)") + (@($nn, 'seismic-kafka-1', 'seismic-datanode-1') | ForEach-Object { "$_ " + (& docker inspect $_ --format 'running={{.State.Running}} oom_killed={{.State.OOMKilled}} restarts={{.RestartCount}}') }) |
        Set-Content "$log`_oom.txt" -Encoding ascii
    Say "oom events: $($oom.Count)"
    & $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
    Say (Get-Content "$log`_memory.txt" -TotalCount 1)
}

# =============================================================== probe
if ($Stage -eq 'probe') {
    Stage-Start
    if ((Topics) -contains $probeTopic) { Stop-All "$probeTopic exists: use a new -Tag" }
    if (Exists $probeOut) { Stop-All "$probeOut exists: use a new -Tag" }
    Start-Samplers
    $sw = [Diagnostics.Stopwatch]::StartNew()
    & "$PSScriptRoot\replay.ps1" catalog_history --topic $probeTopic --bootstrap kafka:19092 --start 2000-01-01T00:00:00Z --end 2001-01-01T00:00:00Z `
        --log /out/replay/p5_probe_log.jsonl *> "$log`_history_producer.txt"
    Must 'history producer'
    $produce = $sw.Elapsed.TotalSeconds
    $messages = End-Offset $probeTopic
    Say "$probeTopic holds $messages messages (producer $([int]$produce) s)"
    $job = Spark-Job 'probe' (Job-Args $probeRun $probeTopic 'probe' 'bounded' $probeOut @('--max-offsets-per-trigger', "$ProbeMaxOffsets")) 1500
    @{ topic = $probeTopic; messages = $messages; producer_seconds = $produce; spark_job_seconds = $job; max_offsets_per_trigger = $ProbeMaxOffsets;
       driver_memory = $DriverMemory } | ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    & $hdfs -Script list-hdfs.sh -Path $probeOut -Out "$log`_output_listing.txt"
    Foreign 'end'
    Stop-Samplers
    Say 'done'
    exit 0
}

# =============================================================== main
if ($Stage -eq 'main') {
    Stage-Start
    $existing = Topics
    foreach ($t in @($full) + @($fixtures | ForEach-Object { "p5.fix-$Tag.$_" })) { if ($existing -contains $t) { Stop-All "$t exists: use a new -Tag" } }
    foreach ($p in $liveOut, $boundedOut) { if (Exists $p) { Stop-All "$p exists: use a new -Tag" } }
    foreach ($f in $fixtures) { if (Exists "$work/fx-$f-$Tag") { Stop-All "$work/fx-$f-$Tag exists: use a new -Tag" } }
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
    & $hdfs -Script list-hdfs.sh -Path $work -Out "$log`_phase5_before.txt"
    $seis = @($existing | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii
    Start-Samplers

    # ---- the whole feed: history producer, then the reference producer from 2019-06-04; compared with dry runs of both
    & $py -B src\replay\catalog_history.py --out out\replay\p5_history_dryrun.jsonl --log out\replay\p5_history_dryrun_log.jsonl --start 2000-01-01T00:00:00Z --end 2019-06-04T00:00:00Z *> "$log`_history_dryrun.txt"
    Must 'history dry run'
    & $py -B course-assets-v1\producers\catalog_producer.py --assets course-assets-v1\data --start 2019-06-04T00:00:00Z --end 2020-01-15T00:00:00Z --speed max --out out\replay\p5_reference_dryrun.jsonl --log out\replay\p5_reference_dryrun_log.jsonl *> "$log`_reference_dryrun.txt"
    Must 'reference dry run'
    cmd /c "copy /b out\replay\p5_history_dryrun.jsonl + out\replay\p5_reference_dryrun.jsonl out\replay\p5_catalog_dryrun_$Tag.jsonl" | Out-Null
    $sw = [Diagnostics.Stopwatch]::StartNew()
    & "$PSScriptRoot\replay.ps1" catalog_history --topic $full --bootstrap kafka:19092 --start 2000-01-01T00:00:00Z --end 2019-06-04T00:00:00Z --log /out/replay/p5_catalog_history_log.jsonl *> "$log`_history_producer.txt"
    Must 'history producer'
    & "$PSScriptRoot\replay.ps1" run_producer catalog $full --bootstrap kafka:19092 --start 2019-06-04T00:00:00Z --end 2020-01-15T00:00:00Z --speed max --log /out/replay/p5_catalog_reference_log.jsonl *> "$log`_reference_producer.txt"
    Must 'reference producer'
    $total = End-Offset $full
    Say "$full holds $total messages (both producers $([int]$sw.Elapsed.TotalSeconds) s)"
    & "$PSScriptRoot\replay.ps1" verify_topic --topic $full --compare /out/replay/p5_catalog_dryrun_$Tag.jsonl *> "$log`_verify_topic.txt"
    Must "$full equals the dry runs of the two producers"
    Say "$full equals the dry runs of the two producers"

    # ---- live, then bounded: the same query over the window live14
    $liveSeconds = Spark-Job 'live' (Job-Args $liveRun $full 'live14' 'live' $liveOut @('--stop-at-offset-sum', "$total")) 2400
    Foreign 'after_live'
    $boundedSeconds = Spark-Job 'bounded' (Job-Args $boundedRun $full 'live14' 'bounded' $boundedOut @()) 2400

    # ---- the revision fixtures through Kafka and Spark
    foreach ($f in $fixtures) {
        $topic = "p5.fix-$Tag.$f"
        & "$PSScriptRoot\replay.ps1" catalog_history --topic $topic --bootstrap kafka:19092 --assets /out/p5/fixtures/$f --start 2019-07-07T00:00:00Z --end 2019-07-09T00:00:00Z --log /out/replay/p5_fixture_log.jsonl *> "$log`_fixture_$f`_producer.txt"
        Must "fixture topic $f"
        $null = Spark-Job "fx-$f" (Job-Args "p5b-fx-$f-$Tag" $topic 'fixture' 'bounded' "$work/fx-$f-$Tag" @() $false) 900
    }

    # ---- listings, export
    Foreign 'end'
    NameNode-Sample 'after the Spark jobs'
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_after.txt"; Must 'listing of /seismic after'
    & $hdfs -Script list-hdfs.sh -Path $work -Out "$log`_phase5_after.txt"
    $seis = @(Topics | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
    & "$PSScriptRoot\export-hdfs.ps1" -Path $work -Name "p5b-$Tag"; Must 'export'
    @{ messages = $total; live_seconds = $liveSeconds; bounded_seconds = $boundedSeconds; driver_memory = $DriverMemory } | ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    Stop-Samplers
    Say 'done (the host checks are scripts\check_p5b.py)'
    exit 0
}

# =============================================================== hive
Stage-Start
& "$PSScriptRoot\compose.ps1" start metastore hiveserver2 *> "$log`_start.txt"
$ok = $false
foreach ($i in 1..60) {
    if ((& docker inspect $hs2 --format '{{.State.Health.Status}}' 2>$null) -eq 'healthy') { $ok = $true; break }
    Start-Sleep -Seconds 5
}
if (-not $ok) { Stop-All 'HiveServer2 did not become healthy' }
Start-Samplers
foreach ($c in $hs2, $meta) {
    & docker cp 'scripts\cgroup-memory.sh' "$c`:/tmp/cgroup-memory.sh"
    & docker exec -d $c sh -c 'sh /tmp/cgroup-memory.sh > /tmp/cgroup-memory.log'
}
function Query([string]$tag, [string]$sql) {
    $rows = & "$PSScriptRoot\hive.ps1" -Query $sql
    $rc = $LASTEXITCODE
    @("hive> $sql") + $rows | Set-Content "$log`_$tag.tsv" -Encoding ascii
    if ($rc -ne 0) { Stop-All "query $tag failed (exit $rc): $sql" }
    Say "ok: $tag"
}
# the course catalog as it is, in HDFS under /spike (replication 1), and an external table over it
$csv = "$work/catalog_csv-$Tag"
if (Exists $csv) { Stop-All "$csv exists: use a new -Tag" }
$put = @('run', '--rm', '--name', 'seismic-hdfsclient', '--network', 'seismic_default', '--memory', '384m', '--memory-swap', '384m',
         '-e', 'HADOOP_CLIENT_OPTS=-Xmx128m', '-e', 'HADOOP_CONF_DIR=/c', '-e', 'HOME=/tmp', '-e', 'HADOOP_USER_NAME=spark',
         '-v', "$(Join-Path $root 'course-assets-v1/docker/conf'):/c:ro", '-v', "$(Join-Path $root 'course-assets-v1/data'):/d:ro",
         '--entrypoint', 'bash', 'apache/hadoop:3.4.1', '-c', "hdfs dfs -mkdir -p $csv && hdfs dfs -Ddfs.replication=1 -put /d/catalog_feed.csv $csv/ && hdfs dfs -ls $csv")
& docker @put 2>$null | Set-Content "$log`_csv_put.txt" -Encoding ascii
Must 'put of the catalog CSV'
$t = "spike.p5b_$Tag"
Query 'create_csv' ("CREATE EXTERNAL TABLE $t`_catalog_csv (available_at STRING, event_id STRING, version INT, origin_time STRING, lat DOUBLE, lon DOUBLE, " +
    "depth_km DOUBLE, magnitude DOUBLE, mag_type STRING, is_slot_tick STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE " +
    "LOCATION '$csv' TBLPROPERTIES ('skip.header.line.count'='1')")
Query 'csv_rows' "SELECT count(*) FROM $t`_catalog_csv"
# features at one slot from the raw rows: the latest version known at the slot of every event, its cell, counted by origin time
$cell = "concat(cast(cast(32.0 + floor((lat - 32.0) / 0.5) * 0.5 AS DECIMAL(4,1)) AS STRING), '_', cast(cast(-121.0 + floor((lon + 121.0) / 0.5) * 0.5 AS DECIMAL(5,1)) AS STRING))"
function Slot-Query([string]$slot, [string]$d30, [string]$d7, [string]$d1) {
    return "SELECT cell, count(*) AS n_30d, sum(CASE WHEN origin_time > '$d7' THEN 1 ELSE 0 END) AS n_7d, sum(CASE WHEN origin_time > '$d1' THEN 1 ELSE 0 END) AS n_1d, " +
           "sum(CASE WHEN magnitude >= 3.0 THEN 1 ELSE 0 END) AS n_m3_30d FROM (SELECT $cell AS cell, origin_time, magnitude, " +
           "row_number() OVER (PARTITION BY event_id ORDER BY version DESC) AS rn FROM $t`_catalog_csv WHERE is_slot_tick = 'false' " +
           "AND available_at <= '$slot' AND origin_time > '$d30' AND origin_time <= '$slot') x WHERE rn = 1 AND magnitude >= 1.5 " +
           "AND cell IN ('35.5_-118.0', '33.5_-118.5', '34.0_-117.5') GROUP BY cell ORDER BY cell"
}
Query 'n30d_first_live_slot' (Slot-Query '2019-07-04T00:00:00.000Z' '2019-06-04T00:00:00.000Z' '2019-06-27T00:00:00.000Z' '2019-07-03T00:00:00.000Z')
# the live predictions as Hive reads them: a scratch table over the live folder, partitions registered with MSCK (validation off for spike.*)
Query 'create_live' "CREATE EXTERNAL TABLE $t`_live_predictions LIKE default.predictions_avro LOCATION '$liveOut/live/predictions_avro'"
Query 'msck_live' "SET hive.msck.path.validation=skip; MSCK REPAIR TABLE $t`_live_predictions"
Query 'live_counts' "SELECT run_id, model_name, model_version, is_warmup, count(*), count(DISTINCT entity_id, event_ms) FROM $t`_live_predictions GROUP BY run_id, model_name, model_version, is_warmup"
Query 'live_partitions' "SHOW PARTITIONS $t`_live_predictions"
Query 'live_ridgecrest_sample' "SELECT entity_id, event_ms, from_unixtime(event_ms DIV 1000) AS slot_utc, features['n_30d'], features['n_7d'], prediction, baseline FROM $t`_live_predictions WHERE entity_id = '35.5_-118.0' AND event_ms = 1562198400000"
Foreign 'end'
Cgroup $hs2 'hs2_end'; Cgroup $meta 'meta_end'
& docker cp "$hs2`:/tmp/cgroup-memory.log" "$log`_hs2_memory.log"
& docker cp "$meta`:/tmp/cgroup-memory.log" "$log`_meta_memory.log"
Stop-Samplers
Say 'done'
