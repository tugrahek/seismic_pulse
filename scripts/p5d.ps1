# Phase 5d: the UC3 acceptance run. The unchanged live job (src/jobs/uc3_forecast.py) with the trained model forecast_m3_7d.v1 (course-literal
# parameters), window "backtest" (2018-01-01..2020-01-01), over the whole catalog feed in a scratch topic p5.*, writes into /seismic under its
# own run id (p5-backtest-<Tag>), append only, and finalize_run writes its experiment_runs row. A bounded run of the same query goes to a
# scratch folder under /spike/phase5d (never /seismic) for the live/bounded reconciliation.
#   -Stage check   host only: on the overlap 2019-06-04..2020-01-15 the history producer's JSON equals the reference producer's JSON
#   -Stage topic   the feed 2000-01-01..2020-01-15 (history producer, no heartbeats) into p5.catalog-<Tag>.feed and the short feed
#                  2000-01-01..2001-07-01 into p5.rt-<Tag>.catalog, each compared with a dry run
#   -Stage slice   the live job over the short feed (window trtime, model v1) into /spike/phase5d: the timing slice; extrapolation:
#                  out\p5d\p5d_extrapolate.py
#   -Stage main    /seismic listing and export before; the live backtest into /seismic; finalize_run; the bounded backtest into /spike;
#                  listing and exports after (-Resume: the live run continues from its checkpoint)
#   -Stage hive    starts the Hive services, registers the partitions, the queries of the acceptance (no Spark job runs then)
# Needs kafka, namenode and datanode up. Standby freezes the containers, so the script asks Windows to stay awake and stops on battery power.
#   .\out\p5d\p5d.ps1 -Tag d1 -Stage slice
# Logs: out/logs/p5d_<Tag>_<Stage>_*. HDFS commands run in client containers (scripts/hdfs-client.ps1), Hive queries in scripts/hive.ps1.
param([Parameter(Mandatory)][string]$Tag, [Parameter(Mandatory)][ValidateSet('check', 'topic', 'slice', 'main', 'hive')][string]$Stage,
      [switch]$Resume, [string]$DriverMemory = '1024m', [int]$MaxOffsets = 20000, [string]$Model = 'forecast_m3_7d.v1', [int]$TimeoutSec = 7200)
$ErrorActionPreference = 'Continue'
$root = (& git -C $PSScriptRoot rev-parse --show-toplevel).Trim() -replace '/', '\'
Set-Location $root
$scripts = Join-Path $root 'scripts'
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
}
$py = "$root\.venv\Scripts\python.exe"
$here = $PSScriptRoot
$log = "out\logs\p5d_$Tag`_$Stage"
New-Item -ItemType Directory -Force 'out\logs', 'out\replay' | Out-Null
$hdfs = Join-Path $scripts 'hdfs-client.ps1'
$nn = 'seismic-namenode-1'; $hs2 = 'seismic-hiveserver2-1'; $meta = 'seismic-metastore-1'
$config = '/work/conf/uc3.v1.json'
$spike = '/spike/phase5d'
$kafkaTopics = '/opt/kafka/bin/kafka-topics.sh'
$full = "p5.catalog-$Tag.feed"; $short = "p5.rt-$Tag.catalog"
$sliceRun = "p5d-slice-$Tag"; $liveRun = "p5-backtest-$Tag"; $boundedRun = "p5d-bounded-$Tag"
$commit = (& git rev-parse --short HEAD).Trim()
$modelPath = "/work/conf/models/$Model.json"

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker ps --format '{{.Names}}' | Where-Object { $_ -like "seismic-p5d-*-$Tag*" } | ForEach-Object { & docker kill $_ | Out-Null }
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
function Clean-Tree {
    $head = (& git rev-parse --short HEAD).Trim()
    if ($head -ne $commit -or (& git status --porcelain)) { Stop-All "tree is not clean at $commit (HEAD $head)" }
}
function Topics { & docker exec seismic-kafka-1 $kafkaTopics --bootstrap-server kafka:19092 --list }
function End-Offset([string]$name) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $name)) { $sum += [long]($line.Split(':')[-1]) }
    return $sum
}
function Exists([string]$path) { & $hdfs -Script hdfs-exists.sh -Path $path | Out-Null; return ($LASTEXITCODE -eq 0) }
function Power { Add-Type -AssemblyName System.Windows.Forms; return [string][System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus }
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
    $awake = 0.0; $last = Get-Date; $sinceJmx = 0.0; $sincePower = 0.0
    while (-not $p.HasExited) {
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds; $last = $now
        if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s while waiting for $what" } else { $awake += $step; $sinceJmx += $step; $sincePower += $step }
        if ($sinceJmx -ge 30) { NameNode-Sample "waiting for $what"; $sinceJmx = 0.0 }
        if ($sincePower -ge 60) { $sincePower = 0.0; if ((Power) -ne 'Online') { Say "WARNING: power line is $(Power) while waiting for $what" } }
        if ($awake -gt $timeoutSec) { Stop-All "TIMEOUT waiting for $what" }
    }
    return $awake
}
function Spark-Job([string]$name, [string]$job, [string[]]$arguments, [int]$timeoutSec) {
    Clean-Tree
    $container = "seismic-p5d-$name-$Tag"
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $DriverMemory
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1', $job) + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$name`_out.txt" -RedirectStandardError "$log`_$name`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null
    Say "$name started ($job)"
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $awake = Wait-Process-Awake $p $timeoutSec $name
    Say "$name exit $($p.ExitCode) after $([int]$sw.Elapsed.TotalSeconds) s ($([int]$awake) s awake)"
    if ($p.ExitCode -ne 0) { Stop-All "$name failed" }
    return $sw.Elapsed.TotalSeconds
}
function Stage-Start {
    try {
        Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
        $script:kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
    } catch { $script:kept = $false }
    $power = Power
    Say "keep-awake request accepted: $script:kept; power line: $power; stage $Stage tag $Tag commit $commit"
    if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }
    Clean-Tree
    Foreign 'start'
}
function Start-Samplers([switch]$NoNameNode) {
    & docker cp 'scripts\namenode-mem.sh' "$nn`:/tmp/namenode-mem.sh"
    & docker cp 'scripts\cgroup-memory.sh' "$nn`:/tmp/cgroup-memory.sh"
    & docker exec $nn sh -c 'rm -f /tmp/nn_cg.txt'
    & docker exec -d $nn sh -c 'sh /tmp/cgroup-memory.sh > /tmp/nn_cg.txt'
    Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
    Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '14400' -WindowStyle Hidden | Out-Null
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
    $oom | Set-Content "$log`_oom_events.txt" -Encoding ascii
    $state = foreach ($c in 'seismic-kafka-1', 'seismic-datanode-1', $nn, $hs2, $meta) {
        if (& docker ps -a --filter "name=^$c$" --format '{{.Names}}') { "$c " + (& docker inspect $c --format 'running={{.State.Running}} oom_killed={{.State.OOMKilled}} restarts={{.RestartCount}} limit={{.HostConfig.Memory}}') }
    }
    @("oom events: $($oom.Count)") + $state | Set-Content "$log`_oom.txt" -Encoding ascii
    Say "oom events: $($oom.Count)"
    & $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
    Say (Get-Content "$log`_memory.txt" -TotalCount 1)
}
function Make-Topic([string]$topic, [string]$end, [string]$tag) {
    if ((Topics) -contains $topic) { Stop-All "$topic exists: use a new -Tag" }
    $dry = "out\replay\p5d_dryrun_$tag`_$Tag.jsonl"
    & $py -B src\replay\catalog_history.py --out $dry --log "out\replay\p5d_dryrun_$tag`_$Tag`_log.jsonl" --start 2000-01-01T00:00:00Z --end $end *> "$log`_dryrun_$tag.txt"
    Must "history dry run $tag"
    $sw = [Diagnostics.Stopwatch]::StartNew()
    & "$scripts\replay.ps1" catalog_history --topic $topic --bootstrap kafka:19092 --start 2000-01-01T00:00:00Z --end $end --log /out/replay/p5d_history_log.jsonl *> "$log`_producer_$tag.txt"
    Must "history producer $tag"
    $n = End-Offset $topic
    Say "$topic holds $n messages (producer $([int]$sw.Elapsed.TotalSeconds) s)"
    & "$scripts\replay.ps1" verify_topic --topic $topic --compare "/out/replay/p5d_dryrun_$tag`_$Tag.jsonl" *> "$log`_verify_topic_$tag.txt"
    Must "$topic equals the dry run of the history producer"
    Say "$topic equals the dry run of the history producer"
    return $n
}
function Query([string]$tag, [string]$sql) {
    $rows = & "$scripts\hive.ps1" -Query $sql
    $rc = $LASTEXITCODE
    @("hive> $sql") + $rows | Set-Content "$log`_q_$tag.tsv" -Encoding ascii
    if ($rc -ne 0) { Stop-All "query $tag failed (exit $rc): $sql" }
    Say "ok: $tag"
}
function Job-Args([string]$run, [string]$topic, [string]$window, [string]$mode, [string]$out, [string]$work, [string[]]$extra) {
    return @('--mode', $mode, '--topic', $topic, '--window', $window, '--config', $config, '--run-id', $run, '--model', $modelPath,
             '--output-root', $out, '--work-root', $work, '--max-offsets-per-trigger', "$MaxOffsets") + $extra
}

# =============================================================== check (host only)
if ($Stage -eq 'check') {
    $start = '2019-06-04T00:00:00Z'; $end = '2020-01-15T00:00:00Z'
    Say "history producer against the reference producer on $start .. $end (dry runs, no Kafka)"
    $h = "out\replay\p5d_overlap_history_$Tag.jsonl"; $r = "out\replay\p5d_overlap_reference_$Tag.jsonl"
    if ((Test-Path $h) -or (Test-Path $r)) { Stop-All "$h or $r exists: use a new -Tag" }
    & $py -B src\replay\catalog_history.py --out $h --log "out\replay\p5d_overlap_history_$Tag`_log.jsonl" --start $start --end $end *> "$log`_history.txt"
    Must 'history dry run'
    & $py -B course-assets-v1\producers\catalog_producer.py --assets course-assets-v1\data --start $start --end $end --speed max --out $r --log "out\replay\p5d_overlap_reference_$Tag`_log.jsonl" *> "$log`_reference.txt"
    Must 'reference dry run'
    & $py -B (Join-Path $here 'p5d_overlap.py') --history $h --reference $r --out "$log`_result.json"
    Must 'overlap comparison'
    Say 'the history producer equals the reference producer on the overlap'
    exit 0
}

# =============================================================== topic
if ($Stage -eq 'topic') {
    Stage-Start
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
    $nShort = Make-Topic $short '2001-07-01T00:00:00Z' 'short'
    $nFull = Make-Topic $full '2020-01-15T00:00:00Z' 'full'
    @{ short_topic = $short; short_messages = $nShort; full_topic = $full; full_messages = $nFull } | ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_after.txt"; Must 'listing of /seismic after'
    $same = (Get-Content "$log`_seismic_before.txt" -Raw) -eq (Get-Content "$log`_seismic_after.txt" -Raw)
    Say "/seismic listing unchanged: $same"
    $seis = @(Topics | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
    Say 'done'
    exit 0
}

# =============================================================== slice
if ($Stage -eq 'slice') {
    Stage-Start
    if (-not ((Topics) -contains $short)) { Stop-All "$short does not exist: run -Stage topic first" }
    if (Exists "$spike/slice-$Tag") { Stop-All "$spike/slice-$Tag exists: use a new -Tag" }
    $messages = End-Offset $short
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
    Start-Samplers
    $job = Spark-Job 'slice' 'uc3_forecast' (Job-Args $sliceRun $short 'trtime' 'live' "$spike/slice-$Tag" "$spike/work-slice-$Tag" @('--stop-at-offset-sum', "$messages")) 1800
    @{ run_id = $sliceRun; topic = $short; messages = $messages; spark_job_seconds = $job; max_offsets_per_trigger = $MaxOffsets; model = $Model; driver_memory = $DriverMemory } |
        ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    & $hdfs -Script list-hdfs.sh -Path "$spike/slice-$Tag" -Out "$log`_output_listing.txt"
    Foreign 'end'
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_after.txt"; Must 'listing of /seismic after'
    $same = (Get-Content "$log`_seismic_before.txt" -Raw) -eq (Get-Content "$log`_seismic_after.txt" -Raw)
    Say "/seismic listing unchanged: $same"
    Stop-Samplers
    Say 'done (the extrapolation is out\p5d\p5d_extrapolate.py)'
    exit 0
}

# =============================================================== main
if ($Stage -eq 'main') {
    Stage-Start
    if (-not ((Topics) -contains $full)) { Stop-All "$full does not exist: run -Stage topic first" }
    $total = End-Offset $full
    $liveWork = "$spike/work-live-$Tag"; $boundedOut = "$spike/bounded-$Tag"; $boundedWork = "$spike/work-bounded-$Tag"
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
    $before = Get-Content "$log`_seismic_before.txt"
    if ($Resume) {
        if (-not (Exists "$liveWork/checkpoints")) { Stop-All "-Resume: no checkpoint of $liveRun under $liveWork" }
    } else {
        if (Exists $liveWork) { Stop-All "$liveWork exists: resume with -Resume or use a new -Tag" }
        if (@($before | Where-Object { $_ -like "*part-$liveRun-*" -or $_ -like "*part-$liveRun.*" }).Count) { Stop-All "files of $liveRun exist in /seismic: use a new -Tag" }
    }
    foreach ($p in $boundedOut, $boundedWork) { if (Exists $p) { Stop-All "$p exists: use a new -Tag" } }
    $seis = @((Topics) | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii
    if (-not $Resume) {
        & "$scripts\export-hdfs.ps1" -Path /seismic -Name "p5d-$Tag-before"; Must 'export of /seismic before'
        Say "exported /seismic before the run to out\export\p5d-$Tag-before"
    }
    Start-Samplers

    # ---- the live backtest into /seismic (append only), then its experiment_runs row
    $liveSeconds = Spark-Job 'live' 'uc3_forecast' (Job-Args $liveRun $full 'backtest' 'live' '/seismic' $liveWork @('--stop-at-offset-sum', "$total")) $TimeoutSec
    Foreign 'after_live'
    $finSeconds = Spark-Job 'finalize' 'finalize_run' @('--run-id', $liveRun, '--output-root', '/seismic', '--work-root', $liveWork) 900

    # ---- the bounded backtest into a scratch folder, for the reconciliation
    $boundedSeconds = Spark-Job 'bounded' 'uc3_forecast' (Job-Args $boundedRun $full 'backtest' 'bounded' $boundedOut $boundedWork @()) $TimeoutSec
    Clean-Tree
    Foreign 'end'
    NameNode-Sample 'after the Spark jobs'
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_after.txt"; Must 'listing of /seismic after'
    & $hdfs -Script list-hdfs.sh -Path $spike -Out "$log`_phase5d_after.txt"
    $seis = @((Topics) | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
    & "$scripts\export-hdfs.ps1" -Path /seismic -Name "p5d-$Tag-after"; Must 'export of /seismic after'
    & "$scripts\export-hdfs.ps1" -Path "$boundedOut/bounded" -Name "p5d-$Tag-bounded"; Must 'export of the bounded run'
    @{ messages = $total; live_run = $liveRun; bounded_run = $boundedRun; live_seconds = $liveSeconds; finalize_seconds = $finSeconds; bounded_seconds = $boundedSeconds
       max_offsets_per_trigger = $MaxOffsets; driver_memory = $DriverMemory; model = $Model; commit = $commit; resumed = [bool]$Resume } |
        ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    Stop-Samplers
    Say 'done (the host checks are out\p5d\check_p5d.py; Hive: -Stage hive)'
    exit 0
}

# =============================================================== hive
Stage-Start
& "$scripts\compose.ps1" start metastore hiveserver2 *> "$log`_start.txt"
$ok = $false
foreach ($i in 1..60) {
    if ((& docker inspect $hs2 --format '{{.State.Health.Status}}' 2>$null) -eq 'healthy') { $ok = $true; break }
    Start-Sleep -Seconds 5
}
if (-not $ok) { Stop-All 'HiveServer2 did not become healthy' }
Say 'Hive services are healthy'
Start-Samplers
foreach ($c in $hs2, $meta) {
    & docker cp 'scripts\cgroup-memory.sh' "$c`:/tmp/cgroup-memory.sh"
    & docker exec -d $c sh -c 'sh /tmp/cgroup-memory.sh > /tmp/cgroup-memory.log'
}
& "$scripts\hive-register.ps1" | Set-Content "$log`_register.txt" -Encoding ascii
if ($LASTEXITCODE -ne 0) { Stop-All 'hive-register.ps1 failed' }
Say 'serving layer applied, partitions registered'
Query 'session_zone' 'SET hive.local.time.zone'
Query 'predictions_by_run' 'SELECT run_id, model_name, model_version, is_warmup, count(*), count(DISTINCT entity_id, event_ms), count(DISTINCT entity_id) FROM predictions_avro GROUP BY run_id, model_name, model_version, is_warmup'
Query 'predictions_this_run' "SELECT count(*), min(event_ms), max(event_ms), count(DISTINCT entity_id), sum(CASE WHEN entity_id RLIKE '^[0-9][0-9][.][05]_-1[0-9][0-9][.][05]$' THEN 0 ELSE 1 END), sum(CASE WHEN model_name = 'forecast_m3_7d' THEN 0 ELSE 1 END), sum(CASE WHEN prediction > 0 AND prediction < 1 THEN 0 ELSE 1 END) FROM predictions_avro WHERE run_id = '$liveRun'"
Query 'predictions_partitions' 'SHOW PARTITIONS predictions_avro'
Query 'ridgecrest_slot' "SELECT entity_id, event_ms, from_unixtime(event_ms DIV 1000), features['n_30d'], features['n_7d'], prediction, baseline, is_warmup, model_name, model_version FROM predictions_avro WHERE run_id = '$liveRun' AND entity_id = '35.5_-118.0' AND event_ms IN (1514764800000, 1562198400000)"
Query 'runs' "SELECT run_id, run_kind, code_commit, rule_version, CAST(start_time AS STRING), CAST(end_time AS STRING) FROM experiment_runs ORDER BY run_id"
Query 'runs_this' "SELECT * FROM experiment_runs WHERE run_id = '$liveRun'"
foreach ($t in 'triggers_avro', 'candidates_avro', 'station_health_avro', 'region_profiles_pq', 'experiment_runs') { Query "count_$t" "SELECT run_id, count(*) FROM $t GROUP BY run_id" }
Foreign 'end'
Cgroup $hs2 'hs2_end'; Cgroup $meta 'meta_end'
& docker cp "$hs2`:/tmp/cgroup-memory.log" "$log`_hs2_memory.log"
& docker cp "$meta`:/tmp/cgroup-memory.log" "$log`_meta_memory.log"
& docker volume ls -q | Set-Content "$log`_volumes_after.txt" -Encoding ascii
@(& docker ps -a --filter 'name=seismic-hiveclient' --filter 'name=seismic-hdfsclient' --format '{{.Names}}').Count | Set-Content "$log`_client_after.txt" -Encoding ascii
Stop-Samplers
Say 'done (cluster still running: stop it with scripts\compose.ps1 stop)'
