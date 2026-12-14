# Phase 6d: the Dev-day acceptance run of UC4 with the trained model eew_magnitude v1 (no training, no tuning). Three stages, one tag:
#   -Stage spark   the live run p6-live-dev-<Tag>: UC1 with the UC4 flag (publishing triggers, features and progress to p6.dacc-<Tag>.live.triggers)
#                  and the UC2+UC4 job side by side over p2.dev.waveform.chunks and p3.catalog.feed, writing to /seismic (append only, the
#                  idempotent foreachBatch writer, one run id for UC1+UC2+UC4); then the same chain bounded as the scratch run p6-bounded-dev-<Tag>
#                  under /spike/phase6/p6d-bounded-<Tag>; finalize_run for both (one experiment_runs row per run); the listing of /seismic
#                  (size, time, checksum) and the topics before and after; an export of /seismic and of the scratch run.
#   -Stage hive    the serving layer for the live run in Hive (hive-register.ps1, UTC session, throwaway client containers): counts, partitions,
#                  the join of predictions with PRELIMINARY candidates. HiveServer2's cgroup files are read once, at the end.
#   -Stage check   the host checks: scripts/check_p6b_day.py (membership of every candidate against UC2's own group, features, predictions
#                  against v1 on the same features, UC1 and UC2 rows against p4-live-dev-a), scripts/check_p6d.py (live against the bounded
#                  scratch run, /seismic append only, experiment_runs, Hive) and the course scorer for the live run (--uc 2,4, saved in docs/results).
# Nothing is written to seis.* topics. The tree is not committed (6d stops before git): the runs record "<commit>-dirty", and the script
# stops when the tree changes between the first job and the last. A repetition needs a new -Tag (run ids, topics and checkpoints are
# never reused). Standby freezes the containers: keep-awake is requested and the script stops on battery power. No docker exec into the
# NameNode; HDFS commands run in throwaway client containers. Logs: out/logs/p6dacc_<Tag>_*.
#   .\scripts\p6d.ps1 -Tag a -Stage spark
param([Parameter(Mandatory)][string]$Tag, [Parameter(Mandatory)][ValidateSet('spark', 'hive', 'check')][string]$Stage,
      [string]$Uc4DriverMemory = '768m', [int]$Uc1LiveTriggerSeconds = 15)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', 'docs\results' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$wave = 'p2.dev.waveform.chunks'; $catalog = 'p3.catalog.feed'
$messages = 1468800
$liveRun = "p6-live-dev-$Tag"; $boundedRun = "p6-bounded-dev-$Tag"
$liveTriggers = "p6.dacc-$Tag.live.triggers"; $boundedTriggers = "p6.dacc-$Tag.bounded.triggers"
$work = '/spike/phase6'
$boundedOut = "/spike/phase6/p6d-bounded-$Tag"
$replayLog = '/out/replay/p2_dev_log.jsonl'
$model = '/work/conf/models/eew_magnitude.v1.json'
$uc1Name = "seismic-uc1-p6dacc-$Tag"; $uc4Name = "seismic-uc4-p6dacc-$Tag"
$log = "out\logs\p6dacc_$Tag"
$export = "out\export\p6dacc-$Tag"
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$hs2 = 'seismic-hiveserver2-1'; $meta = 'seismic-metastore-1'

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_$Stage`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker kill $uc1Name $uc4Name 2>$null | Out-Null
    New-Item -ItemType File -Force "$log`_$Stage`_stats.stop" | Out-Null
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
function Tree-Fingerprint {
    # the commit and a hash of every changed or new file: the runs record "<commit>-dirty", and the code must not change during the run
    $files = @(& git status --porcelain | ForEach-Object { $_.Substring(3).Trim('"') } | Sort-Object)
    $text = (& git rev-parse --short HEAD).Trim() + ' ' + (($files | ForEach-Object { if (Test-Path -LiteralPath $_ -PathType Leaf) { "$_ " + (Get-FileHash -LiteralPath $_ -Algorithm SHA256).Hash } else { $_ } }) -join ';')
    return (Get-FileHash -InputStream ([IO.MemoryStream]::new([Text.Encoding]::UTF8.GetBytes($text))) -Algorithm SHA256).Hash
}
function Same-Tree { if ((Tree-Fingerprint) -ne $script:fingerprint) { Stop-All 'the working tree changed since the stage began' } }
function Topics { & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list }
function New-Topic([string]$name) {
    & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $name `
        --partitions 1 --replication-factor 1 --config retention.ms=-1 | Out-Null
    Must "create $name"
}
function End-Offsets([string]$name) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $name)) { $sum += [long]($line.Split(':')[-1]) }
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
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return }
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds
        if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s while waiting for $what" } else { $awake += $step }
        $last = $now
    }
    Stop-All "TIMEOUT waiting for $what"
}
function Start-Spark([string]$container, [string]$driverMemory, [string[]]$arguments, [string]$name) {
    Same-Tree
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $driverMemory
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$name`_out.txt" -RedirectStandardError "$log`_$name`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null
    Say "$name started"
    return $p
}
function Spark-Wait([string]$name, [string[]]$arguments, [int]$timeoutSec) {
    $job = Start-Spark "seismic-p6dacc-$name-$Tag" '896m' $arguments $name
    Wait-Until { $job.HasExited } $timeoutSec $name
    Say "$name exit $($job.ExitCode)"
    if ($job.ExitCode -ne 0) { Stop-All "$name failed" }
}
function Close-Topic([string]$topic, [string]$name) {
    & "$PSScriptRoot\replay.ps1" feed_uc2 --topic $topic --end-of-input *> "$log`_$name`_eoi.txt"
    Must "end of input on $topic"
}
function Foreign([string]$when) {
    $names = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
    $lines = @("foreign containers running: $($names.Count)")
    if ($names.Count) { $lines += & docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' @names }
    $lines | Set-Content "$log`_$Stage`_foreign_$when.txt" -Encoding ascii
    Say ($lines -join '; ')
}
function Stage-Start {
    try {
        Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
        $script:kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
    } catch { $script:kept = $false }
    Add-Type -AssemblyName System.Windows.Forms
    $power = [string][System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
    $script:fingerprint = Tree-Fingerprint
    Say "keep-awake request accepted: $script:kept; power line: $power; stage $Stage tag $Tag; tree $((& git rev-parse --short HEAD).Trim()) fingerprint $script:fingerprint"
    if ($power -ne 'Online' -or -not $script:kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
    Foreign 'start'
}
function Start-Sampler {
    Remove-Item "$log`_$Stage`_stats.stop" -ErrorAction SilentlyContinue
    Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_$Stage`_stats.csv", '-Marker', "$log`_$Stage`_stats.stop", '-MaxSeconds', '7200', '-IntervalSeconds', '2' -WindowStyle Hidden | Out-Null
    $script:since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
}
function Stop-Sampler {
    New-Item -ItemType File -Force "$log`_$Stage`_stats.stop" | Out-Null
    $until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
    $oom = @(& docker events --since $script:since --until $until --filter event=oom 2>$null | Where-Object { $_ })
    @("oom events: $($oom.Count)") | Set-Content "$log`_$Stage`_oom.txt" -Encoding ascii
    Say "oom events: $($oom.Count)"
    Start-Sleep -Seconds 3
    & $py -B scripts\summarize-stats.py "$log`_$Stage`_stats.csv" | Set-Content "$log`_$Stage`_memory.txt" -Encoding ascii
    Say (Get-Content "$log`_$Stage`_memory.txt" -TotalCount 1)
}

# ====================================================================================================== spark
if ($Stage -eq 'spark') {
    Stage-Start
    $existing = Topics
    foreach ($t in $liveTriggers, $boundedTriggers) { if ($existing -contains $t) { Stop-All "$t exists: use a new -Tag" } }
    foreach ($ckpt in "$work/checkpoints/uc1/$liveRun", "$work/checkpoints/uc4/$liveRun", "$work/checkpoints/uc1/$boundedRun", "$work/checkpoints/uc4/$boundedRun", $boundedOut) {
        & $hdfs -Script hdfs-exists.sh -Path $ckpt | Out-Null
        if ($LASTEXITCODE -eq 0) { Stop-All "$ckpt exists: use a new -Tag" }
    }
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
    $before = Get-Content "$log`_seismic_before.txt"
    if (@($before | Where-Object { $_ -like "*part-$liveRun-*" -or $_ -like "*$liveRun*" }).Count) { Stop-All "files of $liveRun exist in /seismic: use a new -Tag" }
    $seis = @($existing | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii
    if ((End-Offsets $wave) -ne $messages) { Stop-All "$wave does not hold $messages messages" }
    & "$PSScriptRoot\replay.ps1" verify_topic --topic $wave --compare /out/replay/p2_dev_dryrun.jsonl *> "$log`_wave_topic.txt"; Must "$wave check"
    & "$PSScriptRoot\replay.ps1" verify_topic --topic $catalog --compare /out/replay/p3_catalog_dryrun.jsonl *> "$log`_catalog_topic.txt"; Must "$catalog check"
    Say 'input topics equal their dry runs'
    Start-Sampler

    # ---------------------------------------------------------------- live, into /seismic
    New-Topic $liveTriggers
    $uc1 = @('uc1_triggers', '--topic', $wave, '--output-root', '/seismic', '--work-root', $work, '--replay-log', $replayLog, '--uc4-features', '--model', $model,
             '--mode', 'live', '--run-id', $liveRun, '--triggers-topic', $liveTriggers, '--stop-at-offset-sum', "$messages", '--live-trigger-seconds', "$Uc1LiveTriggerSeconds")
    $uc4 = @('uc4_magnitude', '--catalog-topic', $catalog, '--model', $model, '--output-root', '/seismic', '--work-root', $work, '--mode', 'live', '--run-id', $liveRun,
             '--triggers-topic', $liveTriggers)
    $job1 = Start-Spark $uc1Name '896m' $uc1 'live_uc1'
    $job2 = Start-Spark $uc4Name $Uc4DriverMemory $uc4 'live_uc4'
    Wait-Until { $job1.HasExited } 1800 'live UC1 to consume the day'
    Say "live UC1 exit $($job1.ExitCode)"
    if ($job1.ExitCode -ne 0) { Stop-All 'live UC1 failed' }
    Close-Topic $liveTriggers 'live'
    $target = (End-Offsets $liveTriggers) + (End-Offsets $catalog)
    Say "trigger topic closed ($(End-Offsets $liveTriggers) messages); the UC2+UC4 job has to reach offset sum $target"
    Wait-Until { $job2.HasExited -or (Consumed "$log`_live_uc4_out.txt") -ge $target } 1200 'the live UC2+UC4 job to read both topics'
    & docker exec $uc4Name touch /tmp/stop | Out-Null
    Wait-Until { $job2.HasExited } 180 'live UC2+UC4 stop'
    Say "live UC2+UC4 exit $($job2.ExitCode), consumed $(Consumed "$log`_live_uc4_out.txt") of $target"
    if ($job2.ExitCode -ne 0) { Stop-All 'live UC2+UC4 failed' }
    Foreign 'after_live'

    # ---------------------------------------------------------------- bounded scratch run, /spike only
    New-Topic $boundedTriggers
    $uc1b = @('uc1_triggers', '--topic', $wave, '--output-root', $boundedOut, '--work-root', $work, '--replay-log', $replayLog, '--uc4-features', '--model', $model,
              '--mode', 'bounded', '--run-id', $boundedRun, '--triggers-topic', $boundedTriggers)
    $job = Start-Spark $uc1Name '896m' $uc1b 'bounded_uc1'
    Wait-Until { $job.HasExited } 1800 'bounded UC1'
    Say "bounded UC1 exit $($job.ExitCode)"
    if ($job.ExitCode -ne 0) { Stop-All 'bounded UC1 failed' }
    Close-Topic $boundedTriggers 'bounded'
    $uc4b = @('uc4_magnitude', '--catalog-topic', $catalog, '--model', $model, '--output-root', $boundedOut, '--work-root', $work, '--mode', 'bounded', '--run-id', $boundedRun,
              '--triggers-topic', $boundedTriggers)
    $job = Start-Spark $uc4Name $Uc4DriverMemory $uc4b 'bounded_uc4'
    Wait-Until { $job.HasExited } 1800 'bounded UC2+UC4'
    Say "bounded UC2+UC4 exit $($job.ExitCode)"
    if ($job.ExitCode -ne 0) { Stop-All 'bounded UC2+UC4 failed' }

    # ---------------------------------------------------------------- one experiment_runs row per run
    Spark-Wait "finalize_$liveRun" @('finalize_run', '--run-id', $liveRun, '--output-root', '/seismic', '--work-root', $work) 600
    Spark-Wait "finalize_$boundedRun" @('finalize_run', '--run-id', $boundedRun, '--output-root', $boundedOut, '--work-root', $work) 600
    Same-Tree
    Foreign 'end'
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_after.txt"; Must 'listing of /seismic after'
    & $hdfs -Script list-hdfs.sh -Path $boundedOut -Out "$log`_bounded_listing.txt"
    $seis = @(Topics | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
    Stop-Sampler
    & "$PSScriptRoot\export-hdfs.ps1" -Path /seismic -Name "p6dacc-$Tag"; Must 'export of /seismic'
    & "$PSScriptRoot\export-hdfs.ps1" -Path $boundedOut -Name "p6dacc-$Tag\bounded"; Must 'export of the bounded run'
    Say "exported to $export\seismic and $export\bounded; next: -Stage hive, then -Stage check (cluster still running: stop it with scripts\compose.ps1 stop)"
    exit 0
}

# ====================================================================================================== hive
if ($Stage -eq 'hive') {
    Stage-Start
    if (Test-Path -LiteralPath "$log`_hive_cgroup_hs2.txt") { Stop-All "the hive stage of tag $Tag ran before" }
    foreach ($c in 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1') {
        if ((& docker inspect $c --format '{{.State.Running}}') -ne 'true') { Stop-All "$c is not running" }
    }
    function Query([string]$tag, [string]$sql) {
        $rows = & "$PSScriptRoot\hive.ps1" -Query $sql
        $rc = $LASTEXITCODE
        @("hive> $sql") + $rows | Set-Content "$log`_hive_$tag.tsv" -Encoding ascii
        if ($rc -ne 0) { Stop-All "query $tag failed (exit $rc): $sql" }
        Say "ok: $tag"
    }
    Start-Sampler
    & "$PSScriptRoot\compose.ps1" start metastore hiveserver2 *> "$log`_hive_start.txt"
    $ok = $false
    foreach ($i in 1..60) {
        if ((& docker inspect $hs2 --format '{{.State.Health.Status}}' 2>$null) -eq 'healthy') { $ok = $true; break }
        Start-Sleep -Seconds 5
    }
    if (-not $ok) { Stop-All 'HiveServer2 did not become healthy' }
    Say 'Hive services are healthy'
    & "$PSScriptRoot\hive-register.ps1" | Set-Content "$log`_hive_register.txt" -Encoding ascii
    if ($LASTEXITCODE -ne 0) { Stop-All 'hive-register.ps1 failed' }
    Say 'serving layer applied, partitions registered'
    Query 'session_zone' 'SET hive.local.time.zone'
    foreach ($t in 'predictions_avro', 'candidates_avro', 'triggers_avro', 'station_health_avro', 'candidate_transitions_avro') { Query "partitions_$t" "SHOW PARTITIONS $t" }
    foreach ($t in 'candidates_avro', 'triggers_avro', 'station_health_avro', 'candidate_transitions_avro') { Query "count_$t" "SELECT run_id, count(*) FROM $t GROUP BY run_id" }
    Query 'count_predictions_avro' 'SELECT run_id, model_name, model_version, count(*), count(DISTINCT entity_id), sum(CASE WHEN alerted THEN 1 ELSE 0 END) FROM predictions_avro GROUP BY run_id, model_name, model_version'
    Query 'count_experiment_runs' "SELECT run_id, run_kind, code_commit, feature_version, model_versions, replay_speed FROM experiment_runs WHERE run_id LIKE 'p6-%'"
    Query 'order_wall' "SELECT count(*), sum(CASE WHEN third_chunk_arrival_wall_ms <= ready_wall_ms AND ready_wall_ms <= emitted_wall_ms THEN 0 ELSE 1 END) FROM predictions_avro WHERE run_id = '$liveRun'"
    Query 'one_row' "SELECT entity_id, features['mean_log_pd'], features['mean_tauc'], features['mean_log_dist'], prediction, alerted, event_ms, from_unixtime(event_ms DIV 1000) FROM predictions_avro WHERE run_id = '$liveRun' ORDER BY event_ms LIMIT 3"
    Query 'joined' "SELECT count(*) FROM predictions_avro p JOIN candidates_avro c ON p.entity_id = c.candidate_id AND c.state = 'PRELIMINARY' AND c.run_id = p.run_id WHERE p.run_id = '$liveRun'"
    Foreign 'end'
    # the only command run inside HiveServer2: one read of its cgroup memory files, at the end of the stage
    $o = foreach ($f in 'memory.current', 'memory.peak', 'memory.max', 'memory.events') { "== $f"; & docker exec $hs2 cat "/sys/fs/cgroup/$f" }
    $o | Set-Content "$log`_hive_cgroup_hs2.txt" -Encoding ascii
    Stop-Sampler
    Say "hive stage done (stop the cluster with scripts\compose.ps1 stop)"
    exit 0
}

# ====================================================================================================== check
if ($Stage -eq 'check') {
    $rc = 0
    $start = '2019-07-06T00:00:00Z'; $end = '2019-07-07T00:00:00Z'
    & $py -B scripts\check_p6b_day.py --export $export --dir seismic --run $liveRun --model conf\models\eew_magnitude.v1.json --out "$log`_check_membership.json" | Out-Null
    Write-Host "membership, features, predictions against v1, UC1/UC2 against Phase 4: exit $LASTEXITCODE"; $rc += $LASTEXITCODE
    & $py -B scripts\check_p6d.py --export $export --live $liveRun --bounded $boundedRun `
        --before "$log`_seismic_before.txt" --after "$log`_seismic_after.txt" --hive-dir out\logs --hive-prefix "$log`_hive_" --out "docs\results\p6d-dev-day-check-$Tag.json"
    Write-Host "live against bounded, append only, experiment_runs, Hive: exit $LASTEXITCODE"; $rc += $LASTEXITCODE
    $scoreOut = "docs\results\p6d-scorer-uc4-$liveRun.json"
    if (Test-Path -LiteralPath $scoreOut) { Write-Host "$scoreOut exists"; exit 2 }
    $json = & $py -B course-assets-v1\scorer\scorer.py --export $export --assets course-assets-v1\data --run-id $liveRun --uc 2,4 --start $start --end $end
    if ($LASTEXITCODE -ne 0) { Write-Host 'scorer failed'; exit 1 }
    [IO.File]::WriteAllText((Join-Path $root $scoreOut), (($json -join "`n") + "`n"), (New-Object Text.UTF8Encoding($false)))
    Write-Host "scorer --uc 2,4 saved to $scoreOut"
    exit $rc
}
