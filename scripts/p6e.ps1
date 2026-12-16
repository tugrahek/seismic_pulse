# Phase 6e: the two real-speed latency windows of UC4 (model eew_magnitude v1, no training, no tuning). One window and one tag per call:
#   -Window m71   2019-07-06 02:45-03:45 UTC (the M7.1 at 03:19:53), run ids p6-lat-m71-<Tag> (live, into /seismic) and p6-latb-m71-<Tag> (bounded, /spike)
#   -Window m64   2019-07-04 17:00-18:00 UTC (the M6.4 at 17:33:49), run ids p6-lat-m64-<Tag> and p6-latb-m64-<Tag>
# Stages:
#   -Stage spark  the waveform producer and the catalog producer at --speed 1 with one shared --wall-zero into new scratch topics
#                 (p6.lat-<Window>-<Tag>.waveform.chunks, .catalog.feed); UC1 (--uc4-features) and the UC2+UC4 job live with a 1 s micro-batch
#                 interval, writing to /seismic (append only, the idempotent foreachBatch writer, one run id for UC1+UC2+UC4); when the replay has ended and
#                 UC1 has read every message, the trigger topic is closed and the UC2+UC4 job drains it. Then the same inputs bounded as a scratch run
#                 under /spike/phase6/p6e-bounded-<Window>-<Tag>; finalize_run for both; listings of /seismic before and after; exports.
#   -Stage hive   the serving layer for the live run (hive-register.ps1, UTC session, throwaway client containers); HiveServer2's cgroup files are read
#                 once, at the end.
#   -Stage check  host checks (scripts/check_p6e.py, scripts/check_p6d.py) and the course scorer for the live run (--uc 2,4, saved in docs/results).
#   -Stage selftest  only the watchdog, on simulated input (P6E_SIMULATE=offline or gap): proves that the abort path runs, touches no data.
# Power watchdog (scripts/p6e-watchdog.ps1): every waiting loop polls once a second, reads the power line every 30 s and aborts the stage on
# Offline or on a gap of more than 60 s between two polls: the producers and the jobs of this stage are killed, the listing of /seismic and the
# topic offsets are recorded, the cluster is stopped (compose stop) and the reason is written to the stage log. A run is never continued after a gap.
# Nothing is written to seis.* topics. The tree is not committed (6e stops before git): the runs record "<commit>-dirty", and the script stops
# when the tree changes between the first job and the last. A repetition needs a new -Tag (run ids, topics and checkpoints are never reused).
# Standby freezes the containers and a paused replay would corrupt the latency: keep-awake is requested and the script stops on battery power.
# No docker exec into the NameNode; HDFS commands run in throwaway client containers. The events file is only written by this script: do not
# tail it while the stage runs. Logs: out/logs/p6e_<Tag>_<Window>_*.
#   .\scripts\p6e.ps1 -Tag a -Window m71 -Stage spark
param([Parameter(Mandatory)][string]$Tag, [Parameter(Mandatory)][ValidateSet('m71', 'm64')][string]$Window,
      [Parameter(Mandatory)][ValidateSet('spark', 'hive', 'check', 'selftest')][string]$Stage,
      [string]$Uc4DriverMemory = '768m', [int]$LiveTriggerSeconds = 1, [int]$LeadSeconds = 300)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', 'docs\results' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$W = @{ m71 = @{ start = '2019-07-06T02:45:00Z'; end = '2019-07-06T03:45:00Z'; catStart = '2019-07-06T00:45:00Z' }
        m64 = @{ start = '2019-07-04T17:00:00Z'; end = '2019-07-04T18:00:00Z'; catStart = '2019-07-04T15:00:00Z' } }[$Window]
$start = $W.start; $end = $W.end
$messages = 61200                       # the waveform dry run of both windows: 18,000 chunks and 43,200 heartbeats
$wave = "p6.lat-$Window-$Tag.waveform.chunks"; $catalog = "p6.lat-$Window-$Tag.catalog.feed"
$liveRun = "p6-lat-$Window-$Tag"; $boundedRun = "p6-latb-$Window-$Tag"
$liveTriggers = "p6.lat-$Window-$Tag.live.triggers"; $boundedTriggers = "p6.lat-$Window-$Tag.bounded.triggers"
$work = '/spike/phase6'
$boundedOut = "/spike/phase6/p6e-bounded-$Window-$Tag"
$waveLog = "p6e_${Window}_${Tag}_wave_log.jsonl"; $catLog = "p6e_${Window}_${Tag}_cat_log.jsonl"
$replayLog = "/out/replay/$waveLog"
$model = '/work/conf/models/eew_magnitude.v1.json'
$uc1Name = "seismic-uc1-p6e-$Window-$Tag"; $uc4Name = "seismic-uc4-p6e-$Window-$Tag"
$log = "out\logs\p6e_$Tag`_$Window"
$export = "out\export\p6e-$Tag-$Window"
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$hs2 = 'seismic-hiveserver2-1'

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
$script:beforeIds = @()
function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_$Stage`_events.txt" $l -Encoding ascii }
function My-Producers {
    # the replay containers of this stage: those whose command names one of this window's topics (other sessions run the same image)
    $mine = @()
    foreach ($id in @(& docker ps -q --filter 'ancestor=seismic-replay:1')) {
        $cmd = (& docker inspect $id --format '{{.Config.Cmd}}') -join ' '
        if ($cmd -like "*$wave*" -or $cmd -like "*$catalog*") { $mine += $id }
    }
    return $mine
}
function Stop-All([string]$why) {
    Say $why
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null }
    & docker kill $uc1Name $uc4Name 2>$null | Out-Null
    New-Item -ItemType File -Force "$log`_$Stage`_stats.stop" | Out-Null
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
function Tree-Fingerprint {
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
    $e = ($last.Substring(6) | ConvertFrom-Json).end | ConvertFrom-Json
    $sum = 0
    foreach ($topic in $e.PSObject.Properties) { foreach ($p in $topic.Value.PSObject.Properties) { $sum += [long]$p.Value } }
    return $sum
}
function Abort-Stage([string]$reason) {
    Say "ABORT by the power watchdog: $reason"
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null; Say "producer container $id killed" }
    & docker kill $uc1Name $uc4Name 2>$null | Out-Null
    New-Item -ItemType File -Force "$log`_$Stage`_stats.stop" | Out-Null
    if ($Stage -ne 'selftest') {
        # what was written, for the report: the files of /seismic and the offsets of this window's topics (the cluster is still up)
        & $hdfs -Script list-seismic.sh -Out "$log`_abort_seismic_listing.txt" 2>$null
        $lines = foreach ($t in $wave, $catalog, $liveTriggers) { "$t end offsets: $(End-Offsets $t)" }
        $lines | Set-Content "$log`_abort_topics.txt" -Encoding ascii
        Say ($lines -join '; ')
    }
    & "$PSScriptRoot\compose.ps1" stop *> "$log`_abort_compose_stop.txt"
    Say "cluster stopped (compose stop); the run $liveRun is aborted and is not continued"
    exit 4
}
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    # the timeout counts awake time only; every poll is watched: Offline power or a gap of more than 60 s between two polls aborts the stage
    $awake = 0.0; $last = Get-Date; $lastPower = $last; $polls = 0
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return }
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds; $polls++
        $line = $null
        if (($now - $lastPower).TotalSeconds -ge 30) { $line = Get-PowerLine; $lastPower = $now }
        if ($Stage -eq 'selftest' -and $env:P6E_SIMULATE -and $polls -ge 5) {
            if ($env:P6E_SIMULATE -eq 'gap') { $step = 120 }
            if ($env:P6E_SIMULATE -eq 'offline') { $line = 'Offline' }
        }
        $verdict = Get-WatchdogVerdict -StepSeconds $step -PowerLine $line
        if ($verdict.Abort) { Abort-Stage "$($verdict.Reason), while waiting for $what" }
        $awake += $step; $last = $now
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
    $job = Start-Spark "seismic-p6e-$name-$Tag" '896m' $arguments $name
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
    Say "keep-awake request accepted: $script:kept; power line: $power; stage $Stage window $Window tag $Tag; tree $((& git rev-parse --short HEAD).Trim()) fingerprint $script:fingerprint"
    if ($power -ne 'Online' -or -not $script:kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
    Foreign 'start'
}
function Power-Online { Add-Type -AssemblyName System.Windows.Forms; return ([string][System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus) -eq 'Online' }
function Start-Sampler {
    Remove-Item "$log`_$Stage`_stats.stop" -ErrorAction SilentlyContinue
    Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_$Stage`_stats.csv", '-Marker', "$log`_$Stage`_stats.stop", '-MaxSeconds', '9000', '-IntervalSeconds', '2' -WindowStyle Hidden | Out-Null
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
function Replay-Containers { return @(& docker ps -q --filter 'ancestor=seismic-replay:1') }

# ====================================================================================================== selftest
if ($Stage -eq 'selftest') {
    if (-not $env:P6E_SIMULATE) { Say 'set P6E_SIMULATE=offline or gap'; exit 2 }
    Say "selftest: simulating '$($env:P6E_SIMULATE)' after 5 polls of the waiting loop"
    Wait-Until { $false } 120 'a condition that never holds (selftest)'
    Say 'selftest: the watchdog did not fire'
    exit 1
}

# ====================================================================================================== spark
if ($Stage -eq 'spark') {
    Stage-Start
    $existing = Topics
    foreach ($t in $wave, $catalog, $liveTriggers, $boundedTriggers) { if ($existing -contains $t) { Stop-All "$t exists: use a new -Tag" } }
    foreach ($f in $waveLog, $catLog) { if (Test-Path -LiteralPath "out\replay\$f") { Stop-All "out\replay\$f exists: use a new -Tag" } }
    foreach ($ckpt in "$work/checkpoints/uc1/$liveRun", "$work/checkpoints/uc4/$liveRun", "$work/checkpoints/uc1/$boundedRun", "$work/checkpoints/uc4/$boundedRun", $boundedOut) {
        & $hdfs -Script hdfs-exists.sh -Path $ckpt | Out-Null
        if ($LASTEXITCODE -eq 0) { Stop-All "$ckpt exists: use a new -Tag" }
    }
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
    $before = Get-Content "$log`_seismic_before.txt"
    if (@($before | Where-Object { $_ -like "*$liveRun*" }).Count) { Stop-All "files of $liveRun exist in /seismic: use a new -Tag" }
    $seis = @($existing | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii
    Start-Sampler
    New-Topic $liveTriggers

    # ---------------------------------------------------------------- live at speed 1, into /seismic
    # One wall zero for both producers: event time <start> goes out at that wall time, so the replay offset is wall_zero - start.
    $wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) + 1000L * $LeadSeconds
    $beforeIds = Replay-Containers
    $pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_wave_out.txt" -RedirectStandardError "$log`_producer_wave_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', 'dev', '--start', $start, '--end', $end,
        '--speed', '1', '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', $replayLog
    $pc = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_cat_out.txt" -RedirectStandardError "$log`_producer_cat_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'catalog', $catalog, '--bootstrap', 'kafka:19092', '--start', $W.catStart, '--end', $end,
        '--align-at', $start, '--pace-until', $end, '--speed', '1', '--wall-zero', "$wallZero", '--log', "/out/replay/$catLog"
    $null = $pw.Handle; $null = $pc.Handle
    Say "producers started at speed 1, wall zero $wallZero ($([DateTimeOffset]::FromUnixTimeMilliseconds($wallZero).ToString('HH:mm:ss')) UTC): $start to $end into $wave and $catalog"
    Wait-Until { ((Topics) -contains $wave) -and ((Topics) -contains $catalog) } 120 'the producers to create their topics'
    Say "producer containers: $(@(My-Producers) -join ' ')"
    $uc1 = @('uc1_triggers', '--topic', $wave, '--output-root', '/seismic', '--work-root', $work, '--replay-log', $replayLog, '--uc4-features', '--model', $model,
             '--mode', 'live', '--run-id', $liveRun, '--triggers-topic', $liveTriggers, '--stop-at-offset-sum', "$messages", '--live-trigger-seconds', "$LiveTriggerSeconds")
    $uc4 = @('uc4_magnitude', '--catalog-topic', $catalog, '--model', $model, '--output-root', '/seismic', '--work-root', $work, '--mode', 'live', '--run-id', $liveRun,
             '--triggers-topic', $liveTriggers, '--live-trigger-seconds', "$LiveTriggerSeconds")
    $job1 = Start-Spark $uc1Name '896m' $uc1 'live_uc1'
    $job2 = Start-Spark $uc4Name $Uc4DriverMemory $uc4 'live_uc4'
    $nowMs = { [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) }
    Wait-Until { @(ReadLines "$log`_live_uc1_out.txt" | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 200 'the streaming query of live UC1'
    Say "live UC1 is streaming $([int](($wallZero - (& $nowMs)) / 1000)) s before the replay starts"
    Wait-Until { @(ReadLines "$log`_live_uc4_out.txt" | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 200 'the streaming query of the live UC2+UC4 job'
    Say "live UC2+UC4 is streaming $([int](($wallZero - (& $nowMs)) / 1000)) s before the replay starts"
    if ((& $nowMs) -ge $wallZero) { Stop-All 'a job was not streaming before the replay began: the latency of this window would include a backlog' }
    Wait-Until { $pw.HasExited -and $pc.HasExited } 4800 'the producers to finish the hour'
    Say "producers finished (waveform exit $($pw.ExitCode), catalog exit $($pc.ExitCode))"
    if ($pw.ExitCode -ne 0 -or $pc.ExitCode -ne 0) { Stop-All 'a producer failed' }
    if (-not (Power-Online)) { Say 'WARNING: the power line was Offline at the end of the replay' }
    Wait-Until { $job1.HasExited } 600 'live UC1 to consume the topic'
    Say "live UC1 exit $($job1.ExitCode)"
    if ($job1.ExitCode -ne 0) { Stop-All 'live UC1 failed' }
    Close-Topic $liveTriggers 'live'
    $target = (End-Offsets $liveTriggers) + (End-Offsets $catalog)
    Say "trigger topic closed ($(End-Offsets $liveTriggers) messages); the UC2+UC4 job has to reach offset sum $target"
    Wait-Until { $job2.HasExited -or (Consumed "$log`_live_uc4_out.txt") -ge $target } 600 'the live UC2+UC4 job to read both topics'
    & docker exec $uc4Name touch /tmp/stop | Out-Null
    Wait-Until { $job2.HasExited } 180 'live UC2+UC4 stop'
    Say "live UC2+UC4 exit $($job2.ExitCode), consumed $(Consumed "$log`_live_uc4_out.txt") of $target"
    if ($job2.ExitCode -ne 0) { Stop-All 'live UC2+UC4 failed' }
    Foreign 'after_live'
    if ((End-Offsets $wave) -ne $messages) { Stop-All "$wave holds $(End-Offsets $wave) messages, not $messages" }
    & "$PSScriptRoot\replay.ps1" verify_topic --topic $wave --compare "/out/replay/p6e_${Window}_wave_dryrun.jsonl" *> "$log`_wave_topic.txt"; Must "$wave check"
    & "$PSScriptRoot\replay.ps1" verify_topic --topic $catalog --compare "/out/replay/p6e_${Window}_cat_dryrun.jsonl" *> "$log`_catalog_topic.txt"; Must "$catalog check"
    Say 'the scratch input topics equal their producer dry runs'

    # ---------------------------------------------------------------- bounded scratch run on the same inputs, /spike only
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
    & "$PSScriptRoot\export-hdfs.ps1" -Path /seismic -Name "p6e-$Tag-$Window"; Must 'export of /seismic'
    & "$PSScriptRoot\export-hdfs.ps1" -Path $boundedOut -Name "p6e-$Tag-$Window\bounded"; Must 'export of the bounded run'
    Say "exported to $export\seismic and $export\bounded; next: -Stage hive, then -Stage check (cluster still running: stop it with scripts\compose.ps1 stop)"
    exit 0
}

# ====================================================================================================== hive
if ($Stage -eq 'hive') {
    Stage-Start
    if (Test-Path -LiteralPath "$log`_hive_cgroup_hs2.txt") { Stop-All "the hive stage of window $Window tag $Tag ran before" }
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
    Say "hive stage done (stop Hive with scripts\compose.ps1 stop metastore hiveserver2 before the next Spark stage)"
    exit 0
}

# ====================================================================================================== check
if ($Stage -eq 'check') {
    $rc = 0
    $own = "out\p6e\$Window"
    & $py -B scripts\check_p6e.py --export $export --live $liveRun --bounded $boundedRun --features "$own\dev_day_features.jsonl" --triggers "$own\dev_day_triggers.jsonl" `
        --model conf\models\eew_magnitude.v1.json --start $start --end $end --out "docs\results\p6e-$Window-$Tag-latency.json" | Out-Null
    Write-Host "membership, features, predictions against v1, UC1 against the offline pass, latency analysis: exit $LASTEXITCODE"; $rc += $LASTEXITCODE
    & $py -B scripts\check_p6d.py --export $export --live $liveRun --bounded $boundedRun `
        --before "$log`_seismic_before.txt" --after "$log`_seismic_after.txt" --hive-dir out\logs --hive-prefix "$log`_hive_" --out "docs\results\p6e-$Window-$Tag-check.json" | Out-Null
    Write-Host "live against bounded, append only, experiment_runs, Hive: exit $LASTEXITCODE"; $rc += $LASTEXITCODE
    $scoreOut = "docs\results\p6e-scorer-$liveRun.json"
    if (Test-Path -LiteralPath $scoreOut) { Write-Host "$scoreOut exists"; exit 2 }
    $json = & $py -B course-assets-v1\scorer\scorer.py --export $export --assets course-assets-v1\data --run-id $liveRun --uc 2,4 --start $start --end $end
    if ($LASTEXITCODE -ne 0) { Write-Host 'scorer failed'; exit 1 }
    [IO.File]::WriteAllText((Join-Path $root $scoreOut), (($json -join "`n") + "`n"), (New-Object Text.UTF8Encoding($false)))
    Write-Host "scorer --uc 2,4 saved to $scoreOut"
    exit $rc
}
