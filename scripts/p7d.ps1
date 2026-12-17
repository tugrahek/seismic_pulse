# Phase 7d: the UC1 fixes ranked in 7c, one configuration per session, measured with the 7c sampler and run settings. Scratch only
# (p6.p7d-* topics, /spike/phase7/p7d-*); nothing is written to /seismic or seis.*.
#   -Kind screen   the 7c sweep (136 messages a batch, 150 batches, the kept 5-station topic) and then a real-speed slice: 2 idle minutes,
#                  12 minutes of data at 5 stations (for the lag, which the prefilled sweep does not show)
#   -Kind live     only the real-speed slice (with -EventLog: the Spark event log on HDFS, to split a batch by its jobs)
#   -Kind gate     the gate run: 5 idle minutes, 30 minutes of data at speed 1, -Stations dev (5) or all (40)
#   -Kind correct  UC1 bounded over the kept topic with the configuration, exported and compared with the 279b7ec replay of 7c (base-b)
# The configuration is given by switches that are off by default: -Arena (MALLOC_ARENA_MAX), -Changelog, -Partitions (needs a fresh
# checkpoint, which every run has), -DriverMem. Power watchdog on every wait, keep-awake, rules hash and /seismic listing before and after,
# OOM and service restarts checked, compose stop at the end. Logs: out/p7d/<Name>-<Tag>_*.
#   .\scripts\p7d.ps1 -Name a2 -Tag a -Kind screen -Arena 2
param([Parameter(Mandatory)][string]$Name, [Parameter(Mandatory)][string]$Tag,
      [Parameter(Mandatory)][ValidateSet('screen', 'live', 'gate', 'correct')][string]$Kind,
      [string]$Arena = '', [switch]$Changelog, [int]$Partitions = 0, [string]$DriverMem = '896m', [ValidateSet('dev', 'all')][string]$Stations = 'dev',
      [switch]$EventLog, [int]$FetchWaitMs = -1)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\p7d' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'
$sweepTopic = 'p6.lat-m71-a.waveform.chunks'
$sweepLog = '/out/replay/p6e_m71_a_wave_log.jsonl'
$model = '/work/conf/models/eew_magnitude.v1.json'
$out = "/spike/phase7/p7d-$Name-$Tag"
$log = "out\p7d\$Name-$Tag"
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$script:job = $null; $script:jobName = $null; $script:producer = $null; $script:sampler = $null; $script:marker = $null

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function My-Producers {
    $mine = @()
    foreach ($id in @(& docker ps -q --filter 'ancestor=seismic-replay:1')) {
        $cmd = (& docker inspect $id --format '{{.Config.Cmd}}') -join ' '
        if ($cmd -like '*p6.p7d-*') { $mine += $id }
    }
    return $mine
}
function Stop-All([string]$why) {
    Say "STOPPED, session $Name tag $Tag is aborted: $why"
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null; Say "producer container $id killed" }
    if ($script:jobName) { & docker kill $script:jobName 2>$null | Out-Null }
    if ($script:marker) { New-Item -ItemType File -Force $script:marker | Out-Null }
    & "$PSScriptRoot\compose.ps1" stop *> "$log`_compose_stop.txt"
    Say 'cluster stopped (compose stop); the partial data of this session is aborted, not evidence'
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date; $lastPower = $last
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return }
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds
        $line = $null
        if (($now - $lastPower).TotalSeconds -ge 30) { $line = Get-PowerLine; $lastPower = $now }
        $verdict = Get-WatchdogVerdict -StepSeconds $step -PowerLine $line
        if ($verdict.Abort) { Stop-All "power watchdog: $($verdict.Reason), while waiting for $what" }
        $awake += $step; $last = $now
    }
    Stop-All "TIMEOUT waiting for $what"
}
function ReadLines([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite')
    try { $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd() } finally { $fs.Dispose() }
    return @($t -split "`r?`n")
}
function Batches([string]$path) { return @(ReadLines $path | Where-Object { $_ -like 'BATCH {*' }).Count }
function Consumed([string]$path) {
    $lines = @(ReadLines $path | Where-Object { $_ -like 'BATCH {*' })
    for ($i = $lines.Count - 1; $i -ge 0; $i--) {
        try { $e = ($lines[$i].Substring(6) | ConvertFrom-Json).end | ConvertFrom-Json } catch { continue }
        $sum = 0
        foreach ($topic in $e.PSObject.Properties) { foreach ($p in $topic.Value.PSObject.Properties) { $sum += [long]$p.Value } }
        return $sum
    }
    return 0
}
function Topics { & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list }
function New-Topic([string]$topic) {
    if ((Topics) -contains $topic) { Stop-All "$topic exists: use a new -Tag" }
    & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $topic --partitions 1 --replication-factor 1 --config retention.ms=-1 | Out-Null
    Must "create $topic"
}
function End-Offsets([string]$topic) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $topic)) { $sum += [long]($line.Split(':')[-1]) }
    return $sum
}
function Dump-Topic([string]$topic, [string]$file) {
    & docker run --rm --memory 512m --network seismic_default -v "$root\scripts:/s:ro" -v "$root\out:/out" seismic-replay:1 python /s/p7c_container.py dump-topic $topic "/out/p7d/$file" 2>&1 | Out-Null
    Must "dump of $topic"
}
function Service-State { return @($services | ForEach-Object { "$_ " + (& docker inspect $_ --format '{{.RestartCount}} {{.State.StartedAt}} {{.State.Running}} {{.State.OOMKilled}}') }) }
function Check-Rules([string]$when) {
    $h = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower()
    Say "rules.v1.json SHA-256 $when`: $h"
    if ($h -ne $rulesHash) { Stop-All 'conf/rules.v1.json differs' }
}
function Start-Sampler([string]$run, [string]$detail) {
    $script:marker = "$log`_$run.stop"
    Remove-Item $script:marker -ErrorAction SilentlyContinue
    $a = @('-B', 'scripts\p7c_sample.py', '--out', "$log`_$run`_samples.jsonl", '--marker', $script:marker)
    if ($detail) { $a += '--detail', $detail }
    $script:sampler = Start-Process $py -ArgumentList $a -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_$run`_sampler_out.txt" -RedirectStandardError "$log`_$run`_sampler_err.txt"
}
function Stop-Sampler {
    New-Item -ItemType File -Force $script:marker | Out-Null
    Wait-Until { $script:sampler.HasExited } 60 'the sampler to end'
}
# the configuration of this session as job arguments and environment of spark-submit.ps1
function Start-Uc1([string]$run, [string[]]$arguments, [string]$javaOpts) {
    if ($Partitions -gt 0) { $arguments += '--shuffle-partitions', "$Partitions" }
    if ($Changelog) { $arguments += '--changelog-checkpointing' }
    if ($FetchWaitMs -ge 0) { $arguments += '--kafka-fetch-max-wait-ms', "$FetchWaitMs" }
    $script:jobName = "seismic-uc1-p7d-$Name-$run-$Tag"
    $env:SPARK_RUN_NAME = $script:jobName; $env:SPARK_DRIVER_MEMORY = $DriverMem; $env:SPARK_MALLOC_ARENA_MAX = $Arena; $env:SPARK_EXTRA_JAVA_OPTIONS = $javaOpts
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1', 'uc1_triggers') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$run`_out.txt" -RedirectStandardError "$log`_$run`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null; $env:SPARK_MALLOC_ARENA_MAX = $null; $env:SPARK_EXTRA_JAVA_OPTIONS = $null
    $script:job = $p
    Say "$run started (container $script:jobName)"
    return $p
}
$gcOpts = '-Xlog:gc:stdout:uptime -XX:NativeMemoryTracking=summary'
function Nmt([string]$run, [string]$when) {
    $cur = & docker exec $script:jobName cat /sys/fs/cgroup/memory.current 2>$null
    if (-not $cur -or [long]$cur -gt 1900MB) { Say "$run native memory summary at $when skipped (memory.current=$cur)"; return }
    $t = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
    $o = & docker exec $script:jobName jcmd -J-Xmx24m -J-XX:TieredStopAtLevel=1 0 VM.native_memory summary 2>&1
    @("== $when $t") + $o | Add-Content "$log`_$run`_nmt.txt" -Encoding ascii
    & docker exec $script:jobName sh -c 'for d in /proc/[0-9]*; do read -r c < $d/comm; [ $c = java ] && cat $d/smaps; done' 2>$null | Set-Content "$log`_$run`_smaps_$when.txt" -Encoding ascii
}

# the 7c sweep: 136 messages a batch, 150 batches, the kept topic
function Run-Sweep {
    $run = 'r136'; $triggers = "p6.p7d-$Name-$run-$Tag.triggers"
    New-Topic $triggers
    $a = @('--topic', $sweepTopic, '--output-root', "$out/$run/tables", '--work-root', "$out/$run/work", '--replay-log', $sweepLog, '--uc4-features', '--model', $model, '--mode', 'live',
           '--run-id', "p6-p7d-$Name-$run-$Tag", '--triggers-topic', $triggers, '--max-offsets-per-trigger', '136', '--stop-at-offset-sum', '20400', '--live-trigger-seconds', '1', '--progress-log')
    Start-Sampler $run "seismic-uc1-p7d-$Name-$run-$Tag"
    $job = Start-Uc1 $run $a $gcOpts
    Wait-Until { $job.HasExited -or (Batches "$log`_$run`_out.txt") -ge 75 } 900 'the sweep to reach half of its batches'
    if (-not $job.HasExited) { Nmt $run 'half' }
    Wait-Until { $job.HasExited -or (Batches "$log`_$run`_out.txt") -ge 142 } 900 'the sweep to near its end'
    if (-not $job.HasExited) { Nmt $run 'near-end' }
    Wait-Until { $job.HasExited } 900 'the sweep to finish'
    Say "$run exit $($job.ExitCode), $(Batches "$log`_$run`_out.txt") batch records"
    Stop-Sampler
    if ($job.ExitCode -ne 0) { Stop-All "$run failed" }
}

# a real-speed slice: the producer paces <Minutes> of the hour from 02:45 at speed 1; UC1 runs from before the data to the end of the topic
function Run-Live([string]$run, [int]$minutes, [int]$lead) {
    $wave = "p6.p7d-$Name-$run-$Tag.waveform.chunks"; $triggers = "p6.p7d-$Name-$run-$Tag.triggers"
    if ((Topics) -contains $wave) { Stop-All "$wave exists: use a new -Tag" }
    New-Topic $triggers
    $waveLog = "p7d_${Name}_${run}_${Tag}_wave_log.jsonl"
    if (Test-Path -LiteralPath "out\replay\$waveLog") { Stop-All "out\replay\$waveLog exists: use a new -Tag" }
    $wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) + 1000L * $lead
    $endUtc = ([DateTime]::Parse('2019-07-06T02:45:00Z').ToUniversalTime().AddMinutes($minutes)).ToString('yyyy-MM-ddTHH:mm:ssZ')
    $script:producer = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_$run`_producer_out.txt" -RedirectStandardError "$log`_$run`_producer_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', $Stations, '--start', '2019-07-06T02:45:00Z',
        '--end', $endUtc, '--speed', '1', '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$waveLog"
    $null = $script:producer.Handle
    Say "producer started at speed 1 ($Stations stations, $minutes min), wall zero $([DateTimeOffset]::FromUnixTimeMilliseconds($wallZero).ToString('HH:mm:ss')) UTC"
    Wait-Until { (Topics) -contains $wave } 120 'the producer to create its topic'
    $a = @('--topic', $wave, '--output-root', "$out/$run/tables", '--work-root', "$out/$run/work", '--replay-log', "/out/replay/$waveLog", '--uc4-features', '--model', $model, '--mode', 'live',
           '--run-id', "p6-p7d-$Name-$run-$Tag", '--triggers-topic', $triggers, '--live-trigger-seconds', '1', '--progress-log')
    $opts = $gcOpts
    if ($EventLog) {
        $events = "$out/eventlog"
        & $hdfs -Command "hdfs dfs -mkdir -p $events && hdfs dfs -chmod 777 $events" -Out "$log`_mkdir.txt"; Must 'mkdir of the event log folder'
        $opts = "$gcOpts -Dspark.eventLog.enabled=true -Dspark.eventLog.dir=hdfs://$events"
    }
    Start-Sampler $run "seismic-uc1-p7d-$Name-$run-$Tag"
    $job = Start-Uc1 $run $a $opts
    Wait-Until { @(ReadLines "$log`_$run`_out.txt" | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 200 'the streaming query'
    Say "UC1 is streaming $([int](($wallZero - [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) / 1000)) s before the replay starts"
    if ([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() -ge $wallZero) { Stop-All 'UC1 was not streaming before the replay began' }
    $half = $wallZero + 30000L * $minutes; $nearEnd = $wallZero + 60000L * $minutes - 60000L
    Wait-Until { $job.HasExited -or [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() -ge $half } 1800 'the middle of the replay'
    if (-not $job.HasExited) { Nmt $run 'half' }
    Wait-Until { $job.HasExited -or [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() -ge $nearEnd } 1800 'the end of the replay'
    if (-not $job.HasExited) { Nmt $run 'near-end' }
    Wait-Until { $script:producer.HasExited } 600 'the producer to finish'
    $total = End-Offsets $wave
    Say "producer exit $($script:producer.ExitCode), topic end offsets $total"
    if ($script:producer.ExitCode -ne 0) { Stop-All 'the producer failed' }
    Wait-Until { $job.HasExited -or (Consumed "$log`_$run`_out.txt") -ge $total } 600 'UC1 to consume the topic'
    if (-not $job.HasExited) { & docker exec $script:jobName touch /tmp/stop | Out-Null }
    Wait-Until { $job.HasExited } 400 'UC1 to stop'
    Say "$run exit $($job.ExitCode), consumed $(Consumed "$log`_$run`_out.txt") of $total, $(Batches "$log`_$run`_out.txt") batch records"
    Stop-Sampler
    if ($job.ExitCode -ne 0) { Stop-All 'UC1 failed' }
    Dump-Topic $triggers "$Name-$Tag`_$run`_triggers.jsonl"
    if ($EventLog) { & "$PSScriptRoot\export-hdfs.ps1" -Path "$out/eventlog" -Name "p7d-$Name-$Tag-eventlog"; Must 'export of the event log' }
}

# ---------------------------------------------------------------------------------------------- start of a session
try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
$power = Get-PowerLine
$head = (& git rev-parse --short HEAD).Trim()
$free = [math]::Round((Get-PSDrive C).Free / 1GB, 1)
Say "session $Name tag $Tag kind $Kind (arena='$Arena' changelog=$Changelog partitions=$Partitions driver=$DriverMem stations=$Stations fetchwait=$FetchWaitMs); keep-awake: $kept; power: $power; HEAD $head; origin/main $((& git rev-parse --short origin/main).Trim()); C: free $free GB"
Say "tree: $((& git status --porcelain) -join '; ')"
if ($power -ne 'Online' -or -not $kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
if ($head -ne '0922dd6' -or (& git rev-parse origin/main) -ne (& git rev-parse HEAD)) { Say 'HEAD is not 0922dd6 == origin/main: stopped'; exit 3 }
if ($free -lt 8) { Say 'less than 8 GB free on C: stopped'; exit 3 }
if (Test-Path -LiteralPath "$log`_events.txt") { if (@(Get-Content "$log`_events.txt").Count -gt 3) { Say "session $Name tag $Tag ran before: use a new -Tag"; exit 2 } }
Check-Rules 'before'
$foreign = @(& docker ps -a --format '{{.Names}} {{.Image}} {{.State}}' | Where-Object { $_ -notmatch '^seismic-' })
Say "foreign containers (listed, not touched): $($foreign.Count) [$($foreign -join '; ')]"
& "$PSScriptRoot\compose.ps1" start namenode datanode kafka *> "$log`_compose_start.txt"; Must 'compose start'
Wait-Until { @($services | Where-Object { (& docker inspect $_ --format '{{.State.Health.Status}}') -ne 'healthy' }).Count -eq 0 } 240 'the services to be healthy'
$before = Service-State
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$seisBefore = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
& $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
& $hdfs -Script hdfs-exists.sh -Path $out | Out-Null
if ($LASTEXITCODE -eq 0) { Stop-All "$out exists: use a new -Tag" }
Say 'services healthy; /seismic listed'

# ---------------------------------------------------------------------------------------------- the session
if ($Kind -eq 'screen') {
    if ((End-Offsets $sweepTopic) -ne 61200) { Stop-All "$sweepTopic does not hold 61200 messages" }
    Run-Sweep
    Run-Live 'live' 12 150
}
if ($Kind -eq 'live') {
    # the 7c real-speed run keeps its trigger topic: its lag is computed from it beside this session's
    if ($Name -eq 'l0') { Dump-Topic 'p6.p7c-live5-a.triggers' "7c-live5_triggers.jsonl" }
    Run-Live 'live' 12 150
    # disk facts for the 7e/7g estimates (read only)
    $d = @(& docker exec seismic-kafka-1 sh -c 'df -k /var/lib/kafka/data; du -sk /var/lib/kafka/data/p6.p7c-st20-a.waveform.chunks-* /var/lib/kafka/data/p6.p7c-st10-a.waveform.chunks-* 2>/dev/null' 2>&1)
    $d | Set-Content "$log`_kafka_disk.txt" -Encoding ascii
}
if ($Kind -eq 'gate') {
    Run-Live 'live' 30 330
}
if ($Kind -eq 'correct') {
    $run = 'bounded'; $triggers = "p6.p7d-$Name-$run-$Tag.triggers"
    if ((End-Offsets $sweepTopic) -ne 61200) { Stop-All "$sweepTopic does not hold 61200 messages" }
    New-Topic $triggers
    $a = @('--topic', $sweepTopic, '--output-root', "$out/tables", '--work-root', "$out/work", '--replay-log', $sweepLog, '--uc4-features', '--model', $model, '--mode', 'bounded',
           '--run-id', "p6-p7d-$Name-$run-$Tag", '--triggers-topic', $triggers)
    Start-Sampler $run ''
    $job = Start-Uc1 $run $a ''
    Wait-Until { $job.HasExited } 900 'the bounded run'
    Say "$run exit $($job.ExitCode)"
    Stop-Sampler
    if ($job.ExitCode -ne 0) { Stop-All 'the bounded run failed' }
    & "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p7d-$Name-$Tag"; Must 'export of the run'
    Dump-Topic $triggers "$Name-$Tag`_triggers.jsonl"
    & $py -B scripts\p7c_flagoff.py --base out\export\p7c-base-b --base-topic out\p7c\base_triggers.jsonl --off "out\export\p7d-$Name-$Tag" --off-topic "out\p7d\$Name-$Tag`_triggers.jsonl" --out "out\p7d\$Name-$Tag`_compare.json" | Out-Null
    Say "rows equal to the 279b7ec replay: $($LASTEXITCODE -eq 0)"
}

# ---------------------------------------------------------------------------------------------- end of a session
$after = Service-State
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ }).Count
Say "oom events: $oom"
if (Compare-Object $before $after) { Say "SERVICE STATE CHANGED: $($before -join ' | ') -> $($after -join ' | ')"; Stop-All 'a service restarted' }
if ($oom -ne 0) { Stop-All 'an OOM event occurred' }
Say 'no service restart'
& $hdfs -Script list-seismic.sh -Out "$log`_seismic_after.txt"; Must 'listing of /seismic after'
$same = -not (Compare-Object (Get-Content "$log`_seismic_before.txt") (Get-Content "$log`_seismic_after.txt"))
Say "/seismic listing identical: $same; seis.* topics before $seisBefore, after $(@(Topics | Where-Object { $_ -like 'seis.*' }).Count)"
if (-not $same) { Stop-All '/seismic changed' }
Check-Rules 'after'
& "$PSScriptRoot\compose.ps1" stop *> "$log`_compose_stop.txt"
Say 'cluster stopped (compose stop); session done'
Set-Content "$log`_done.txt" 'done' -Encoding ascii
exit 0
