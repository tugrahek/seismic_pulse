# Phase 7c: the UC1 probe. It measures only: no fix, no limit raised, nothing written to /seismic or to seis.* topics.
#   -Session base     flag-off reference: UC1 (UC4 flag) bounded over p6.lat-m71-a.waveform.chunks on the code of 279b7ec
#   -Session flagoff  the same replay on the instrumented code with every instrumentation switch off
#   -Session s1       overhead check (17 messages a batch, 50 batches, no instrumentation), then 17 and 136 messages a batch, 150 batches each
#   -Session s2       500 messages a batch (120 batches) and 1,000 (60 batches)
#   -Session s2b      17 and 1,000 messages a batch (40 and 20 batches) with the Spark event log on HDFS, for the time of every job of a batch
#   -Session s3       5 stations at speed 1: about 5 idle minutes, then 30 minutes of data
#   -Session s4a/s4b  10 and 20 stations (the 5 Dev stations plus the nearest others to the M7.1): the hour is produced at full speed into a new
#                     topic, then 150 batches of 136 messages, to compare with r136 (5 stations)
# Sweeps read the kept scratch topic p6.lat-m71-a.waveform.chunks from the earliest offset in live mode (1 s trigger, a fixed number of
# messages per batch). Run ids p6-p7c-*, topics p6.p7c-*, tables and checkpoints below /spike/phase7/<session>-<Tag>. Instrumentation (off by
# default in the pipeline): --progress-log, SPARK_EXTRA_JAVA_OPTIONS (GC log, native memory tracking), scripts/p7c_sample.py.
# Power watchdog (scripts/p6e-watchdog.ps1) on every wait; an abort kills the job and the producer and stops the cluster. Keep-awake is
# requested; the cluster is stopped (compose stop) at the end of every session. Logs: out/p7c/<session>-<Tag>_*.
#   .\scripts\p7c.ps1 -Session s1 -Tag a
param([Parameter(Mandatory)][ValidateSet('base', 'flagoff', 's1', 's2', 's2b', 's3', 's4a', 's4b')][string]$Session,
      [Parameter(Mandatory)][string]$Tag, [int]$LeadSeconds = 300)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\p7c' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'
$sweepTopic = 'p6.lat-m71-a.waveform.chunks'
$sweepLog = '/out/replay/p6e_m71_a_wave_log.jsonl'
$model = '/work/conf/models/eew_magnitude.v1.json'
$out = "/spike/phase7/$Session-$Tag"
$log = "out\p7c\$Session-$Tag"
$javaOpts = '-Xlog:gc:stdout:uptime -XX:NativeMemoryTracking=summary'
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$script:job = $null; $script:jobName = $null; $script:producer = $null; $script:sampler = $null; $script:marker = $null

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function My-Producers {
    $mine = @()
    foreach ($id in @(& docker ps -q --filter 'ancestor=seismic-replay:1')) {
        $cmd = (& docker inspect $id --format '{{.Config.Cmd}}') -join ' '
        if ($cmd -like '*p6.p7c-*') { $mine += $id }
    }
    return $mine
}
function Stop-Mine {
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null; Say "producer container $id killed" }
    if ($script:jobName) { & docker kill $script:jobName 2>$null | Out-Null }
    if ($script:marker) { New-Item -ItemType File -Force $script:marker | Out-Null }
}
function Stop-All([string]$why) {
    Say "STOPPED, session $Session tag $Tag is aborted: $why"
    Stop-Mine
    & "$PSScriptRoot\compose.ps1" stop *> "$log`_compose_stop.txt"
    Say 'cluster stopped (compose stop)'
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
function Topics { & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list }
function New-Topic([string]$name) {
    & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $name --partitions 1 --replication-factor 1 --config retention.ms=-1 | Out-Null
    Must "create $name"
}
function End-Offsets([string]$name) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $name)) { $sum += [long]($line.Split(':')[-1]) }
    return $sum
}
function Service-State { return @($services | ForEach-Object { "$_ " + (& docker inspect $_ --format '{{.RestartCount}} {{.State.StartedAt}} {{.State.Running}} {{.State.OOMKilled}}') }) }
function Check-Rules([string]$when) {
    $h = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower()
    Say "rules.v1.json SHA-256 $when`: $h"
    if ($h -ne $rulesHash) { Stop-All 'conf/rules.v1.json differs' }
}
function Start-Sampler([string]$name, [string]$detail) {
    $script:marker = "$log`_$name.stop"
    Remove-Item $script:marker -ErrorAction SilentlyContinue
    $a = @('-B', 'scripts\p7c_sample.py', '--out', "$log`_$name`_samples.jsonl", '--marker', $script:marker)
    if ($detail) { $a += '--detail', $detail }
    $script:sampler = Start-Process $py -ArgumentList $a -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_$name`_sampler_out.txt" -RedirectStandardError "$log`_$name`_sampler_err.txt"
}
function Stop-Sampler {
    New-Item -ItemType File -Force $script:marker | Out-Null
    Wait-Until { $script:sampler.HasExited } 60 'the sampler to end'
}
function Start-Uc1([string]$name, [string[]]$arguments, [bool]$instrumented) {
    $script:jobName = "seismic-uc1-p7c-$name-$Tag"
    $env:SPARK_RUN_NAME = $script:jobName; $env:SPARK_DRIVER_MEMORY = '896m'
    if ($instrumented) { $env:SPARK_EXTRA_JAVA_OPTIONS = $javaOpts; $arguments += '--progress-log' }
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1', 'uc1_triggers') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$name`_out.txt" -RedirectStandardError "$log`_$name`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null; $env:SPARK_EXTRA_JAVA_OPTIONS = $null
    $script:job = $p
    Say "$name started (instrumented=$instrumented, container $script:jobName)"
    return $p
}
# one native memory summary of the job's JVM, only while the container has room for the small jcmd JVM
function Nmt([string]$name, [string]$when) {
    $cur = & docker exec $script:jobName cat /sys/fs/cgroup/memory.current 2>$null
    if (-not $cur -or [long]$cur -gt 1900MB) { Say "$name native memory summary at $when skipped (memory.current=$cur)"; return }
    $t = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
    $o = & docker exec $script:jobName jcmd -J-Xmx24m -J-XX:TieredStopAtLevel=1 0 VM.native_memory summary 2>&1
    @("== $when $t") + $o | Add-Content "$log`_$name`_nmt.txt" -Encoding ascii
    # the JVM's mappings, once per summary (read only): tells the allocator's arenas from the rest of the untracked memory
    & docker exec $script:jobName sh -c 'for d in /proc/[0-9]*; do read -r c < $d/comm; [ $c = java ] && cat $d/smaps; done' 2>$null | Set-Content "$log`_$name`_smaps_$when.txt" -Encoding ascii
}
# one sweep run: UC1 live over the kept topic, a fixed number of messages per batch, stopped after the given number of batches
function Sweep([string]$name, [int]$rows, [int]$batches, [bool]$instrumented, [string]$topic = $sweepTopic, [string]$replay = $sweepLog) {
    $run = "p6-p7c-$name-$Tag"; $triggers = "p6.p7c-$name-$Tag.triggers"
    if ((Topics) -contains $triggers) { Stop-All "$triggers exists: use a new -Tag" }
    New-Topic $triggers
    $a = @('--topic', $topic, '--output-root', "$out/$name/tables", '--work-root', "$out/$name/work", '--replay-log', $replay, '--uc4-features', '--model', $model, '--mode', 'live',
           '--run-id', $run, '--triggers-topic', $triggers, '--max-offsets-per-trigger', "$rows", '--stop-at-offset-sum', "$($rows * $batches)", '--live-trigger-seconds', '1')
    $detail = if ($instrumented) { "seismic-uc1-p7c-$name-$Tag" } else { '' }
    Start-Sampler $name $detail
    $job = Start-Uc1 $name $a $instrumented
    if ($instrumented) {
        Wait-Until { $job.HasExited -or (Batches "$log`_$name`_out.txt") -ge [int]($batches / 2) } 900 "$name to reach half of its batches"
        if (-not $job.HasExited) { Nmt $name 'half' }
        Wait-Until { $job.HasExited -or (Batches "$log`_$name`_out.txt") -ge ($batches - 8) } 900 "$name to near its end"
        if (-not $job.HasExited) { Nmt $name 'near-end' }
    }
    Wait-Until { $job.HasExited } 900 "$name to finish"
    Say "$name exit $($job.ExitCode), $(Batches "$log`_$name`_out.txt") batch records"
    Stop-Sampler
    if ($job.ExitCode -ne 0) { Stop-All "$name failed" }
}

# ---------------------------------------------------------------------------------------------- start of a session
try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
$power = Get-PowerLine
$head = (& git rev-parse --short HEAD).Trim()
Say "session $Session tag $Tag; keep-awake accepted: $kept; power line: $power; HEAD $head; origin/main $((& git rev-parse --short origin/main).Trim()); C: free $([math]::Round((Get-PSDrive C).Free / 1GB, 1)) GB"
if ($power -ne 'Online' -or -not $kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
if ($head -ne '279b7ec' -or (& git rev-parse origin/main) -ne (& git rev-parse HEAD)) { Say 'HEAD is not 279b7ec == origin/main: stopped'; exit 3 }
if ((Get-PSDrive C).Free -lt 8GB) { Say 'less than 8 GB free on C: stopped'; exit 3 }
if (Test-Path -LiteralPath "$log`_done.txt") { Say "session $Session tag $Tag ran before: use a new -Tag"; exit 2 }
Check-Rules 'before'
$foreign = @(& docker ps -a --format '{{.Names}} {{.Image}} {{.State}}' | Where-Object { $_ -notmatch '^seismic-' })
Say "foreign containers (listed, not touched): $($foreign.Count) [$($foreign -join '; ')]"
$running = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
Say "foreign containers running: $($running.Count)"
& "$PSScriptRoot\compose.ps1" start namenode datanode kafka *> "$log`_compose_start.txt"; Must 'compose start'
Wait-Until { @($services | Where-Object { (& docker inspect $_ --format '{{.State.Health.Status}}') -ne 'healthy' }).Count -eq 0 } 240 'the services to be healthy'
$before = Service-State
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$seisBefore = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
& $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
& $hdfs -Script hdfs-exists.sh -Path $out | Out-Null
if ($LASTEXITCODE -eq 0) { Stop-All "$out exists: use a new -Tag" }
if ((End-Offsets $sweepTopic) -ne 61200) { Stop-All "$sweepTopic does not hold 61200 messages" }
Say 'services healthy; /seismic listed; the sweep topic holds 61200 messages'

# ---------------------------------------------------------------------------------------------- the session
if ($Session -in 'base', 'flagoff') {
    $run = "p6-p7c-$Session-$Tag"; $triggers = "p6.p7c-$Session-$Tag.triggers"
    if ((Topics) -contains $triggers) { Stop-All "$triggers exists: use a new -Tag" }
    New-Topic $triggers
    $a = @('--topic', $sweepTopic, '--output-root', "$out/tables", '--work-root', "$out/work", '--replay-log', $sweepLog, '--uc4-features', '--model', $model, '--mode', 'bounded',
           '--run-id', $run, '--triggers-topic', $triggers)
    Start-Sampler $Session ''
    $job = Start-Uc1 $Session $a $false
    Wait-Until { $job.HasExited } 900 'the bounded UC1 run'
    Say "$Session exit $($job.ExitCode)"
    Stop-Sampler
    if ($job.ExitCode -ne 0) { Stop-All "$Session failed" }
    & "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p7c-$Session-$Tag"; Must 'export of the run'
}
if ($Session -eq 's1') {
    Sweep 'r17-plain' 17 50 $false
    Sweep 'r17' 17 150 $true
    Sweep 'r136' 136 150 $true
}
if ($Session -eq 's2') {
    Sweep 'r500' 500 120 $true
    Sweep 'r1000' 1000 60 $true
}
if ($Session -eq 's2b') {
    # the event log is switched on by JVM system properties only for this session; it goes to HDFS, not to the container's tmpfs
    $events = "$out/eventlog"
    & $hdfs -Command "hdfs dfs -mkdir -p $events && hdfs dfs -chmod 777 $events" -Out "$log`_mkdir.txt"; Must 'mkdir of the event log folder'
    $javaOpts = "$javaOpts -Dspark.eventLog.enabled=true -Dspark.eventLog.dir=hdfs://$events"
    Sweep 'r17-ev' 17 40 $true
    Sweep 'r1000-ev' 1000 20 $true
    & "$PSScriptRoot\export-hdfs.ps1" -Path $events -Name "p7c-$Session-$Tag-eventlog"; Must 'export of the event log'
}
if ($Session -eq 's3') {
    $name = 'live5'
    $wave = "p6.p7c-$name-$Tag.waveform.chunks"; $triggers = "p6.p7c-$name-$Tag.triggers"; $run = "p6-p7c-$name-$Tag"
    foreach ($t in $wave, $triggers) { if ((Topics) -contains $t) { Stop-All "$t exists: use a new -Tag" } }
    New-Topic $triggers
    $waveLog = "p7c_${name}_${Tag}_wave_log.jsonl"
    if (Test-Path -LiteralPath "out\replay\$waveLog") { Stop-All "out\replay\$waveLog exists: use a new -Tag" }
    $wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) + 1000L * $LeadSeconds
    $script:producer = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_out.txt" -RedirectStandardError "$log`_producer_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', 'dev', '--start', '2019-07-06T02:45:00Z',
        '--end', '2019-07-06T03:15:00Z', '--speed', '1', '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$waveLog"
    $null = $script:producer.Handle
    Say "producer started at speed 1, wall zero $wallZero ($([DateTimeOffset]::FromUnixTimeMilliseconds($wallZero).ToString('HH:mm:ss')) UTC)"
    Wait-Until { (Topics) -contains $wave } 120 'the producer to create its topic'
    $a = @('--topic', $wave, '--output-root', "$out/$name/tables", '--work-root', "$out/$name/work", '--replay-log', "/out/replay/$waveLog", '--uc4-features', '--model', $model, '--mode', 'live',
           '--run-id', $run, '--triggers-topic', $triggers, '--stop-at-offset-sum', '30600', '--live-trigger-seconds', '1')
    Start-Sampler $name "seismic-uc1-p7c-$name-$Tag"
    $job = Start-Uc1 $name $a $true
    Wait-Until { @(ReadLines "$log`_$name`_out.txt" | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 200 'the streaming query'
    Say "UC1 is streaming $([int](($wallZero - [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) / 1000)) s before the replay starts"
    $half = $wallZero + 900000; $nearEnd = $wallZero + 1740000
    Wait-Until { $job.HasExited -or [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() -ge $half } 1600 'the middle of the replay'
    if (-not $job.HasExited) { Nmt $name 'half' }
    Wait-Until { $job.HasExited -or [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() -ge $nearEnd } 1200 'the end of the replay'
    if (-not $job.HasExited) { Nmt $name 'near-end' }
    Wait-Until { $script:producer.HasExited } 600 'the producer to finish'
    Say "producer exit $($script:producer.ExitCode), topic end offsets $(End-Offsets $wave)"
    if ($script:producer.ExitCode -ne 0) { Stop-All 'the producer failed' }
    Wait-Until { $job.HasExited } 600 'UC1 to consume the topic'
    Say "$name exit $($job.ExitCode), $(Batches "$log`_$name`_out.txt") batch records"
    Stop-Sampler
    if ($job.ExitCode -ne 0) { Stop-All 'UC1 failed' }
}

if ($Session -in 's4a', 's4b') {
    $stations = @{ s4a = 'CLC,TOW2,SRT,JRC2,SLA,WRC2,WBM,WCS2,LRL,MPM'; s4b = 'CLC,TOW2,SRT,JRC2,SLA,WRC2,WBM,WCS2,LRL,MPM,CCC,WMF,WBS,DAW,WOR,DTP,WHF,CCA,ISA,CWC' }[$Session]
    $n = @{ s4a = 10; s4b = 20 }[$Session]
    $name = "st$n"; $wave = "p6.p7c-$name-$Tag.waveform.chunks"
    if ((Topics) -contains $wave) { Stop-All "$wave exists: use a new -Tag" }
    $waveLog = "p7c_${name}_${Tag}_wave_log.jsonl"
    if (Test-Path -LiteralPath "out\replay\$waveLog") { Stop-All "out\replay\$waveLog exists: use a new -Tag" }
    $script:producer = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_out.txt" -RedirectStandardError "$log`_producer_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', $stations, '--start', '2019-07-06T02:45:00Z',
        '--end', '2019-07-06T03:45:00Z', '--speed', 'max', '--data-dir', '/cache', '--log', "/out/replay/$waveLog"
    $null = $script:producer.Handle
    Wait-Until { $script:producer.HasExited } 900 'the producer to fill the topic'
    Say "producer exit $($script:producer.ExitCode), $wave holds $(End-Offsets $wave) messages ($n stations)"
    if ($script:producer.ExitCode -ne 0) { Stop-All 'the producer failed' }
    Sweep $name 136 150 $true $wave "/out/replay/$waveLog"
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
