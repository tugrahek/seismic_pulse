# Phase 7e: the UC1 fetch wait as a default (replay proof), and the 40-station measurements with the new defaults. Scratch only
# (p6.p7e-* topics, /spike/phase7/p7e-*); nothing is written to /seismic or seis.*.
#   -Kind correct  UC1 bounded over the kept 5-station topic with NO switches (the defaults of the code), exported and compared with the 279b7ec
#                  replay of 7c (base-b): same rows, run id and wall-clock columns excluded
#   -Kind tp       throughput at 40 stations: -Hours hours from -From (default the hour 2019-07-06 02:45-03:45) and the catalog produced at --speed max into scratch topics, then UC1
#                  bounded, UC2+UC4 bounded on its triggers (the chain), and UC1 live (1 s trigger, drained from the earliest offset)
#   -Kind gate     the chain at real speed (speed 1), 40 stations, -Minutes of data from -From (default 2019-07-06 02:55, so that the window holds the hour boundary of
#                  03:00 and the M7.1 at 03:19:53) after about 5 idle minutes: UC1
#                  (--uc4-features) and the UC2+UC4 job live on a shared wall zero, as in 6e, output below /spike
# Power watchdog on every wait, keep-awake, rules hash and /seismic listing before and after, OOM and service restarts checked, compose stop at
# the end. Logs: out/p7e/<Name>-<Tag>_*.
#   .\scripts\p7e.ps1 -Name tp -Tag a -Kind tp
param([Parameter(Mandatory)][string]$Name, [Parameter(Mandatory)][string]$Tag,
      [Parameter(Mandatory)][ValidateSet('correct', 'tp', 'gate')][string]$Kind,
      [int]$Minutes = 30, [int]$LeadSeconds = 300, [string]$From = '', [int]$Hours = 1)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\p7e' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'
$expectedHead = '1ad7c57'
$sweepTopic = 'p6.lat-m71-a.waveform.chunks'
$sweepLog = '/out/replay/p6e_m71_a_wave_log.jsonl'
$model = '/work/conf/models/eew_magnitude.v1.json'
$out = "/spike/phase7/p7e-$Name-$Tag"
$log = "out\p7e\$Name-$Tag"
$wave = "p6.p7e-$Name-$Tag.waveform.chunks"; $catalog = "p6.p7e-$Name-$Tag.catalog.feed"
$waveLog = "p7e_${Name}_${Tag}_wave_log.jsonl"; $catLog = "p7e_${Name}_${Tag}_cat_log.jsonl"
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$gcOpts = '-Xlog:gc:stdout:uptime -XX:NativeMemoryTracking=summary'
$script:job = $null; $script:jobName = $null; $script:sampler = $null; $script:marker = $null; $script:procs = @()

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function My-Producers {
    $mine = @()
    foreach ($id in @(& docker ps -q --filter 'ancestor=seismic-replay:1')) {
        $cmd = (& docker inspect $id --format '{{.Config.Cmd}}') -join ' '
        if ($cmd -like '*p6.p7e-*') { $mine += $id }
    }
    return $mine
}
function Stop-All([string]$why) {
    Say "STOPPED, session $Name tag $Tag is aborted: $why"
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null; Say "producer container $id killed" }
    foreach ($n in @($script:jobName, "seismic-uc4-p7e-$Name-$Tag")) { if ($n) { & docker kill $n 2>$null | Out-Null } }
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
    & docker run --rm --memory 512m --network seismic_default -v "$root\scripts:/s:ro" -v "$root\out:/out" seismic-replay:1 python /s/p7c_container.py dump-topic $topic "/out/p7e/$file" 2>&1 | Out-Null
    Must "dump of $topic"
}
function Close-Topic([string]$topic, [string]$name) {
    & "$PSScriptRoot\replay.ps1" feed_uc2 --topic $topic --end-of-input *> "$log`_$name`_eoi.txt"
    Must "end of input on $topic"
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
# a job in its own container; no switch of the configuration is passed: the defaults of the code apply (that is what is measured)
function Start-Spark([string]$container, [string]$driverMemory, [string[]]$arguments, [string]$run, [string]$javaOpts) {
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $driverMemory; $env:SPARK_EXTRA_JAVA_OPTIONS = $javaOpts
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$run`_out.txt" -RedirectStandardError "$log`_$run`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null; $env:SPARK_EXTRA_JAVA_OPTIONS = $null
    Say "$run started (container $container)"
    return $p
}
function Start-Uc1([string]$run, [string[]]$arguments, [string]$javaOpts) {
    $script:jobName = "seismic-uc1-p7e-$Name-$run-$Tag"
    $script:job = Start-Spark $script:jobName '896m' (@('uc1_triggers') + $arguments) $run $javaOpts
    return $script:job
}
function Nmt([string]$run, [string]$when) {
    $cur = & docker exec $script:jobName cat /sys/fs/cgroup/memory.current 2>$null
    if (-not $cur -or [long]$cur -gt 1900MB) { Say "$run native memory summary at $when skipped (memory.current=$cur)"; return }
    $t = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
    $o = & docker exec $script:jobName jcmd -J-Xmx24m -J-XX:TieredStopAtLevel=1 0 VM.native_memory summary 2>&1
    @("== $when $t") + $o | Add-Content "$log`_$run`_nmt.txt" -Encoding ascii
    & docker exec $script:jobName sh -c 'for d in /proc/[0-9]*; do read -r c < $d/comm; [ $c = java ] && cat $d/smaps; done' 2>$null | Set-Content "$log`_$run`_smaps_$when.txt" -Encoding ascii
}
# the two reference producers of one window on a shared wall zero ('1' = real speed, 'max' = as fast as possible)
function Start-Producers([string]$start, [string]$end, [string]$catStart, [string]$speed, [long]$wallZero) {
    foreach ($f in $waveLog, $catLog) { if (Test-Path -LiteralPath "out\replay\$f") { Stop-All "out\replay\$f exists: use a new -Tag" } }
    $pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_wave_out.txt" -RedirectStandardError "$log`_producer_wave_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', 'all', '--start', $start, '--end', $end,
        '--speed', $speed, '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$waveLog"
    $pc = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_cat_out.txt" -RedirectStandardError "$log`_producer_cat_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'catalog', $catalog, '--bootstrap', 'kafka:19092', '--start', $catStart, '--end', $end,
        '--align-at', $start, '--pace-until', $end, '--speed', $speed, '--wall-zero', "$wallZero", '--log', "/out/replay/$catLog"
    $null = $pw.Handle; $null = $pc.Handle
    $script:pw = $pw; $script:pc = $pc
    Say "producers started (speed $speed, 40 stations, $start to $end, wall zero $([DateTimeOffset]::FromUnixTimeMilliseconds($wallZero).ToString('HH:mm:ss')) UTC) into $wave and $catalog"
    Wait-Until { ((Topics) -contains $wave) -and ((Topics) -contains $catalog) } 180 'the producers to create their topics'
}
function Uc1Args([string]$run, [string]$mode, [string]$triggers, [string]$sub) {
    $a = @('--topic', $wave, '--output-root', "$out/$sub/tables", '--work-root', "$out/$sub/work", '--replay-log', "/out/replay/$waveLog", '--uc4-features', '--model', $model,
           '--mode', $mode, '--run-id', "p6-p7e-$Name-$run-$Tag", '--triggers-topic', $triggers, '--progress-log')
    if ($mode -eq 'live') { $a += '--live-trigger-seconds', '1' }
    return $a
}
function Uc4Args([string]$run, [string]$mode, [string]$triggers, [string]$sub) {
    $a = @('uc4_magnitude', '--catalog-topic', $catalog, '--model', $model, '--output-root', "$out/$sub/tables", '--work-root', "$out/$sub/work", '--mode', $mode,
           '--run-id', "p6-p7e-$Name-$run-$Tag", '--triggers-topic', $triggers)
    if ($mode -eq 'live') { $a += '--live-trigger-seconds', '1' }
    return $a
}

# ---------------------------------------------------------------------------------------------- start of a session
try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
$power = Get-PowerLine
$head = (& git rev-parse --short HEAD).Trim()
$free = [math]::Round((Get-PSDrive C).Free / 1GB, 1)
$sleepLid = (& powercfg /query SCHEME_CURRENT SUB_SLEEP STANDBYIDLE | Select-String 'Current AC Power Setting').Line.Trim() + ' | ' + (& powercfg /qh SCHEME_CURRENT SUB_BUTTONS LIDACTION | Select-String 'Current AC Power Setting').Line.Trim()
Say "session $Name tag $Tag kind $Kind (defaults of the code, no switch; minutes=$Minutes; from='$From' hours=$Hours); keep-awake: $kept; power: $power; HEAD $head; origin/main $((& git rev-parse --short origin/main).Trim()); C: free $free GB"
Say "powercfg AC: $sleepLid"
Say "tree: $((& git status --porcelain) -join '; ')"
if ($power -ne 'Online' -or -not $kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
if ($head -ne $expectedHead -or (& git rev-parse origin/main) -ne (& git rev-parse HEAD)) { Say "HEAD is not $expectedHead == origin/main: stopped"; exit 3 }
if ($free -lt 8) { Say 'less than 8 GB free on C: stopped'; exit 3 }
if (Test-Path -LiteralPath "$log`_events.txt") { if (@(Get-Content "$log`_events.txt").Count -gt 4) { Say "session $Name tag $Tag ran before: use a new -Tag"; exit 2 } }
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
$sessionStart = Get-Date

# ---------------------------------------------------------------------------------------------- the session
if ($Kind -eq 'correct') {
    $run = 'bounded'; $triggers = "p6.p7e-$Name-$run-$Tag.triggers"
    if ((End-Offsets $sweepTopic) -ne 61200) { Stop-All "$sweepTopic does not hold 61200 messages" }
    New-Topic $triggers
    # no --progress-log and no GC options: the same arguments as the 279b7ec replay of 7c, and no switch of the configuration
    $a = @('--topic', $sweepTopic, '--output-root', "$out/tables", '--work-root', "$out/work", '--replay-log', $sweepLog, '--uc4-features', '--model', $model, '--mode', 'bounded',
           '--run-id', "p6-p7e-$Name-$run-$Tag", '--triggers-topic', $triggers)
    Start-Sampler $run ''
    $job = Start-Uc1 $run $a ''
    Wait-Until { $job.HasExited } 900 'the bounded run'
    Say "$run exit $($job.ExitCode)"
    Stop-Sampler
    if ($job.ExitCode -ne 0) { Stop-All 'the bounded run failed' }
    & "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p7e-$Name-$Tag"; Must 'export of the run'
    Dump-Topic $triggers "$Name-$Tag`_triggers.jsonl"
    & $py -B scripts\p7c_flagoff.py --base out\export\p7c-base-b --base-topic out\p7c\base_triggers.jsonl --off "out\export\p7e-$Name-$Tag" --off-topic "out\p7e\$Name-$Tag`_triggers.jsonl" --out "out\p7e\$Name-$Tag`_compare.json" | Out-Null
    $eq = ($LASTEXITCODE -eq 0)
    Say "rows equal to the 279b7ec replay: $eq"
}

if ($Kind -eq 'tp') {
    # the hour at full speed: both producers, one wall zero (no pacing, so the zero only fixes the replay offset)
    $t0 = Get-Date
    $start = if ($From) { $From } else { '2019-07-06T02:45:00Z' }
    $t = [DateTime]::Parse($start).ToUniversalTime()
    Start-Producers $start $t.AddHours($Hours).ToString('yyyy-MM-ddTHH:mm:ssZ') $t.AddHours(-2).ToString('yyyy-MM-ddTHH:mm:ssZ') 'max' ([long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()))
    Start-Sampler 'produce' ''
    Wait-Until { $script:pw.HasExited -and $script:pc.HasExited } 1800 'the producers to finish the hour'
    $secs = [math]::Round(((Get-Date) - $t0).TotalSeconds)
    $total = End-Offsets $wave
    Say "producers exit (waveform $($script:pw.ExitCode), catalog $($script:pc.ExitCode)) after $secs s; $wave holds $total messages, $catalog $(End-Offsets $catalog)"
    Stop-Sampler
    if ($script:pw.ExitCode -ne 0 -or $script:pc.ExitCode -ne 0) { Stop-All 'a producer failed' }

    # UC1 bounded
    $trB = "p6.p7e-$Name-bounded-$Tag.triggers"; New-Topic $trB
    Start-Sampler 'bounded' "seismic-uc1-p7e-$Name-bounded-$Tag"
    $job = Start-Uc1 'bounded' (Uc1Args 'bounded' 'bounded' $trB 'bounded') $gcOpts
    Wait-Until { $job.HasExited } 1500 'UC1 bounded'
    Say "UC1 bounded exit $($job.ExitCode), consumed $(Consumed "$log`_bounded_out.txt") of $total, $(Batches "$log`_bounded_out.txt") batch records"
    Stop-Sampler
    if ($job.ExitCode -ne 0) { Stop-All 'UC1 bounded failed' }
    Close-Topic $trB 'bounded'

    # UC2+UC4 bounded on those triggers
    $uc4Name = "seismic-uc4-p7e-$Name-$Tag"
    Start-Sampler 'uc4' ''
    $job4 = Start-Spark $uc4Name '768m' (Uc4Args 'bounded' 'bounded' $trB 'bounded') 'uc4' ''
    Wait-Until { $job4.HasExited } 1500 'UC2+UC4 bounded'
    Say "UC2+UC4 bounded exit $($job4.ExitCode), $(End-Offsets $trB) trigger messages read"
    Stop-Sampler
    if ($job4.ExitCode -ne 0) { Stop-All 'UC2+UC4 bounded failed' }

    # UC1 live, drained from the earliest offset
    $trL = "p6.p7e-$Name-live-$Tag.triggers"; New-Topic $trL
    $a = (Uc1Args 'live' 'live' $trL 'live') + @('--stop-at-offset-sum', "$total")
    Start-Sampler 'live' "seismic-uc1-p7e-$Name-live-$Tag"
    $job = Start-Uc1 'live' $a $gcOpts
    Wait-Until { $job.HasExited } 1500 'UC1 live'
    Say "UC1 live exit $($job.ExitCode), consumed $(Consumed "$log`_live_out.txt") of $total, $(Batches "$log`_live_out.txt") batch records"
    Stop-Sampler
    if ($job.ExitCode -ne 0) { Stop-All 'UC1 live failed' }
}

if ($Kind -eq 'gate') {
    $start = if ($From) { $From } else { '2019-07-06T02:55:00Z' }
    $end = ([DateTime]::Parse($start).ToUniversalTime().AddMinutes($Minutes)).ToString('yyyy-MM-ddTHH:mm:ssZ')
    $catStart = ([DateTime]::Parse($start).ToUniversalTime().AddHours(-2)).ToString('yyyy-MM-ddTHH:mm:ssZ')
    $trig = "p6.p7e-$Name-$Tag.triggers"; New-Topic $trig
    $uc4Name = "seismic-uc4-p7e-$Name-$Tag"
    $wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) + 1000L * $LeadSeconds
    Start-Producers $start $end $catStart '1' $wallZero
    Start-Sampler 'live' "seismic-uc1-p7e-$Name-live-$Tag"
    $job1 = Start-Uc1 'live' (Uc1Args 'live' 'live' $trig 'live') $gcOpts
    $job2 = Start-Spark $uc4Name '768m' (Uc4Args 'live' 'live' $trig 'live') 'uc4' ''
    $nowMs = { [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) }
    Wait-Until { @(ReadLines "$log`_live_out.txt" | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 240 'the streaming query of UC1'
    Say "UC1 is streaming $([int](($wallZero - (& $nowMs)) / 1000)) s before the replay starts"
    Wait-Until { @(ReadLines "$log`_uc4_out.txt" | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 240 'the streaming query of the UC2+UC4 job'
    Say "UC2+UC4 is streaming $([int](($wallZero - (& $nowMs)) / 1000)) s before the replay starts"
    if ((& $nowMs) -ge $wallZero) { Stop-All 'a job was not streaming before the replay began: the lag of this window would include a backlog' }
    # No native memory probe (jcmd, smaps) while the replay runs: in 7d both 40-station runs stalled for 32 s and 52 s right after the probe at the middle
    # of the replay (the 24.9 s lag outlier); one probe is taken after the replay has ended and UC1 has caught up, before it is stopped.
    Wait-Until { $script:pw.HasExited -and $script:pc.HasExited } 2400 'the producers to finish'
    $total = End-Offsets $wave
    Say "producers exit (waveform $($script:pw.ExitCode), catalog $($script:pc.ExitCode)); $wave holds $total messages"
    if ($script:pw.ExitCode -ne 0 -or $script:pc.ExitCode -ne 0) { Stop-All 'a producer failed' }
    Wait-Until { $job1.HasExited -or (Consumed "$log`_live_out.txt") -ge $total } 600 'UC1 to consume the topic'
    if (-not $job1.HasExited) { Nmt 'live' 'after-replay' }
    if (-not $job1.HasExited) { & docker exec $script:jobName touch /tmp/stop | Out-Null }
    Wait-Until { $job1.HasExited } 400 'UC1 to stop'
    Say "UC1 exit $($job1.ExitCode), consumed $(Consumed "$log`_live_out.txt") of $total, $(Batches "$log`_live_out.txt") batch records"
    if ($job1.ExitCode -ne 0) { Stop-All 'UC1 failed' }
    Close-Topic $trig 'live'
    $target = (End-Offsets $trig) + (End-Offsets $catalog)
    Say "trigger topic closed ($(End-Offsets $trig) messages); the UC2+UC4 job has to reach offset sum $target"
    Wait-Until { $job2.HasExited -or (Consumed "$log`_uc4_out.txt") -ge $target } 600 'the UC2+UC4 job to read both topics'
    & docker exec $uc4Name touch /tmp/stop | Out-Null
    Wait-Until { $job2.HasExited } 240 'the UC2+UC4 job to stop'
    Say "UC2+UC4 exit $($job2.ExitCode), consumed $(Consumed "$log`_uc4_out.txt") of $target"
    Stop-Sampler
    if ($job2.ExitCode -ne 0) { Stop-All 'the UC2+UC4 job failed' }
    Dump-Topic $trig "$Name-$Tag`_live_triggers.jsonl"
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
Say "cluster time of the session so far: $([math]::Round(((Get-Date) - $sessionStart).TotalMinutes, 1)) min after the services were healthy"
& "$PSScriptRoot\compose.ps1" stop *> "$log`_compose_stop.txt"
Say 'cluster stopped (compose stop); session done'
Set-Content "$log`_done.txt" 'done' -Encoding ascii
exit 0
