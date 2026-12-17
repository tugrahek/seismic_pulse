# Phase 7f: the 40-station gate at real speed with the full chain, a diagnostic of the reference producer's memory limit, and the rates of one
# full day for 7g. Scratch only (p6.p7f-* topics, /spike/phase7/p7f-*); nothing is written to /seismic or seis.*. One stage per call; the stages of
# one day run share -Name and -Tag (topics, run ids, output folder), each has its own log prefix out/p7f/<Name>-<Tag>-<Kind>_*.
#   -Kind gate    the chain at real speed (speed 1) for -Minutes of data from -From: UC1 (--uc4-features) and the UC2+UC4 job live on a shared wall
#                 zero, output below /spike; -Hive starts the metastore and HiveServer2 first (normal operation) and reads their raw cgroup files
#                 at the end; -ProducerMemory sets the memory limit of the reference producers (REPLAY_MEMORY of scripts/replay.ps1; default 768m since 7f revision 2, 512m before). The UC1 driver heap is the default of
#                 scripts/spark-submit.ps1 (640m since 7f revision 2, 896m before)
#   -Kind day1    one day (-Day, 40 stations) at --speed max: both producers, UC1 and the UC2+UC4 job live at the same time (live run id)
#   -Kind day2    the same topics bounded (UC1, then UC2+UC4: bounded run id), then finalize_run of both runs
#   -Kind uc3     UC3 over the whole catalog feed p5.catalog-d1.feed (read only): the live and the bounded backtest, finalize_run of the live run
#   -Kind serve   with Hive running and no Spark job: exports of the scratch output, scratch tables in Hive, reconcile.py, the course scorer
# Harness (7f revision 3, scripts/p7f-guard.ps1): both samplers run for the length of the stage plus 10 minutes; the UC1 container is checked every 15 s in
# every wait and the session aborts above 1,900 MiB; -ExpectedHead names the commit the session must run on (default a3398ad).
# Power watchdog on every wait, keep-awake, rules hash and /seismic listing before and after, OOM and service restarts checked, compose stop at
# the end.
#   .\scripts\p7f.ps1 -Name a -Tag a -Kind gate -From 2019-07-06T02:45:00Z -Minutes 60 -Hive
param([Parameter(Mandatory)][string]$Name, [Parameter(Mandatory)][string]$Tag,
      [Parameter(Mandatory)][ValidateSet('gate', 'day1', 'day2', 'uc3', 'serve')][string]$Kind,
      [int]$Minutes = 30, [int]$LeadSeconds = 300, [string]$From = '', [string]$Day = '2019-07-04', [switch]$Hive, [string]$ProducerMemory = '', [string]$ExpectedHead = 'a3398ad', [switch]$SkipExport)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\p7f' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'
$expectedHead = $ExpectedHead
$sweepTopic = 'p6.lat-m71-a.waveform.chunks'
$sweepLog = '/out/replay/p6e_m71_a_wave_log.jsonl'
$model = '/work/conf/models/eew_magnitude.v1.json'
$out = "/spike/phase7/p7f-$Name-$Tag"
$log = "out\p7f\$Name-$Tag-$Kind"
$wave = "p6.p7f-$Name-$Tag.waveform.chunks"; $catalog = "p6.p7f-$Name-$Tag.catalog.feed"
$waveLog = "p7f_${Name}_${Tag}_wave_log.jsonl"; $catLog = "p7f_${Name}_${Tag}_cat_log.jsonl"
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$gcOpts = '-Xlog:gc:stdout:uptime -XX:NativeMemoryTracking=summary'
$script:vmMarker = $null; $script:vmProc = $null; $script:job = $null; $script:jobName = $null; $script:sampler = $null; $script:marker = $null; $script:procs = @()

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
. (Join-Path $PSScriptRoot 'p7f-guard.ps1')
# the events file may be held open by a reader for a moment (7f revision 2: a tail -f of it made every write fail): a write is tried 25 times, 200 ms apart
function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l
    for ($i = 0; $i -lt 25; $i++) {
        try { Add-Content "$log`_events.txt" $l -Encoding ascii -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 }
    }
}
function My-Producers {
    $mine = @()
    foreach ($id in @(& docker ps -q --filter 'ancestor=seismic-replay:1')) {
        $cmd = (& docker inspect $id --format '{{.Config.Cmd}}') -join ' '
        if ($cmd -like '*p6.p7f-*') { $mine += $id }
    }
    return $mine
}
function Stop-All([string]$why) {
    Say "STOPPED, session $Name tag $Tag is aborted: $why"
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null; Say "producer container $id killed" }
    foreach ($n in @($script:jobName, "seismic-uc4-p7f-$Name-$Tag")) { if ($n) { & docker kill $n 2>$null | Out-Null } }
    if ($script:marker) { New-Item -ItemType File -Force $script:marker | Out-Null }
    if ($script:vmMarker) { New-Item -ItemType File -Force $script:vmMarker | Out-Null }
    & "$PSScriptRoot\compose.ps1" stop *> "$log`_compose_stop.txt"
    Say 'cluster stopped (compose stop); the partial data of this session is aborted, not evidence'
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
# a Java heap or GC-overhead error in the log of any job stops the session (7f: report, no tuning); only the new bytes of each log are read
$script:oomPos = @{}
function Find-Oom([string]$what) {
    foreach ($f in @(Get-ChildItem -Path "$log`_*_out.txt", "$log`_*_err.txt" -ErrorAction SilentlyContinue)) {
        $pos = if ($script:oomPos.ContainsKey($f.FullName)) { [long]$script:oomPos[$f.FullName] } else { [long]0 }
        $r = Read-OomScan -Path $f.FullName -Position $pos
        $script:oomPos[$f.FullName] = $r.Position
        if ($r.Found) { Stop-All "OutOfMemoryError or GC overhead in $($f.Name), while waiting for $what" }
    }
}
# the UC1 memory guard: more than 1,900 MiB in the UC1 container stops the session (7f revision 3; Get-Uc1GuardVerdict in p7f-guard.ps1)
function Test-Uc1Guard([string]$what) {
    if (-not $script:jobName) { return }
    $usage = (& docker stats --no-stream --format '{{.MemUsage}}' $script:jobName 2>$null | Select-Object -First 1)
    $v = Get-Uc1GuardVerdict -UsageText ([string]$usage)
    if ($v.Abort) { Stop-All "$($v.Reason), while waiting for $what" }
}
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date; $lastPower = $last; $lastOom = $last; $lastGuard = $last
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return }
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds
        $line = $null
        if (($now - $lastPower).TotalSeconds -ge 30) { $line = Get-PowerLine; $lastPower = $now }
        $verdict = Get-WatchdogVerdict -StepSeconds $step -PowerLine $line
        if (($now - $lastOom).TotalSeconds -ge 30) { $lastOom = $now; Find-Oom $what }
        if (($now - $lastGuard).TotalSeconds -ge 15) { $lastGuard = $now; Test-Uc1Guard $what }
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
    & docker run --rm --memory 512m --network seismic_default -v "$root\scripts:/s:ro" -v "$root\out:/out" seismic-replay:1 python /s/p7c_container.py dump-topic $topic "/out/p7f/$file" 2>&1 | Out-Null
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
    $a = @('-B', 'scripts\p7c_sample.py', '--out', "$log`_$run`_samples.jsonl", '--marker', $script:marker, '--max-seconds', "$(Get-SamplerSeconds $Kind $Minutes $LeadSeconds)")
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
    $script:jobName = "seismic-uc1-p7f-$Name-$run-$Tag"
    $script:job = Start-Spark $script:jobName '' (@('uc1_triggers') + $arguments) $run $javaOpts   # '' = the default of spark-submit.ps1 (640m for UC1)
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
    if ($ProducerMemory) { $env:REPLAY_MEMORY = $ProducerMemory }
    $pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_wave_out.txt" -RedirectStandardError "$log`_producer_wave_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', 'all', '--start', $start, '--end', $end,
        '--speed', $speed, '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$waveLog"
    $pc = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_cat_out.txt" -RedirectStandardError "$log`_producer_cat_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'catalog', $catalog, '--bootstrap', 'kafka:19092', '--start', $catStart, '--end', $end,
        '--align-at', $start, '--pace-until', $end, '--speed', $speed, '--wall-zero', "$wallZero", '--log', "/out/replay/$catLog"
    $null = $pw.Handle; $null = $pc.Handle
    $env:REPLAY_MEMORY = $null
    $script:pw = $pw; $script:pc = $pc
    Say "producers started (speed $speed, 40 stations, $start to $end, wall zero $([DateTimeOffset]::FromUnixTimeMilliseconds($wallZero).ToString('HH:mm:ss')) UTC) into $wave and $catalog"
    Wait-Until { ((Topics) -contains $wave) -and ((Topics) -contains $catalog) } 180 'the producers to create their topics'
}
function Uc1Args([string]$run, [string]$mode, [string]$triggers, [string]$sub) {
    $a = @('--topic', $wave, '--output-root', "$out/tables", '--work-root', "$out/work", '--replay-log', "/out/replay/$waveLog", '--uc4-features', '--model', $model,
           '--mode', $mode, '--run-id', "p6-p7f-$Name-$run-$Tag", '--triggers-topic', $triggers, '--progress-log')
    if ($mode -eq 'live') { $a += '--live-trigger-seconds', '1' }
    return $a
}
function Uc4Args([string]$run, [string]$mode, [string]$triggers, [string]$sub) {
    $a = @('uc4_magnitude', '--catalog-topic', $catalog, '--model', $model, '--output-root', "$out/tables", '--work-root', "$out/work", '--mode', $mode,
           '--run-id', "p6-p7f-$Name-$run-$Tag", '--triggers-topic', $triggers)
    if ($mode -eq 'live') { $a += '--live-trigger-seconds', '1' }
    return $a
}


# memory and pressure of the Docker VM and the CPU of the host every 5 s (scripts/p7f_vmsample.py; a throwaway container named p7f-vmmon)
function Start-VmMon {
    $script:vmMarker = "$log`_vm.stop"
    Remove-Item $script:vmMarker -ErrorAction SilentlyContinue
    $script:vmProc = Start-Process $py -ArgumentList @('-B', 'scripts\p7f_vmsample.py', '--out', "$log`_vm_samples.jsonl", '--marker', $script:vmMarker, '--max-seconds', "$(Get-SamplerSeconds $Kind $Minutes $LeadSeconds)") -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_vm_out.txt" -RedirectStandardError "$log`_vm_err.txt"
    $null = $script:vmProc.Handle
    Say 'VM sampler started (p7f-vmmon)'
}
function Stop-VmMon {
    if ($script:vmMarker) { New-Item -ItemType File -Force $script:vmMarker | Out-Null }
    if ($script:vmProc) { Wait-Until { $script:vmProc.HasExited } 60 'the VM sampler to end' }
}
function Stage-Seconds([string]$what, [datetime]$since) { Say ("stage {0}: {1} s" -f $what, [math]::Round(((Get-Date) - $since).TotalSeconds)) }
function Spark-Job([string]$label, [string]$container, [string[]]$arguments, [int]$timeoutSec) {
    $t = Get-Date
    $p = Start-Spark $container '1024m' $arguments $label ''
    Wait-Until { $p.HasExited } $timeoutSec "$label to finish"
    Say "$label exit $($p.ExitCode)"
    Stage-Seconds $label $t
    if ($p.ExitCode -ne 0) { Stop-All "$label failed" }
}
function Start-Hive {
    & "$PSScriptRoot\compose.ps1" start metastore hiveserver2 *> "$log`_hive_start.txt"; Must 'compose start of the Hive services'
    Wait-Until { (& docker inspect seismic-hiveserver2-1 --format '{{.State.Health.Status}}' 2>$null) -eq 'healthy' } 600 'HiveServer2 to be healthy'
    Say 'Hive services are healthy'
}
function Cgroup([string]$container, [string]$tag) {
    $o = foreach ($f in 'memory.current', 'memory.peak', 'memory.max', 'memory.events') { "== $f"; & docker exec $container cat "/sys/fs/cgroup/$f" }
    $o | Set-Content "$log`_cgroup_$tag.txt" -Encoding ascii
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
Say "session $Name tag $Tag kind $Kind (defaults of the code, no switch; minutes=$Minutes; from='$From' day=$Day hive=$Hive producer_memory='$ProducerMemory'; uc1 driver heap: default of spark-submit.ps1, producers: default of replay.ps1); keep-awake: $kept; power: $power; HEAD $head; origin/main $((& git rev-parse --short origin/main).Trim()); C: free $free GB"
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
if ($LASTEXITCODE -eq 0 -and $Kind -in 'gate', 'day1') { Stop-All "$out exists: use a new -Tag" }
Say 'services healthy; /seismic listed'
$py = Join-Path $root '.venv\Scripts\python.exe'
Start-VmMon
if ($Hive -or $Kind -eq 'serve') { Start-Hive }
$sessionStart = Get-Date

# ---------------------------------------------------------------------------------------------- the session
$replayDay = { param($d) @("${d}T00:00:00Z", ([DateTime]::Parse("${d}T00:00:00Z").ToUniversalTime().AddDays(1)).ToString('yyyy-MM-ddTHH:mm:ssZ'), ([DateTime]::Parse("${d}T00:00:00Z").ToUniversalTime().AddHours(-2)).ToString('yyyy-MM-ddTHH:mm:ssZ')) }

if ($Kind -eq 'gate') {
    $start = if ($From) { $From } else { '2019-07-06T02:55:00Z' }
    $end = ([DateTime]::Parse($start).ToUniversalTime().AddMinutes($Minutes)).ToString('yyyy-MM-ddTHH:mm:ssZ')
    $catStart = ([DateTime]::Parse($start).ToUniversalTime().AddHours(-2)).ToString('yyyy-MM-ddTHH:mm:ssZ')
    $trig = "p6.p7f-$Name-$Tag.triggers"; New-Topic $trig
    $uc4Name = "seismic-uc4-p7f-$Name-$Tag"
    $wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) + 1000L * $LeadSeconds
    Start-Producers $start $end $catStart '1' $wallZero
    Start-Sampler 'live' "seismic-uc1-p7f-$Name-live-$Tag"
    $job1 = Start-Uc1 'live' (Uc1Args 'live' 'live' $trig '') $gcOpts
    $job2 = Start-Spark $uc4Name '768m' (Uc4Args 'live' 'live' $trig '') 'uc4' ''
    $nowMs = { [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) }
    Wait-Until { @(ReadLines "$log`_live_out.txt" | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 300 'the streaming query of UC1'
    Say "UC1 is streaming $([int](($wallZero - (& $nowMs)) / 1000)) s before the replay starts"
    Wait-Until { @(ReadLines "$log`_uc4_out.txt" | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 300 'the streaming query of the UC2+UC4 job'
    Say "UC2+UC4 is streaming $([int](($wallZero - (& $nowMs)) / 1000)) s before the replay starts"
    if ((& $nowMs) -ge $wallZero) { Stop-All 'a job was not streaming before the replay began: the lag of this window would include a backlog' }
    # no native memory probe while the replay runs (7e: the probes of 7d coincided with the hour-boundary pause)
    Wait-Until { $script:pw.HasExited -and $script:pc.HasExited } ($Minutes * 60 + 900) 'the producers to finish'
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
    if ($Hive) { Cgroup 'seismic-hiveserver2-1' 'hs2'; Cgroup 'seismic-metastore-1' 'metastore'; Say 'raw cgroup files of HiveServer2 and the metastore read' }
    Stop-Sampler
    if ($job2.ExitCode -ne 0) { Stop-All 'the UC2+UC4 job failed' }
    Dump-Topic $trig "$Name-$Tag`_live_triggers.jsonl"
}

if ($Kind -eq 'day1') {
    $w = & $replayDay $Day; $start = $w[0]; $end = $w[1]; $catStart = $w[2]
    $trig = "p6.p7f-$Name-$Tag.live.triggers"; New-Topic $trig
    $uc4Name = "seismic-uc4-p7f-$Name-live-$Tag"
    $t0 = Get-Date
    Start-Producers $start $end $catStart 'max' ([long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()))
    Start-Sampler 'live' "seismic-uc1-p7f-$Name-live-$Tag"
    $job1 = Start-Uc1 'live' (Uc1Args 'live' 'live' $trig '') $gcOpts
    $job2 = Start-Spark $uc4Name '768m' (Uc4Args 'live' 'live' $trig '') 'uc4' ''
    Wait-Until { $script:pw.HasExited -and $script:pc.HasExited } 2700 'the producers to finish the day'
    $total = End-Offsets $wave
    Say "producers exit (waveform $($script:pw.ExitCode), catalog $($script:pc.ExitCode)); $wave holds $total messages, $catalog $(End-Offsets $catalog)"
    Stage-Seconds 'producers' $t0
    if ($script:pw.ExitCode -ne 0 -or $script:pc.ExitCode -ne 0) { Stop-All 'a producer failed' }
    Wait-Until { $job1.HasExited -or (Consumed "$log`_live_out.txt") -ge $total } 900 'UC1 to consume the topic'
    Stage-Seconds 'UC1 caught up' $t0
    if (-not $job1.HasExited) { & docker exec $script:jobName touch /tmp/stop | Out-Null }
    Wait-Until { $job1.HasExited } 400 'UC1 to stop'
    Say "UC1 exit $($job1.ExitCode), consumed $(Consumed "$log`_live_out.txt") of $total, $(Batches "$log`_live_out.txt") batch records"
    if ($job1.ExitCode -ne 0) { Stop-All 'UC1 failed' }
    Close-Topic $trig 'live'
    $target = (End-Offsets $trig) + (End-Offsets $catalog)
    Say "trigger topic closed ($(End-Offsets $trig) messages); the UC2+UC4 job has to reach offset sum $target"
    Wait-Until { $job2.HasExited -or (Consumed "$log`_uc4_out.txt") -ge $target } 900 'the UC2+UC4 job to read both topics'
    & docker exec $uc4Name touch /tmp/stop | Out-Null
    Wait-Until { $job2.HasExited } 240 'the UC2+UC4 job to stop'
    Say "UC2+UC4 exit $($job2.ExitCode), consumed $(Consumed "$log`_uc4_out.txt") of $target"
    Stage-Seconds 'live chain (producers, UC1, UC2+UC4)' $t0
    Stop-Sampler
    if ($job2.ExitCode -ne 0) { Stop-All 'the UC2+UC4 job failed' }
}

if ($Kind -eq 'day2') {
    $total = End-Offsets $wave
    if ($total -lt 1000000) { Stop-All "$wave holds $total messages: run day1 first" }
    $trB = "p6.p7f-$Name-$Tag.bounded.triggers"; New-Topic $trB
    $uc4Name = "seismic-uc4-p7f-$Name-bounded-$Tag"
    $t0 = Get-Date
    Start-Sampler 'bounded' "seismic-uc1-p7f-$Name-bounded-$Tag"
    $job = Start-Uc1 'bounded' (Uc1Args 'bounded' 'bounded' $trB '') $gcOpts
    Wait-Until { $job.HasExited } 1800 'UC1 bounded'
    Say "UC1 bounded exit $($job.ExitCode), consumed $(Consumed "$log`_bounded_out.txt") of $total, $(Batches "$log`_bounded_out.txt") batch records"
    Stage-Seconds 'UC1 bounded' $t0
    if ($job.ExitCode -ne 0) { Stop-All 'UC1 bounded failed' }
    Close-Topic $trB 'bounded'
    $t1 = Get-Date
    $job4 = Start-Spark $uc4Name '768m' (Uc4Args 'bounded' 'bounded' $trB '') 'uc4' ''
    Wait-Until { $job4.HasExited } 1800 'UC2+UC4 bounded'
    Say "UC2+UC4 bounded exit $($job4.ExitCode)"
    Stage-Seconds 'UC2+UC4 bounded' $t1
    if ($job4.ExitCode -ne 0) { Stop-All 'UC2+UC4 bounded failed' }
    Stop-Sampler
    foreach ($label in 'live', 'bounded') {
        Spark-Job "finalize_$label" "seismic-p7f-fin-$label-$Name-$Tag" @('finalize_run', '--run-id', "p6-p7f-$Name-$label-$Tag", '--output-root', "$out/tables", '--work-root', "$out/work") 900
    }
}

if ($Kind -eq 'uc3') {
    $full = 'p5.catalog-d1.feed'; $total = End-Offsets $full
    if ($total -ne 797911) { Stop-All "$full holds $total messages, not 797911" }
    $cfg = '/work/conf/uc3.v1.json'; $mp = '/work/conf/models/forecast_m3_7d.v1.json'
    $liveRun = "p5-p7f-$Name-live-$Tag"; $boundedRun = "p5-p7f-$Name-bounded-$Tag"
    function Uc3Args([string]$run, [string]$mode) {
        return @('uc3_forecast', '--mode', $mode, '--topic', $full, '--window', 'backtest', '--config', $cfg, '--run-id', $run, '--model', $mp,
                 '--output-root', "$out/uc3tables", '--work-root', "$out/uc3work", '--max-offsets-per-trigger', '20000')
    }
    Start-Sampler 'uc3' ''
    Spark-Job 'uc3_live' "seismic-uc3-p7f-$Name-live-$Tag" ((Uc3Args $liveRun 'live') + @('--stop-at-offset-sum', "$total")) 3600
    Spark-Job 'uc3_finalize' "seismic-p7f-fin-uc3-$Name-$Tag" @('finalize_run', '--run-id', $liveRun, '--output-root', "$out/uc3tables", '--work-root', "$out/uc3work") 900
    Spark-Job 'uc3_bounded' "seismic-uc3-p7f-$Name-bounded-$Tag" (Uc3Args $boundedRun 'bounded') 3600
    Stop-Sampler
}

if ($Kind -eq 'serve') {
    $py = Join-Path $root '.venv\Scripts\python.exe'
    $hiveClient = Join-Path $PSScriptRoot 'hive.ps1'
    $exp = "p7f-$Name-$Tag"
    $t = Get-Date
    if ($SkipExport) {
        # a repeat of the stage after the exports of an earlier pass were complete (7f run C, serve pass 3): they are used as they are
        foreach ($d in "out\export\$exp-chain\tables", "out\export\$exp-uc3\uc3tables") { if (-not (Test-Path -LiteralPath $d)) { Stop-All "-SkipExport: $d does not exist" } }
        Say 'exports of an earlier pass used (-SkipExport)'
    } else {
        & "$PSScriptRoot\export-hdfs.ps1" -Path "$out/tables" -Name "$exp-chain"; Must 'export of the chain output'
        Stage-Seconds 'export chain' $t; $t = Get-Date
        & "$PSScriptRoot\export-hdfs.ps1" -Path "$out/uc3tables" -Name "$exp-uc3"; Must 'export of the UC3 output'
        Stage-Seconds 'export uc3' $t; $t = Get-Date
    }
    Start-Sampler 'serve' ''
    # -RepeatOnce: the first MSCK REPAIR of a table with hundreds of new partitions fails with a RetryException and its repeat succeeds (5d, 730 partitions);
    # a failed MSCK is repeated exactly once, nothing else is retried. A final failure saves the FAILED lines of the HiveServer2 log (the client drops stderr).
    function Query([string]$qtag, [string]$sql, [switch]$RepeatOnce) {
        $rows = & $hiveClient -Query $sql
        $rc = $LASTEXITCODE
        if ($rc -ne 0 -and $RepeatOnce) {
            Say "query $qtag failed (exit $rc), repeated once"
            @(& docker logs seismic-hiveserver2-1 --since 10m 2>&1 | Where-Object { "$_" -match 'FAILED' } | Select-Object -Last 3) | Add-Content "$log`_hive_failure_first.txt" -Encoding ascii
            $rows = & $hiveClient -Query $sql
            $rc = $LASTEXITCODE
        }
        @("hive> $sql") + $rows | Set-Content "$log`_q_$qtag.tsv" -Encoding ascii
        if ($rc -ne 0) {
            @(& docker logs seismic-hiveserver2-1 --since 10m 2>&1 | Where-Object { "$_" -match 'FAILED' } | Select-Object -Last 3) | Set-Content "$log`_hive_failure.txt" -Encoding ascii
            Stop-All "query $qtag failed (exit $rc): $sql"
        }
        Say "ok: $qtag"
    }
    $tables = [ordered]@{ chain_predictions = @('predictions_avro', "$out/tables/live/predictions_avro"); chain_candidates = @('candidates_avro', "$out/tables/live/candidates_avro");
                          chain_triggers = @('triggers_avro', "$out/tables/live/triggers_avro"); chain_health = @('station_health_avro', "$out/tables/live/station_health_avro");
                          chain_transitions = @('candidate_transitions_avro', "$out/tables/side/candidate_transitions_avro");
                          uc3_predictions = @('predictions_avro', "$out/uc3tables/live/predictions_avro") }
    $nm = ("$Name$Tag").ToLower()
    foreach ($k in $tables.Keys) {
        Query "create_$k" "CREATE EXTERNAL TABLE IF NOT EXISTS spike.p7f_$nm`_$k LIKE default.$($tables[$k][0]) LOCATION '$($tables[$k][1])'"
        # partitions already registered by an earlier pass (read only; a failed MSCK may have added some before it failed)
        Query "partitions_before_$k" "SHOW PARTITIONS spike.p7f_$nm`_$k"
        Query "msck_$k" "SET hive.msck.path.validation=skip; MSCK REPAIR TABLE spike.p7f_$nm`_$k" -RepeatOnce
        Query "partitions_after_$k" "SHOW PARTITIONS spike.p7f_$nm`_$k"
    }
    Query 'zone' 'SET hive.local.time.zone'
    foreach ($k in 'chain_predictions', 'chain_candidates', 'chain_triggers', 'chain_health', 'chain_transitions', 'uc3_predictions') { Query "count_$k" "SELECT run_id, count(*) FROM spike.p7f_$nm`_$k GROUP BY run_id" }
    Stage-Seconds 'hive registration and counts' $t; $t = Get-Date
    Cgroup 'seismic-hiveserver2-1' 'hs2'; Cgroup 'seismic-metastore-1' 'metastore'
    Stop-Sampler
    # reconcile.py and the scorer on the host, on the exports
    $dayStart = "${Day}T00:00:00Z"; $dayEnd = ([DateTime]::Parse($dayStart).ToUniversalTime().AddDays(1)).ToString('yyyy-MM-ddTHH:mm:ssZ')
    $chain = "out\export\$exp-chain\tables"; $uc3 = "out\export\$exp-uc3\uc3tables"
    & $py -B src\replay\reconcile.py --export $chain --live-run-id "p6-p7f-$Name-live-$Tag" --bounded-run-id "p6-p7f-$Name-bounded-$Tag" --uc4 --out "out\p7f\$Name-$Tag-reconcile_chain.json" 2> "$log`_reconcile_chain_err.txt" | Out-Null
    Say "reconcile chain exit $LASTEXITCODE"; Stage-Seconds 'reconcile chain' $t; $t = Get-Date
    & $py -B src\replay\reconcile.py --export $uc3 --live-run-id "p5-p7f-$Name-live-$Tag" --bounded-run-id "p5-p7f-$Name-bounded-$Tag" --uc3 --out "out\p7f\$Name-$Tag-reconcile_uc3.json" 2> "$log`_reconcile_uc3_err.txt" | Out-Null
    Say "reconcile uc3 exit $LASTEXITCODE"; Stage-Seconds 'reconcile uc3' $t; $t = Get-Date
    $json = & $py -B course-assets-v1\scorer\scorer.py --export $chain --assets course-assets-v1\data --run-id "p6-p7f-$Name-live-$Tag" --uc 1,2,4 --start $dayStart --end $dayEnd 2> "$log`_scorer_chain_err.txt"
    Say "scorer --uc 1,2,4 exit $LASTEXITCODE"
    [IO.File]::WriteAllText((Join-Path $root "out\p7f\$Name-$Tag-scorer_chain.json"), (($json -join "`n") + "`n"), (New-Object Text.UTF8Encoding($false)))
    Stage-Seconds 'scorer chain' $t; $t = Get-Date
    $json = & $py -B course-assets-v1\scorer\scorer.py --export $uc3 --assets course-assets-v1\data --run-id "p5-p7f-$Name-live-$Tag" --uc 3 2> "$log`_scorer_uc3_err.txt"
    Say "scorer --uc 3 exit $LASTEXITCODE"
    [IO.File]::WriteAllText((Join-Path $root "out\p7f\$Name-$Tag-scorer_uc3.json"), (($json -join "`n") + "`n"), (New-Object Text.UTF8Encoding($false)))
    Stage-Seconds 'scorer uc3' $t
}

# ---------------------------------------------------------------------------------------------- end of a session
Stop-VmMon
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
