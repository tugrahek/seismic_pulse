# Phase 7h: Experiment 5, performance (parallelism 1, 2 and 4 on the 12 partitions of the waveform topic; Avro against Parquet). Scratch only: topics p6.p7h-<RootTag>.*,
# output below /spike/phase7/p7h-<RootTag>, run ids p7h-<RootTag>-<name>; nothing is written to /seismic or to a seis.* topic (the listing of /seismic is taken before and
# after and must be identical). One stage per call, one session per call (prerequisites, guards, compose stop at the end). The defaults of the code run; the only
# thing that changes between runs is the number of task threads of local mode (SPARK_LOCAL_CORES of scripts/spark-submit.ps1, default 2) and, for UC1, live against bounded.
#   -Kind uc1     one 40-station hour (-From, -Hours; default 2019-07-06 02:45, 178,200 messages) and its catalog produced once at --speed max into 12-partition topics
#                 (or -ReuseTag: the topics of an earlier session of the same RootTag), then the runs of -Runs in the order given (one fresh container each; see
#                 scripts/p7h-matrix.ps1): UC1 live drained (Avro) or bounded (Parquet), optionally the bounded UC2+UC4 job on the triggers (+chain)
#   -Kind uc3     the UC3 backtest over the catalog feed p5.catalog-d1.feed (read only, 797,911 messages), live or bounded, at 1, 2 or 4 cores
#   -Kind format  the read side of the format comparison: HiveServer2 started after the work, the same query on the Avro (live) and the Parquet (bounded) table of the four
#                 days of Experiment 1, timed (read only, no write anywhere)
# Guards of 7f and 7h: power watchdog and keep-awake, memory guard of the UC1 AND the UC3 container (1,900 MiB each) in every wait, OOM scan of every job log, samplers
# for the whole session, VM sampler (host CPU every 5 s), host CPU and its top 5 processes in the session log at the start and every 60 s, -ExpectedHead, rules hash
# before and after, no service restart, the 40-minute cap of the cluster stage (a run is not started after it). A failure stops the session (Stop-All): jobs and
# producers are killed, the cluster is stopped (compose stop), nothing is repeated or tuned.
#   .\scripts\p7h.ps1 -Kind uc1 -Tag a -ExpectedHead 39888da -Runs warm,avro:1:1,parquet:1:1+chain
param([Parameter(Mandatory)][ValidateSet('uc1', 'uc3', 'format')][string]$Kind,
      [Parameter(Mandatory)][string]$ExpectedHead,
      [string]$Tag = 'a', [string]$ReuseTag = '', [string[]]$Runs = @(),
      [string]$From = '2019-07-06T02:45:00Z', [int]$Hours = 1, [long]$ExpectedMessages = 178200, [int]$MaxMinutes = 40)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\p7h' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'
$rootTag = if ($ReuseTag) { $ReuseTag } else { $Tag }                       # the topics, the output root and the run ids of the matrix belong to the first session
$wave = "p6.p7h-$rootTag.waveform.chunks"; $catalog = "p6.p7h-$rootTag.catalog.feed"
$waveLog = "p7h_${rootTag}_wave_log.jsonl"; $catLog = "p7h_${rootTag}_cat_log.jsonl"
$workBase = "/spike/phase7/p7h-$rootTag"
$outRoot = "$workBase/seismic"
$model = '/work/conf/models/eew_magnitude.v1.json'
$log = "out\p7h\$Tag-$Kind"
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$script:job = $null; $script:jobName = $null; $script:uc3Name = $null; $script:sampler = $null; $script:marker = $null; $script:vmMarker = $null; $script:vmProc = $null
$script:exitCode = 0; $script:total = 0

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
. (Join-Path $PSScriptRoot 'p7f-guard.ps1')
. (Join-Path $PSScriptRoot 'p7h-matrix.ps1')
$specs = if ($Kind -eq 'format') { @() } else { ConvertTo-RunSpecs -Texts $Runs -Kind $Kind }
# the events file may be held open by a reader for a moment: a write is tried 25 times, 200 ms apart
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
        if ($cmd -like '*p6.p7h-*') { $mine += $id }
    }
    return $mine
}
function Stop-All([string]$why) {
    Say "STOPPED, session $Kind (tag $Tag) is aborted: $why"
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null; Say "producer container $id killed" }
    foreach ($id in @(& docker ps -q --filter 'name=-p7h-')) { & docker kill $id 2>$null | Out-Null; Say "job container $id killed" }
    if ($script:marker) { New-Item -ItemType File -Force $script:marker | Out-Null }
    if ($script:vmMarker) { New-Item -ItemType File -Force $script:vmMarker | Out-Null }
    & "$PSScriptRoot\compose.ps1" stop *> "$log`_compose_stop.txt"
    Say 'cluster stopped (compose stop); the data of this session is aborted, not evidence'
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
# a Java heap or GC-overhead error in the log of any job stops the session; only the new bytes of each log are read
$script:oomPos = @{}
function Find-Oom([string]$what) {
    foreach ($f in @(Get-ChildItem -Path "$log`_*_out.txt", "$log`_*_err.txt" -ErrorAction SilentlyContinue)) {
        $pos = if ($script:oomPos.ContainsKey($f.FullName)) { [long]$script:oomPos[$f.FullName] } else { [long]0 }
        $r = Read-OomScan -Path $f.FullName -Position $pos
        $script:oomPos[$f.FullName] = $r.Position
        if ($r.Found) { Stop-All "OutOfMemoryError or GC overhead in $($f.Name), while waiting for $what" }
    }
}
# the memory guards: more than 1,900 MiB in the UC1 container, or in the UC3 container, stops the session (p7f-guard.ps1)
function Test-Uc1Guard([string]$what) {
    if (-not $script:jobName) { return }
    $usage = (& docker stats --no-stream --format '{{.MemUsage}}' $script:jobName 2>$null | Select-Object -First 1)
    $v = Get-Uc1GuardVerdict -UsageText ([string]$usage)
    if ($v.Abort) { Stop-All "$($v.Reason), while waiting for $what" }
}
function Test-Uc3Guard([string]$what) {
    if (-not $script:uc3Name) { return }
    $usage = (& docker stats --no-stream --format '{{.MemUsage}}' $script:uc3Name 2>$null | Select-Object -First 1)
    $v = Get-Uc3GuardVerdict -UsageText ([string]$usage)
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
        if (($now - $lastGuard).TotalSeconds -ge 15) { $lastGuard = $now; Test-Uc1Guard $what; Test-Uc3Guard $what }
        if ($null -eq $script:cpuLogged -or ($now - $script:cpuLogged).TotalSeconds -ge 60) { Log-HostCpu }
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
function Close-Topic([string]$topic, [string]$label) {
    & "$PSScriptRoot\replay.ps1" feed_uc2 --topic $topic --end-of-input *> "$log`_$label`_eoi.txt"
    Must "end of input on $topic"
}
function Service-State { return @($services | ForEach-Object { "$_ " + (& docker inspect $_ --format '{{.RestartCount}} {{.State.StartedAt}} {{.State.Running}} {{.State.OOMKilled}}') }) }
function Check-Rules([string]$when) {
    $h = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower()
    Say "rules.v1.json SHA-256 $when`: $h"
    if ($h -ne $rulesHash) { Stop-All 'conf/rules.v1.json differs' }
}
function Stage-Seconds([string]$what, [datetime]$since) { Say ("stage {0}: {1} s" -f $what, [math]::Round(((Get-Date) - $since).TotalSeconds)) }
function Start-Sampler([int]$seconds) {
    $script:marker = "$log`_session.stop"
    Remove-Item $script:marker -ErrorAction SilentlyContinue
    $script:sampler = Start-Process $py -ArgumentList @('-B', 'scripts\p7c_sample.py', '--out', "$log`_session_samples.jsonl", '--marker', $script:marker, '--max-seconds', "$seconds") -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_sampler_out.txt" -RedirectStandardError "$log`_sampler_err.txt"
    $null = $script:sampler.Handle
}
function Stop-Sampler {
    if (-not $script:marker) { return }
    New-Item -ItemType File -Force $script:marker | Out-Null
    Wait-Until { $script:sampler.HasExited } 60 'the sampler to end'
}
function Start-VmMon([int]$seconds) {
    $script:vmMarker = "$log`_vm.stop"
    Remove-Item $script:vmMarker -ErrorAction SilentlyContinue
    $script:vmProc = Start-Process $py -ArgumentList @('-B', 'scripts\p7f_vmsample.py', '--out', "$log`_vm_samples.jsonl", '--marker', $script:vmMarker, '--max-seconds', "$seconds") -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_vm_out.txt" -RedirectStandardError "$log`_vm_err.txt"
    $null = $script:vmProc.Handle
    Say 'VM sampler started (p7f-vmmon)'
}
function Stop-VmMon {
    if ($script:vmMarker) { New-Item -ItemType File -Force $script:vmMarker | Out-Null }
    if ($script:vmProc) { Wait-Until { $script:vmProc.HasExited } 60 'the VM sampler to end' }
}
# a job in its own container; no switch of the configuration is passed (the defaults of the code apply) except the task threads of local mode
function Start-Spark([string]$container, [string]$driverMemory, [string[]]$arguments, [string]$label, [int]$cores) {
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $driverMemory; $env:SPARK_LOCAL_CORES = "$cores"; $env:SPARK_EXTRA_JAVA_OPTIONS = $null
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$label`_out.txt" -RedirectStandardError "$log`_$label`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null; $env:SPARK_LOCAL_CORES = $null
    Say "$label started (container $container, local[$cores])"
    return $p
}
# one line per job in <log>_runs.jsonl: what ran, its container (the sampler files are read by container name), when (UTC), how long, the exit code
function Record-Run([string]$name, [string]$what, [string]$container, [datetime]$t0, [datetime]$t1, [int]$exitCode, [hashtable]$extra) {
    $o = [ordered]@{ run = $name; what = $what; container = $container; start = $t0.ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
                     end = $t1.ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ'); seconds = [math]::Round(($t1 - $t0).TotalSeconds, 1); exit = $exitCode }
    foreach ($k in $extra.Keys) { $o[$k] = $extra[$k] }
    Add-Content "$log`_runs.jsonl" ($o | ConvertTo-Json -Compress) -Encoding ascii
}
$script:late = @()
function Cap-Reached([string]$name) {
    $m = ((Get-Date) - $sessionStart).TotalMinutes
    if ($m -gt $MaxMinutes) { Say "the $MaxMinutes-minute cap of the cluster stage is reached ($([math]::Round($m, 1)) min): $name is not started"; $script:late += $name; $script:exitCode = 4; return $true }
    return $false
}
# ---------------------------------------------------------------------------------------------- UC1: the hour and the matrix
function Uc1Args([string]$run, [string]$mode, [string]$triggers, [string]$name) {
    $a = @('--topic', $wave, '--output-root', $outRoot, '--work-root', "$workBase/work/$name", '--replay-log', "/out/replay/$waveLog", '--uc4-features', '--model', $model,
           '--mode', $mode, '--run-id', $run, '--triggers-topic', $triggers, '--progress-log')
    if ($mode -eq 'live') { $a += '--live-trigger-seconds', '1', '--stop-at-offset-sum', "$($script:total)" }
    return $a
}
function Uc4Args([string]$run, [string]$triggers, [string]$name) {
    return @('uc4_magnitude', '--catalog-topic', $catalog, '--model', $model, '--output-root', $outRoot, '--work-root', "$workBase/work/$name-uc4", '--mode', 'bounded',
             '--run-id', "$run-uc4", '--triggers-topic', $triggers)
}
function Produce-Hour {
    $t0 = Get-Date
    $t = [DateTime]::Parse($From).ToUniversalTime()
    $end = $t.AddHours($Hours).ToString('yyyy-MM-ddTHH:mm:ssZ'); $catStart = $t.AddHours(-2).ToString('yyyy-MM-ddTHH:mm:ssZ')
    foreach ($f in $waveLog, $catLog) { if (Test-Path -LiteralPath "out\replay\$f") { Stop-All "out\replay\$f exists: use a new -Tag" } }
    if ($env:REPLAY_MEMORY) { Stop-All 'REPLAY_MEMORY is set: the producers run with the default of replay.ps1' }
    $wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds())
    $pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_wave_out.txt" -RedirectStandardError "$log`_producer_wave_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', 'all', '--start', $From, '--end', $end,
        '--speed', 'max', '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$waveLog"
    $pc = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_cat_out.txt" -RedirectStandardError "$log`_producer_cat_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'catalog', $catalog, '--bootstrap', 'kafka:19092', '--start', $catStart, '--end', $end,
        '--align-at', $From, '--pace-until', $end, '--speed', 'max', '--wall-zero', "$wallZero", '--log', "/out/replay/$catLog"
    $null = $pw.Handle; $null = $pc.Handle
    Say "producers started (speed max, 40 stations, $From to $end) into $wave (12 partitions, made by the producer) and $catalog"
    Wait-Until { $pw.HasExited -and $pc.HasExited } 1800 'the producers to finish the hour'
    $script:total = End-Offsets $wave
    Say "producers exit (waveform $($pw.ExitCode), catalog $($pc.ExitCode)) after $([math]::Round(((Get-Date) - $t0).TotalSeconds)) s; $wave holds $($script:total) messages, $catalog $(End-Offsets $catalog)"
    if ($pw.ExitCode -ne 0 -or $pc.ExitCode -ne 0) { Stop-All 'a producer failed' }
    Record-Run 'producers' 'producers at speed max' '' $t0 (Get-Date) 0 @{ messages = $script:total; catalog_messages = (End-Offsets $catalog) }
}
function Run-Uc1([pscustomobject]$r) {
    $name = $r.Name; $run = "p7h-$rootTag-$name"; $container = "seismic-uc1-p7h-$Tag-$name"
    $trig = "p6.p7h-$rootTag.$name.triggers"
    New-Topic $trig
    $script:jobName = $container
    $t0 = Get-Date
    $p = Start-Spark $container '' (@('uc1_triggers') + (Uc1Args $run $r.Mode $trig $name)) $name $r.Cores      # '' = the default heap of spark-submit.ps1 (640m for UC1)
    Wait-Until { $p.HasExited } 900 "UC1 $name to finish"
    $t1 = Get-Date
    $consumed = Consumed "$log`_$name`_out.txt"
    Say "UC1 $name ($($r.Format), $($r.Mode), local[$($r.Cores)]) exit $($p.ExitCode) after $([math]::Round(($t1 - $t0).TotalSeconds)) s; consumed $consumed of $($script:total), $(Batches "$log`_$name`_out.txt") batch records"
    Record-Run $name "uc1 $($r.Mode)" $container $t0 $t1 $p.ExitCode @{ run_id = $run; format = $r.Format; cores = $r.Cores; rep = $r.Rep; messages = $script:total; consumed = $consumed; warm = $r.Warm; export_dir = "p7h-$Tag" }
    $script:jobName = $null
    if ($p.ExitCode -ne 0) { Stop-All "UC1 $name failed" }
    if ($consumed -ne $script:total) { Stop-All "UC1 $name consumed $consumed of $($script:total) messages" }
    if ($r.Chain) {
        Close-Topic $trig $name
        $c4 = "seismic-uc4-p7h-$Tag-$name"
        $u0 = Get-Date
        $p4 = Start-Spark $c4 '768m' (Uc4Args $run $trig $name) "$name`_uc4" $r.Cores
        Wait-Until { $p4.HasExited } 900 "UC2+UC4 $name to finish"
        $u1 = Get-Date
        Say "UC2+UC4 $name exit $($p4.ExitCode) after $([math]::Round(($u1 - $u0).TotalSeconds)) s"
        Record-Run "$name-uc4" 'uc2+uc4 bounded' $c4 $u0 $u1 $p4.ExitCode @{ run_id = "$run-uc4"; cores = $r.Cores; rep = $r.Rep; export_dir = "p7h-$Tag" }
        if ($p4.ExitCode -ne 0) { Stop-All "UC2+UC4 $name failed" }
    }
}
function Run-Uc1Session {
    if ($ReuseTag) {
        if (-not (Test-Path -LiteralPath "out\replay\$waveLog")) { Stop-All "out\replay\$waveLog is missing: the topic to reuse has no producer log" }
        $script:total = End-Offsets $wave
        Say "the topic $wave of tag $ReuseTag is reused, it holds $($script:total) messages"
    } else { Produce-Hour }
    if ($script:total -ne $ExpectedMessages) { Stop-All "$wave holds $($script:total) messages, not $ExpectedMessages" }
    foreach ($r in $specs) {
        if (Cap-Reached $r.Name) { continue }
        Run-Uc1 $r
    }
    Stop-Sampler; Stop-VmMon
    $script:marker = $null
    & "$PSScriptRoot\export-hdfs.ps1" -Path $outRoot -Name "p7h-$Tag"; Must 'export of the outputs'
    Say "outputs exported to out\export\p7h-$Tag"
}
# ---------------------------------------------------------------------------------------------- UC3: the backtest
function Run-Uc3Session {
    $full = 'p5.catalog-d1.feed'; $script:total = End-Offsets $full
    if ($script:total -ne 797911) { Stop-All "$full holds $($script:total) messages, not 797911" }
    $cfg = '/work/conf/uc3.v1.json'; $mp = '/work/conf/models/forecast_m3_7d.v1.json'
    foreach ($r in $specs) {
        if (Cap-Reached $r.Name) { continue }
        $name = $r.Name; $run = "p7h-$rootTag-$name"; $container = "seismic-uc3-p7h-$Tag-$name"
        $a = @('uc3_forecast', '--mode', $r.Mode, '--topic', $full, '--window', 'backtest', '--config', $cfg, '--run-id', $run, '--model', $mp,
               '--output-root', $outRoot, '--work-root', "$workBase/work/$name", '--max-offsets-per-trigger', '20000')
        if ($r.Mode -eq 'live') { $a += '--stop-at-offset-sum', "$($script:total)" }
        $script:uc3Name = $container
        $t0 = Get-Date
        $p = Start-Spark $container '1024m' $a $name $r.Cores
        Wait-Until { $p.HasExited } 2400 "UC3 $name to finish"
        $t1 = Get-Date
        $script:uc3Name = $null
        Say "UC3 $name ($($r.Format), $($r.Mode), local[$($r.Cores)]) exit $($p.ExitCode) after $([math]::Round(($t1 - $t0).TotalSeconds)) s"
        Record-Run $name "uc3 $($r.Mode)" $container $t0 $t1 $p.ExitCode @{ run_id = $run; format = $r.Format; cores = $r.Cores; rep = $r.Rep; messages = $script:total; export_dir = "p7h-$Tag" }
        if ($p.ExitCode -ne 0) { Stop-All "UC3 $name failed" }
    }
    Stop-Sampler; Stop-VmMon
    $script:marker = $null
    & "$PSScriptRoot\export-hdfs.ps1" -Path $outRoot -Name "p7h-$Tag"; Must 'export of the outputs'
    Say "outputs exported to out\export\p7h-$Tag"
}
# ---------------------------------------------------------------------------------------------- format: the read side, through Hive
function Run-FormatSession {
    & "$PSScriptRoot\compose.ps1" start metastore hiveserver2 *> "$log`_hive_start.txt"; Must 'compose start of the Hive services'
    Wait-Until { (& docker inspect seismic-hiveserver2-1 --format '{{.State.Health.Status}}' 2>$null) -eq 'healthy' } 600 'HiveServer2 to be healthy'
    Say 'Hive services are healthy'
    $hiveClient = Join-Path $PSScriptRoot 'hive.ps1'
    $live = "'p7-exp1b-0704-live','p7-exp1b-0705-live','p7-exp1b-0706-live','p7-exp1c-0707-live'"
    $bounded = "'p7-exp1b-0704-bounded','p7-exp1b-0705-bounded','p7-exp1b-0706-bounded','p7-exp1c-0707-bounded'"
    # the same rows in two formats (reconcile: 0 differences): the live run's table is Avro, the bounded run's table is Parquet
    $pairs = @(
        @{ k = 'triggers'; avro = 'default.triggers_avro'; pq = 'default.triggers_pq'; sel = 'kind, count(*), count(distinct seed_id)'; grp = 'GROUP BY kind' },
        @{ k = 'health'; avro = 'default.station_health_avro'; pq = 'default.station_health_pq'; sel = 'count(*), count(distinct seed_id)'; grp = '' },
        @{ k = 'candidates'; avro = 'default.candidates_avro'; pq = 'default.candidates_pq'; sel = 'state, count(*), count(distinct candidate_id)'; grp = 'GROUP BY state' })
    function Timed([string]$k, [string]$fmt, [int]$rep, [string]$sql) {
        $t0 = Get-Date
        $rows = & $hiveClient -Query $sql
        $rc = $LASTEXITCODE
        $s = ((Get-Date) - $t0).TotalSeconds
        @("hive> $sql") + $rows | Set-Content "$log`_q_$k`_$fmt`_$rep.tsv" -Encoding ascii
        Add-Content "$log`_queries.jsonl" ((@{ query = $k; format = $fmt; rep = $rep; seconds = [math]::Round($s, 2); exit = $rc; rows = @($rows).Count } | ConvertTo-Json -Compress)) -Encoding ascii
        Say "query $k $fmt rep ${rep}: $([math]::Round($s, 2)) s, exit $rc"
        if ($rc -ne 0) { Stop-All "query $k $fmt failed (exit $rc)" }
    }
    # one warm-up of the server (not timed in the result: rep 0), then 3 timed repetitions, Avro and Parquet alternating; SELECT 1 is the fixed cost of a client call
    foreach ($rep in 0, 1, 2, 3) { Timed 'select1' 'none' $rep 'SELECT 1' }
    foreach ($rep in 0, 1, 2, 3) {
        foreach ($p in $pairs) {
            $first, $second = if ($rep % 2 -eq 0) { 'avro', 'pq' } else { 'pq', 'avro' }
            foreach ($f in $first, $second) {
                $tbl = if ($f -eq 'avro') { $p.avro } else { $p.pq }; $ids = if ($f -eq 'avro') { $live } else { $bounded }
                Timed $p.k $f $rep "SELECT $($p.sel) FROM $tbl WHERE run_id IN ($ids) $($p.grp)"
            }
        }
    }
    foreach ($c in 'seismic-hiveserver2-1', 'seismic-metastore-1') {
        $o = foreach ($f in 'memory.current', 'memory.peak', 'memory.max', 'memory.events') { "== $f"; & docker exec $c cat "/sys/fs/cgroup/$f" }
        $o | Set-Content "$log`_cgroup_$c.txt" -Encoding ascii
    }
    Stop-Sampler; Stop-VmMon
    $script:marker = $null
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
Say "session $Kind tag $Tag root tag $rootTag (defaults of the code; runs: $(($specs | ForEach-Object { $_.Name }) -join ' ')); window $From + $Hours h; cap $MaxMinutes min; keep-awake: $kept; power: $power; HEAD $head; origin/main $((& git rev-parse --short origin/main).Trim()); C: free $free GB"
Say "powercfg AC: $sleepLid"
Say "tree: $((& git status --porcelain) -join '; ')"
if ($power -ne 'Online' -or -not $kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
if (-not $head.StartsWith($ExpectedHead) -or (& git rev-parse origin/main) -ne (& git rev-parse HEAD)) { Say "HEAD is not $ExpectedHead == origin/main: stopped"; exit 3 }
if ($free -lt 8) { Say 'less than 8 GB free on C: stopped'; exit 3 }
if (Test-Path -LiteralPath "$log`_events.txt") { if (@(Get-Content "$log`_events.txt").Count -gt 4) { Say "session $Kind tag $Tag ran before: use a new -Tag"; exit 2 } }
Check-Rules 'before'
$foreign = @(& docker ps -a --format '{{.Names}} {{.Image}} {{.State}}' | Where-Object { $_ -notmatch '^seismic-' })
Say "foreign containers (listed, not touched): $($foreign.Count) [$($foreign -join '; ')]"
& "$PSScriptRoot\compose.ps1" start namenode datanode kafka *> "$log`_compose_start.txt"; Must 'compose start'
Wait-Until { @($services | Where-Object { (& docker inspect $_ --format '{{.State.Health.Status}}') -ne 'healthy' }).Count -eq 0 } 240 'the services to be healthy'
$before = Service-State
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$seisBefore = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
& $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
if ($Kind -ne 'format' -and -not $ReuseTag) {
    & $hdfs -Script hdfs-exists.sh -Path $workBase | Out-Null
    if ($LASTEXITCODE -eq 0) { Stop-All "$workBase exists: use a new -Tag" }
    if ((Topics) -contains $wave -and $Kind -eq 'uc1') { Stop-All "$wave exists: use a new -Tag or -ReuseTag" }
}
Say 'services healthy; /seismic listed'
$sessionSeconds = $MaxMinutes * 60 + 1800
Start-VmMon $sessionSeconds
Start-Sampler $sessionSeconds
Log-HostCpu -Start          # the host CPU at the start of the session
$sessionStart = Get-Date

# ---------------------------------------------------------------------------------------------- the session
if ($Kind -eq 'uc1') { Run-Uc1Session }
if ($Kind -eq 'uc3') { Run-Uc3Session }
if ($Kind -eq 'format') { Run-FormatSession }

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
$seisAfter = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
Say "/seismic listing identical: $same; seis.* topics before $seisBefore, after $seisAfter"
if (-not $same -or $seisAfter -ne $seisBefore) { Stop-All '/seismic or the seis.* topics changed' }
Check-Rules 'after'
Say "cluster time of the session: $([math]::Round(((Get-Date) - $sessionStart).TotalMinutes, 1)) min after the services were healthy; runs not started because of the cap: [$($script:late -join ' ')]"
& "$PSScriptRoot\compose.ps1" stop *> "$log`_compose_stop.txt"
Say "cluster stopped (compose stop); session done (exit $($script:exitCode))"
Set-Content "$log`_done.txt" 'done' -Encoding ascii
exit $script:exitCode
