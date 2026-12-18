# Phase 7i, Experiment 4 (ROADMAP: fault tolerance): kill or stop one job of the live chain during the M7.1 burst and restart it with the same run id. Scratch only: topics
# p6.p7x4-<Tag>.<case>.*, output below /spike/phase7/p7x4-<Tag>, run ids p7x4-<Tag>-<case>; nothing is written to /seismic or to a seis.* topic (the listing of /seismic is
# taken before and after and must be identical). One session per call. It is the cell runner of scripts/p7i.ps1 (Experiment 2, the late-data cells) with an interruption
# step in place of the jitter and lateness switches: the producers, the live chain (UC1 with --uc4-features, UC2+UC4), the guards and the end of a cell are the same code.
#   -Cases uc1kill9,uc4kill9   the cases of this session in order (scripts/p7x4-matrix.ps1: <uc1|uc4><kill9|grace|killfile|killcommit>[r2])
#   -CommitStage sink|lastfile killcommit: kill on the SINK line of a batch (default) or, as the fixed trigger of a rerun, on the staging line of its last table file (station_health_avro)
#   -GateShiftMs, -KillDelayMs the trigger of an interruption: the gate (the wall time of the M7.1 origin plus the offset of the case) can be shifted, and the kill comes
#                              KillDelayMs after the first micro-batch that starts at or after the gate; a missed case is rerun once with a shifted trigger
# The moment of an interruption is read from the job's own log (TRIGGER_ACTIVE t=..., SINK ... lines of the segment-1 log, only lines after the gate); the job is restarted at
# once with the same arguments (same checkpoint), the HDFS state after the kill is listed while the new JVM starts. Per case: both reference producers on a shared wall zero,
# UC1 and UC2+UC4 live, the interruption, UC1 stopped when it has read the topic, trigger topic closed, UC2+UC4 stopped, the trigger topic dumped, finalize_run. At the end of
# the session the output is exported (under the wait guards). Guards: power watchdog and keep-awake, UC1 and UC2+UC4 memory guards (1,900 MiB) in every wait, OOM scan,
# session samplers, VM sampler, host CPU log, -ExpectedHead, rules hash before and after, no service restart, the 40-minute cap (a case is not started after it). A failure
# stops the session (Stop-All): nothing is repeated or tuned. A kill that could not be placed does not stop the session: the case runs on without it and is reported as missed.
#   .\scripts\p7x4.ps1 -Tag a -ExpectedHead b590565 -Cases uc1kill9,uc4kill9,uc1grace
param([Parameter(Mandatory)][string]$ExpectedHead,
      [string]$Tag = 'a', [string[]]$Cases = @(), [int]$Speed = 20,
      [string]$From = '2019-07-06T02:45:00Z', [int]$Minutes = 60, [int]$LeadSeconds = 150, [int]$MaxMinutes = 40,
      [string]$Origin = '2019-07-06T03:19:53Z', [int]$GateShiftMs = 0, [int]$KillDelayMs = 1200, [ValidateSet('sink', 'lastfile')][string]$CommitStage = 'sink')
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\p7x4' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'
$workBase = "/spike/phase7/p7x4-$Tag"
$outRoot = "$workBase/seismic"
$model = '/work/conf/models/eew_magnitude.v1.json'
$Kind = 'cells'
$log = "out\p7x4\$Tag-$Kind"
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$script:job = $null; $script:jobName = $null; $script:uc3Name = $null; $script:sampler = $null; $script:marker = $null; $script:vmMarker = $null; $script:vmProc = $null
$script:exitCode = 0

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
. (Join-Path $PSScriptRoot 'p7f-guard.ps1')
. (Join-Path $PSScriptRoot 'p7x4-matrix.ps1')
$specs = ConvertTo-CaseSpecs -Texts $Cases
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
        if ($cmd -like '*p6.p7x4-*') { $mine += $id }
    }
    return $mine
}
function Stop-All([string]$why) {
    Say "STOPPED, session $Kind (tag $Tag) is aborted: $why"
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null; Say "producer container $id killed" }
    foreach ($id in @(& docker ps -q --filter 'name=-p7x4-')) { & docker kill $id 2>$null | Out-Null; Say "job container $id killed" }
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
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what, [int]$pollMs = 1000, [switch]$NoAbort) {
    $script:waitTimedOut = $false
    $awake = 0.0; $last = Get-Date; $lastPower = $last; $lastOom = $last; $lastGuard = $last
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return }
        Start-Sleep -Milliseconds $pollMs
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
    if ($NoAbort) { $script:waitTimedOut = $true; Say "TIMEOUT waiting for $what (no abort: the interruption of this case is missed)"; return }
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
function Hdfs([string]$cmd) { & $hdfs -Command $cmd }
# The job's own log, live from the Docker daemon. The redirect file of the job's process (out\p7x4\<tag>-cells_<case>_<job>_out.txt) is delivered by PowerShell in large delayed blocks
# (the first session of this step saw 245 KB arrive at once, 115 s late), so the moment of a kill is never read from it; the file is read only after the process has exited.
function Get-JobLog([string]$container, [long]$SinceMs = 0) {
    $a = @('logs')
    if ($SinceMs -gt 0) { $a += '--since', (Format-DockerSince -Ms $SinceMs) }
    return @(& docker @a $container 2>&1 | ForEach-Object { "$_" })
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

# the checkpoint and the table files that the interruption left behind (listed while the restarted JVM starts: the new job writes nothing before its streaming query is up)
function Save-State([string]$name, [string]$run, [string]$job) {
    $ckpt = "$workBase/work/$name/checkpoints/$job/$run"
    $st = Get-OpenBatches -OffsetsListing @(Hdfs "hdfs dfs -ls $ckpt/offsets") -CommitsListing @(Hdfs "hdfs dfs -ls $ckpt/commits")
    Hdfs "hdfs dfs -ls -R $outRoot | grep $run-b | sort -k8" | Set-Content "$log`_$name`_tables_after_stop.txt" -Encoding ascii
    Hdfs "hdfs dfs -ls -R $workBase/work/$name/staging/$run" | Set-Content "$log`_$name`_staging_after_stop.txt" -Encoding ascii
    Say "$name after the interruption ($job): planned batches $($st.Planned), committed $($st.Committed), open $($st.Open)"
    return $st
}
function Last-BatchId([string[]]$lines) {
    $l = @($lines | Where-Object { $_ -like 'BATCH {*' }) | Select-Object -Last 1
    if (-not $l) { return -1 }
    return [int](($l.Substring(6) | ConvertFrom-Json).batch)
}
# ---------------------------------------------------------------------------------------------- one case
function Run-Case([pscustomobject]$c) {
    $name = $c.Name; $run = "p7x4-$Tag-$name"
    $wave = "p6.p7x4-$Tag.$name.waveform.chunks"; $catalog = "p6.p7x4-$Tag.$name.catalog.feed"; $trig = "p6.p7x4-$Tag.$name.triggers"
    $waveLog = "p7x4_${Tag}_${name}_wave_log.jsonl"; $catLog = "p7x4_${Tag}_${name}_cat_log.jsonl"
    $uc1 = "seismic-uc1-p7x4-$Tag-$name"; $uc4 = "seismic-uc4-p7x4-$Tag-$name"
    foreach ($f in $waveLog, $catLog) { if (Test-Path -LiteralPath "out\replay\$f") { Stop-All "out\replay\$f exists: use a new -Tag" } }
    if ($env:REPLAY_MEMORY) { Stop-All 'REPLAY_MEMORY is set: the producers run with the default of replay.ps1' }
    $t = [DateTime]::Parse($From).ToUniversalTime()
    $end = $t.AddMinutes($Minutes).ToString('yyyy-MM-ddTHH:mm:ssZ'); $catStart = $t.AddHours(-2).ToString('yyyy-MM-ddTHH:mm:ssZ')
    New-Topic $trig
    $t0 = Get-Date
    $wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) + 1000L * $LeadSeconds
    $pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_$name`_producer_wave_out.txt" -RedirectStandardError "$log`_$name`_producer_wave_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', 'all', '--start', $From, '--end', $end,
        '--speed', "$Speed", '--jitter', '0', '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$waveLog"
    $pc = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_$name`_producer_cat_out.txt" -RedirectStandardError "$log`_$name`_producer_cat_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'catalog', $catalog, '--bootstrap', 'kafka:19092', '--start', $catStart, '--end', $end,
        '--align-at', $From, '--pace-until', $end, '--speed', "$Speed", '--wall-zero', "$wallZero", '--log', "/out/replay/$catLog"
    $null = $pw.Handle; $null = $pc.Handle
    Say "case $name ($($c.Target) $($c.Mode)): producers started (speed $Speed, 40 stations, $From to $end, wall zero in $LeadSeconds s) into $wave and $catalog"
    Wait-Until { ((Topics) -contains $wave) -and ((Topics) -contains $catalog) } 180 'the producers to create their topics'
    # no switch of the configuration except --announce-trigger (a log line at the start of a micro-batch) and the task threads of local mode
    $a1 = @('--topic', $wave, '--output-root', $outRoot, '--work-root', "$workBase/work/$name", '--replay-log', "/out/replay/$waveLog", '--uc4-features', '--model', $model,
            '--mode', 'live', '--run-id', $run, '--triggers-topic', $trig, '--progress-log', '--live-trigger-seconds', '1', '--announce-trigger')
    $a4 = @('uc4_magnitude', '--catalog-topic', $catalog, '--model', $model, '--output-root', $outRoot, '--work-root', "$workBase/work/$name", '--mode', 'live', '--run-id', $run,
            '--triggers-topic', $trig, '--live-trigger-seconds', '1', '--announce-trigger')
    $script:jobName = $uc1; $script:uc3Name = $uc4          # the memory guards: the UC1 container and (in the slot of the second guard) the UC2+UC4 container
    $l1 = "$log`_$name`_uc1_out.txt"; $l4 = "$log`_$name`_uc4_out.txt"
    $j1 = Start-Spark $uc1 '' (@('uc1_triggers') + $a1) "$name`_uc1" 2
    $j4 = Start-Spark $uc4 '768m' $a4 "$name`_uc4" 2
    $nowMs = { [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) }
    Wait-Until { @(ReadLines $l1 | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 240 'the streaming query of UC1'
    Say "UC1 is streaming $([int](($wallZero - (& $nowMs)) / 1000)) s before the replay starts"
    Wait-Until { @(ReadLines $l4 | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 240 'the streaming query of the UC2+UC4 job'
    Say "UC2+UC4 is streaming $([int](($wallZero - (& $nowMs)) / 1000)) s before the replay starts"
    if ((& $nowMs) -ge $wallZero) { Stop-All 'a job was not streaming before the replay began: the lag of this case would include a backlog' }

    # ---- the interruption
    $originMs = [DateTimeOffset]::Parse($Origin).ToUnixTimeMilliseconds(); $alignMs = [DateTimeOffset]::Parse($From).ToUnixTimeMilliseconds()
    $burstWall = Get-EventWallMs -WallZeroMs $wallZero -EventMs $originMs -AlignMs $alignMs -Speed $Speed
    $gate = $burstWall + $c.GateOffsetMs + $GateShiftMs
    $ev = @{ commit_stage = $CommitStage; case = $c.Case; target = $c.Target; mode = $c.Mode; run_id = $run; burst_wall_ms = $burstWall; gate_ms = $gate; kill_delay_ms = $KillDelayMs; gate_shift_ms = $GateShiftMs; wall_zero_ms = $wallZero
             kill_placed = $false }
    $tc = if ($c.Target -eq 'uc1') { $uc1 } else { $uc4 }
    $tl = if ($c.Target -eq 'uc1') { $l1 } else { $l4 }
    $tj = if ($c.Target -eq 'uc1') { $j1 } else { $j4 }
    Say "$name`: the burst starts at wall $burstWall, the gate for $($c.Target) is $gate ($([math]::Round(($gate - (& $nowMs)) / 1000, 1)) s from now)"
    $placed = $false
    if ($c.Mode -eq 'grace') {
        Wait-Until { (& $nowMs) -ge $gate } 400 'the gate of the graceful stop' 20
        $ev.stop_request_ms = & $nowMs
        & docker exec $tc touch /tmp/stop | Out-Null
        Say "$name`: stop file written $($ev.stop_request_ms - $burstWall) ms after the burst start"
        Wait-Until { $tj.HasExited } 300 "$name segment 1 to stop gracefully"
        $placed = $true
    } else {
        Wait-Until { (& $nowMs) -ge ($gate - 1500) } 400 'the gate of the kill' 100
        $script:anchor = $null; $since = $gate - 3000
        Wait-Until { $script:anchor = Find-Anchor -Lines (Get-JobLog $tc $since) -GateMs $gate; $null -ne $script:anchor } 60 "$name`: a micro-batch to start after the gate" 100 -NoAbort
        if (-not $script:waitTimedOut) {
            $anchor = $script:anchor
            $ev.anchor_t_ms = $anchor.T; $ev.anchor_after_burst_ms = $anchor.T - $burstWall
            $hit = $true
            if ($c.Mode -eq 'kill9') {
                Wait-Until { (& $nowMs) -ge ($anchor.T + $KillDelayMs) } 30 "$name`: the kill delay" 10 -NoAbort
            } else {
                $pattern = if ($c.Mode -eq 'killfile') { '^SINK deleted own staging .*/{0}/{1}-b\d+\s*$' -f $c.Table, $run }
                           elseif ($CommitStage -eq 'lastfile') { '^SINK deleted own staging .*/station_health_avro/{0}-b\d+\s*$' -f $run }      # the fixed trigger of a rerun: the last table file of UC1 is in place
                           else { '^SINK \{"batch": \d+, "rows": [1-9]' }
                $script:stageLine = $null
                Wait-Until { $ll = Get-JobLog $tc $since; $ai = Find-Anchor -Lines $ll -GateMs $gate; $k = if ($ai) { Find-LineAfter -Lines $ll -After $ai.Index -Pattern $pattern } else { -1 }; if ($k -ge 0) { $script:stageLine = $ll[$k] }; $k -ge 0 } 90 "$name`: the line that marks the kill stage" 60 -NoAbort
                $hit = -not $script:waitTimedOut
                if ($hit) { $ev.stage_line = $script:stageLine }
            }
            if ($hit) {
                & docker kill $tc | Out-Null
                $ev.kill_ms = & $nowMs; $ev.kill_after_burst_ms = $ev.kill_ms - $burstWall; $placed = $true
                Say "$name`: docker kill of $tc, $($ev.kill_after_burst_ms) ms after the burst start ($($ev.kill_ms - $anchor.T) ms after the batch start $($anchor.T - $burstWall) ms after the burst start)"
                Wait-Until { $tj.HasExited } 120 "$name segment 1 exit"
            }
        }
    }
    if ($placed) {
        $ev.kill_placed = $true
        $ev.exit_ms = & $nowMs; $ev.seg1_exit = $tj.ExitCode
        $seg1 = @(ReadLines $tl)
        $ev.in_flight = [bool](Test-BatchInFlight -Lines $seg1)
        $ev.last_batch_seg1 = Last-BatchId $seg1
        Say "$name`: segment 1 exit $($tj.ExitCode); last committed batch $($ev.last_batch_seg1); a batch was executing at the end of the log: $($ev.in_flight)"
        Wait-Until { -not @(& docker ps -a --filter "name=^$tc$" --format '{{.Names}}') } 60 "removal of $tc"
        $ev.restart_ms = & $nowMs
        $ev.restart_after_kill_ms = $ev.restart_ms - $(if ($ev.kill_ms) { $ev.kill_ms } else { $ev.exit_ms })
        if ($c.Target -eq 'uc1') {
            $l1 = "$log`_$name`_uc1_seg2_out.txt"; $j1 = Start-Spark $uc1 '' (@('uc1_triggers') + $a1) "$name`_uc1_seg2" 2; $tl2 = $l1
        } else {
            $l4 = "$log`_$name`_uc4_seg2_out.txt"; $j4 = Start-Spark $uc4 '768m' $a4 "$name`_uc4_seg2" 2; $tl2 = $l4
        }
        $st = Save-State $name $run $c.Target
        $ev.planned = $st.Planned; $ev.committed = $st.Committed; $ev.open = $st.Open
        $ev.state_listed_before_new_batches = (@(Get-JobLog $tc | Where-Object { $_ -like 'BATCH {*' -or $_ -like 'SINK*' }).Count -eq 0)
        Wait-Until { @(Get-JobLog $tc | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 } 240 "$name segment 2 to stream" 250
        $ev.streaming_ms = & $nowMs
        Wait-Until { @(Get-JobLog $tc | Where-Object { $_ -match '^SINK \{"batch": \d+, "rows": [1-9]' }).Count -ge 1 } 300 "$name segment 2 to write its first batch" 250
        $ev.first_output_ms = & $nowMs
        Say "$name`: segment 2 streaming $([math]::Round(($ev.streaming_ms - $ev.restart_ms) / 1000, 1)) s after the restart; first output $([math]::Round(($ev.first_output_ms - $(if ($ev.kill_ms) { $ev.kill_ms } else { $ev.stop_request_ms })) / 1000, 1)) s after the kill/stop request (poll resolution 0.2 s)"
    } else {
        Say "$name`: THE INTERRUPTION WAS NOT PLACED (no micro-batch or stage line after the gate): the case runs on uninterrupted and is a missed case, to be rerun once"
    }

    # ---- the rest of the cell: as Experiment 2
    $dataSeconds = [int]($Minutes * 60 / $Speed)
    Wait-Until { $pw.HasExited -and $pc.HasExited } ($LeadSeconds + $dataSeconds + 900) 'the producers to finish the slice'
    $total = End-Offsets $wave
    Say "producers exit (waveform $($pw.ExitCode), catalog $($pc.ExitCode)) after $([math]::Round(((Get-Date) - $t0).TotalSeconds)) s; $wave holds $total messages, $catalog $(End-Offsets $catalog)"
    if ($pw.ExitCode -ne 0 -or $pc.ExitCode -ne 0) { Stop-All 'a producer failed' }
    Wait-Until { $j1.HasExited -or (Consumed $l1) -ge $total } 600 'UC1 to consume the topic'
    $caught = [math]::Round(((Get-Date) - $t0).TotalSeconds)
    if (-not $j1.HasExited) { & docker exec $uc1 touch /tmp/stop | Out-Null }
    Wait-Until { $j1.HasExited } 400 'UC1 to stop'
    Say "UC1 exit $($j1.ExitCode), consumed $(Consumed $l1) of $total, $(Batches $l1) batch records in its last segment"
    $script:jobName = $null
    if ($j1.ExitCode -ne 0) { Stop-All 'UC1 failed' }
    Close-Topic $trig $name
    $target = (End-Offsets $trig) + (End-Offsets $catalog)
    Say "trigger topic closed ($(End-Offsets $trig) messages); the UC2+UC4 job has to reach offset sum $target"
    Wait-Until { $j4.HasExited -or (Consumed $l4) -ge $target } 600 'the UC2+UC4 job to read both topics'
    & docker exec $uc4 touch /tmp/stop | Out-Null
    Wait-Until { $j4.HasExited } 240 'the UC2+UC4 job to stop'
    Say "UC2+UC4 exit $($j4.ExitCode), consumed $(Consumed $l4) of $target"
    $script:uc3Name = $null
    $t2 = Get-Date
    if ($j4.ExitCode -ne 0) { Stop-All 'the UC2+UC4 job failed' }
    & docker run --rm --memory 512m --network seismic_default -v "$root\scripts:/s:ro" -v "$root\out:/out" seismic-replay:1 python /s/p7c_container.py dump-topic $trig "/out/p7x4/$Tag-$name`_triggers.jsonl" 2>&1 | Out-Null
    Must "dump of $trig"
    $pf = Start-Spark "seismic-p7x4-fin-$Tag-$name" '1024m' @('finalize_run', '--run-id', $run, '--output-root', $outRoot, '--work-root', "$workBase/work/$name") "$name`_finalize" 2
    Wait-Until { $pf.HasExited } 900 'finalize_run'
    Say "finalize_run exit $($pf.ExitCode)"
    if ($pf.ExitCode -ne 0) { Stop-All 'finalize_run failed' }
    $ev.uc1_container = $uc1; $ev.uc4_container = $uc4; $ev.speed = $Speed; $ev.messages = $total; $ev.export_dir = "p7x4-$Tag"; $ev.wave_log = $waveLog; $ev.cap_case = $c.Case; $ev.rep = $c.Rep
    $ev.uc1_caught_up_s = $caught; $ev.uc1_log_last_segment = [IO.Path]::GetFileName($l1); $ev.uc4_log_last_segment = [IO.Path]::GetFileName($l4)
    Record-Run $name 'fault-tolerance case' $uc1 $t0 $t2 0 $ev
    Stage-Seconds "case $name" $t0
    if (-not $ev.kill_placed) { $script:late += "$name (kill not placed)"; $script:exitCode = 5 }
}
function Run-Cases {
    foreach ($c in $specs) {
        if (Cap-Reached $c.Name) { continue }
        Run-Case $c
    }
    Stop-Sampler; Stop-VmMon
    $script:marker = $null
    Export-Guarded -Path $outRoot -Name "p7x4-$Tag"
    Say "outputs exported to out\export\p7x4-$Tag"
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
Say "session $Kind tag $Tag (defaults of the code; cases: $(($specs | ForEach-Object { $_.Name }) -join ' ')); window $From + $Minutes min at speed $Speed, lead $LeadSeconds s; cap $MaxMinutes min; keep-awake: $kept; power: $power; HEAD $head; origin/main $((& git rev-parse --short origin/main).Trim()); C: free $free GB"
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
if ($true) {
    & $hdfs -Script hdfs-exists.sh -Path $workBase | Out-Null
    if ($LASTEXITCODE -eq 0) { Stop-All "$workBase exists: use a new -Tag" }
}
Say 'services healthy; /seismic listed'
$sessionSeconds = $MaxMinutes * 60 + 1800
Start-VmMon $sessionSeconds
Start-Sampler $sessionSeconds
Log-HostCpu -Start          # the host CPU at the start of the session
$sessionStart = Get-Date

# ---------------------------------------------------------------------------------------------- the session
Run-Cases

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
