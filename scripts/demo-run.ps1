# Phase 8i: the live part of the demo in one command. Scratch only: topics p6.demo-<tag>.*, output below /spike/demo/<tag>; never /seismic, never seis.*.
#   .\scripts\demo-run.ps1
# The sequence: demo-start -NoHive (READY needed; the live part runs WITHOUT HiveServer2 and the metastore, which must not be running) -> a new tag from the date
# and time (an existing topic, HDFS folder or log of the tag stops the script) -> the three demo topics are created as the producers would create them (waveform 12
# partitions, catalog 1, derived triggers 1; retention -1) -> UC1 (--uc4-features) and the UC2+UC4 job (model eew_magnitude v1) start and are awaited until both
# queries run -> only then the waveform and the catalog producer start, with one shared --wall-zero <LeadSeconds> (30) in the future: the warm-up goes out at
# once, the countdown on screen ends when real time starts -> the live view prints one line per event -> at the end of the window the jobs read everything that is left: UC1 until its offsets
# reach the end of the waveform topic, then the trigger topic is closed (end_of_input) and the UC2+UC4 job reads until both of its topics are consumed; both stop
# gracefully (stop file) -> a last dump of the output files, the summary, the checks.
# Data 2019-07-06 03:17:00 to 03:22:00 UTC with a fast warm-up: the producers (course options --start 03:17:00 --align-at 03:19:00 --end 03:22:00 --speed 1,
# one shared --wall-zero) send the 2 minutes before 03:19:00 at once and the rest in real time, so the detectors have the same history as in 8g (start
# 03:17:00) when the M7.1 (03:19:53.040) arrives; a 03:19:00 start gave an extra CLC trigger 9.6 s before it (rehearsal 2). The 5 dev stations, speed 1.
# Checked: both jobs have read the warm-up before the M7.1 data is sent (wall clock), and the trigger rows from the M7.1 origin on equal those of 8g runs
# a and b apart from run_id and emitted_wall_ms (docs/results/p8g-m71-triggers.json; if it is missing: "comparison skipped", the demo still completes). Live settings of Phase 7 (scripts/p7g.ps1, live): a 1 s micro-batch (--live-trigger-seconds 1) for both jobs, UC1 with the driver default of
# spark-submit.ps1 (640m) and --progress-log, the UC2+UC4 job with 768m; no other switch, rules and models v1.
# The live view (scripts/demo_lib.py view, in this window) only reads: triggers from a Kafka follower (scripts/demo_follow.py, container seismic-demoview-<tag>),
# candidates and predictions from dumps of the output folders taken through the HDFS client container (one after the other, about every 10 s). Each line says
# when it reached the screen; a polled value never claims a better latency than its poll.
# Guards (a hit stops ONLY this run's own containers: producers, UC1, UC2+UC4, follower; the services keep running and nothing is retried or tuned): UC1 container
# > 1,900 MiB; stack > 5,632 MiB (every seismic-* container plus this run's producers); the power watchdog (battery, or a gap of more than 60 s between two polls);
# C: free below -MinFreeGB (4), or a drop of more than 1.0 GB since the start while less than 20 GB is free (9j, Get-CDropVerdict; with 20 GB or more free
# the drop is shown once as a note and the run goes on); OutOfMemoryError in a job log; after the run, a restart or an OOM event of a service.
# Logs and summaries: out\demo\demo_<tag>_* (not committed). The cluster stays up for scripts\demo-hive.ps1; stop it with scripts\demo-stop.ps1.
# Every phase ends by itself: each wait has a limit and every external call is bounded (scripts\demo_bounded.ps1); a limit that is reached stops the run with
# "TIMEOUT after N s: <what>" and exit code 1 (demo-start 1800 s, the jobs' start -JobReadySec, the window -LeadSeconds + 480 s, the reads 600 s each, the stops
# 400 and 240 s, the last dump 600 s, the end of input 300 s, every docker call 30 to 120 s).
param([double]$MinFreeGB = 4, [double]$Uc1LimitMiB = 1900, [double]$StackLimitMiB = 5632, [int]$LeadSeconds = 30, [int]$JobReadySec = 300, [int]$PhaseTimeoutSec = 1500,
      [int]$PollGapSec = 2, [int]$StartTimeoutSec = 1800)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
[Environment]::CurrentDirectory = $root   # Set-Location does not move the .NET process folder; relative [IO.File] paths
                                          # (Read-OomScan, ReadLines) resolve against it (rehearsal 2026-12-25, try 1)
$py = Join-Path $root '.venv\Scripts\python.exe'
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\demo', 'out\replay' | Out-Null
. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
. (Join-Path $PSScriptRoot 'p7f-guard.ps1')
. (Join-Path $PSScriptRoot 'demo_bounded.ps1')
$rn = Invoke-Native -Exe $py -Arguments @('-B', 'scripts\demo_lib.py', 'names') -TimeoutSec 60
if ($rn.Exit -ne 0) { Write-Host "demo_lib names failed (exit $($rn.Exit), timed out $($rn.TimedOut))"; exit 1 }
$N = ($rn.Lines -join '') | ConvertFrom-Json
$tag = $N.tag; $log = $N.log; $events = "$log`_events.txt"
$model = '/work/conf/models/eew_magnitude.v1.json'
# data 03:17:00 to 03:22:00; everything before the align time 03:19:00 (the warm-up) is sent at once, the rest in real time from the wall zero
$ws = $N.window[0]; $al = $N.window[1]; $we = $N.window[2]
$catStart = ([DateTime]::Parse($al).ToUniversalTime().AddHours(-2)).ToString('yyyy-MM-ddTHH:mm:ssZ')
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$pollsRel = "$log`_polls"
$inv = [Globalization.CultureInfo]::InvariantCulture
$S = [ordered]@{ tag = $tag; run_id = $N.run_id; topics = @($N.wave, $N.catalog, $N.triggers); output_root = $N.out; work_root = $N.work; window = @($ws, $we); align_at = $al; speed = 1; stations = 'dev (5)'
                 settings = [ordered]@{ uc1 = 'live, --live-trigger-seconds 1, --uc4-features, --model eew_magnitude v1, --progress-log, driver 640m (default of spark-submit.ps1), MALLOC_ARENA_MAX 2 (default), local[2]'
                                         uc2_uc4 = 'live, --live-trigger-seconds 1, --model eew_magnitude v1, driver 768m, local[2]'; lead_seconds = $LeadSeconds; rules = 'conf/rules.v1.json'; uc4_config = 'conf/uc4.v1.json' }
                 guards_fired = @(); aborted = $false; completed = $false; times = [ordered]@{} }
$script:marks = @(); $script:viewer = $null; $script:sampler = $null; $script:vmProc = $null; $script:pw = $null; $script:pc = $null; $script:job1 = $null; $script:job2 = $null
$script:poll = $null; $script:pollN = 0; $script:pollTimeouts = 0; $script:stopping = $false; $script:pollEnd = Get-Date; $script:polling = $false; $script:pollSecs = @()
$script:last = Get-Date; $script:lastPower = Get-Date; $script:lastGuard = Get-Date; $script:lastDisk = Get-Date; $script:lastOom = Get-Date; $script:oomPos = @{}
$script:uc1Seen = 0.0; $script:uc4Seen = 0.0; $script:stackSeen = 0.0; $script:prodSeen = 0.0

function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l
    for ($i = 0; $i -lt 25; $i++) { try { Add-Content $events $l -Encoding ascii -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 } }
}
function Stamp([string]$key, [datetime]$t) { $S.times[$key] = $t.ToString('yyyy-MM-ddTHH:mm:ss.fff') }
function Secs($a, $b) { if ($null -eq $a -or $null -eq $b) { return $null } return [math]::Round(($b - $a).TotalSeconds, 1) }
function Save-Summary { [IO.File]::WriteAllText((Join-Path $root "$log`_summary.json"), ($S | ConvertTo-Json -Depth 8), (New-Object Text.UTF8Encoding($false))) }
function ReadLines([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    try { $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite'); $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd(); $fs.Dispose() } catch { return @() }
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
function Started([string]$path) { return @(ReadLines $path | Where-Object { $_ -like 'QUERY_STARTED*' }).Count -ge 1 }
# bounded external calls: a timeout stops the run (Stop-All) with a clear message and exit code 1; $LASTEXITCODE carries the exit code of the call
function Nat([int]$sec, [string]$what, [object[]]$arguments, [string]$exe = 'docker') {
    $r = Invoke-Native -Exe $exe -Arguments $arguments -TimeoutSec $sec -What $what
    if ($r.TimedOut) { Stop-All "TIMEOUT after $sec s: $what" }
    $global:LASTEXITCODE = $r.Exit
    return $r.Lines
}
function Ps1([int]$sec, [string]$what, [string]$command, [object[]]$arguments, [switch]$Stream) {
    $r = Invoke-Bounded -Command $command -Arguments $arguments -TimeoutSec $sec -What $what -Stream:$Stream
    if ($r.TimedOut) { Stop-All "TIMEOUT after $sec s: $what" }
    $global:LASTEXITCODE = $r.Exit
    return $r.Lines
}
function Topics { return @(Nat 120 'list the Kafka topics' @('exec', 'seismic-kafka-1', '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'kafka:19092', '--list')) }
function End-Offsets([string]$topic) {
    $sum = 0
    foreach ($line in @(Nat 120 "end offsets of $topic" @('exec', 'seismic-kafka-1', '/opt/kafka/bin/kafka-get-offsets.sh', '--bootstrap-server', 'kafka:19092', '--topic', $topic))) { if ($line -match ':(\d+)$') { $sum += [long]$Matches[1] } }
    return $sum
}
function New-Topic([string]$topic, [int]$partitions) {
    $null = Nat 120 "create $topic" @('exec', 'seismic-kafka-1', '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'kafka:19092', '--create', '--topic', $topic, '--partitions', "$partitions",
                                     '--replication-factor', '1', '--config', 'retention.ms=-1')
    if ($LASTEXITCODE -ne 0) { Stop-All "create $topic failed" }
    Say "topic $topic created ($partitions partition(s), retention -1, as the producer would create it)"
}
function Service-State { return @($services | ForEach-Object { "$_ " + ((Nat 60 "inspect $_" @('inspect', $_, '--format', '{{.RestartCount}} {{.State.StartedAt}} {{.State.Running}} {{.State.OOMKilled}}')) -join ' ') }) }
# this run's replay containers (producers, end-of-input feeder): the image seismic-replay:1 and a command that names a topic of this tag. Never calls Stop-All
# (Stop-All uses it): a docker ps that does not answer in 30 s gives an empty list.
function My-Replay {
    $mine = @()
    $r = Invoke-Native -Exe docker -Arguments @('ps', '--no-trunc', '--filter', 'ancestor=seismic-replay:1', '--format', '{{.ID}}|{{.Names}}|{{.Command}}') -TimeoutSec 30
    foreach ($l in @($r.Lines)) {
        $p = $l.Split('|', 3)
        if ($p.Count -eq 3 -and $p[2] -like "*p6.demo-$tag.*" -and $p[1] -ne $N.follow) { $mine += [pscustomobject]@{ id = $p[0]; name = $p[1] } }
    }
    return $mine
}
# Stops ONLY this run: its replay containers, UC1, UC2+UC4 and the follower, and the host processes this script started (spark-submit, producers, the HDFS poll,
# the view). docker compose run may still be creating a job container when a guard fires, so the names are checked again until neither a container nor a host
# process of this run is left (at most 90 s; then the host processes are ended with their children). The services keep running; nothing is deleted.
function Stop-All([string]$why) {
    if ($script:stopping) { exit 1 }
    $script:stopping = $true
    Say "STOPPED, the demo run $tag is aborted: $why"
    $S.aborted = $true; $S.abort_reason = $why; $S.guards_fired += $why
    $own = @($N.uc1, $N.uc4, $N.follow)
    $hosts = @($script:job1, $script:job2, $script:pw, $script:pc | Where-Object { $_ })
    $killed = @(); $tk = Get-Date; $forced = @()
    while ($true) {
        $targets = @(My-Replay | ForEach-Object { $_.name })
        $r = Invoke-Native -Exe docker -Arguments @('ps', '--format', '{{.Names}}') -TimeoutSec 30
        $targets += @($r.Lines | Where-Object { $own -contains $_ })
        foreach ($c in $targets) { $null = Invoke-Native -Exe docker -Arguments @('kill', $c) -TimeoutSec 30; if ($killed -notcontains $c) { $killed += $c } }
        $alive = @($hosts | Where-Object { -not $_.HasExited })
        if (-not $targets.Count -and -not $alive.Count) { break }
        if (((Get-Date) - $tk).TotalSeconds -gt 90) { foreach ($p in $alive) { Stop-ProcessTree $p.Id; $forced += $p.Id }; break }
        Start-Sleep -Seconds 2
    }
    foreach ($m in @($script:marks)) { New-Item -ItemType File -Force $m | Out-Null }
    if ($script:poll) { if (-not $script:poll.WaitForExit(60000)) { Stop-ProcessTree $script:poll.Id; $forced += $script:poll.Id } }
    if ($script:viewer) { if (-not $script:viewer.WaitForExit(5000)) { Stop-ProcessTree $script:viewer.Id } }
    $left = @((Invoke-Native -Exe docker -Arguments @('ps', '-a', '--format', '{{.Names}}') -TimeoutSec 30).Lines | Where-Object { $own -contains $_ })
    $S.stopped_containers = $killed; $S.forced_host_processes = $forced; $S.containers_left = $left
    Say ("stopped this run's containers: {0}; host processes ended by force: {1}; containers of this run left: {2}; the services keep running (scripts\demo-stop.ps1 stops them)" -f `
        $(if ($killed.Count) { $killed -join ', ' } else { 'none was running' }), $(if ($forced.Count) { $forced -join ', ' } else { 'none' }), $(if ($left.Count) { $left -join ', ' } else { 'none' }))
    Save-Summary
    exit 1
}
# one HDFS poll at a time in the background (the client container has a fixed name); a finished poll is renamed .part -> .txt for the view
function Poll-Step {
    if ($script:poll) {
        if (-not $script:poll.HasExited) {
            if (((Get-Date) - $script:pollStart).TotalSeconds -le 120) { return }
            # a poll that hangs is ended (only the view loses that poll); the run goes on
            Stop-ProcessTree $script:poll.Id; [void]$script:poll.WaitForExit(10000)
            Say "TIMEOUT after 120 s: HDFS poll $($script:pollN) for the view was ended"
            $script:pollTimeouts++
        }
        $part = Join-Path $root $script:pollPart
        if (Test-Path -LiteralPath $part) { Move-Item -LiteralPath $part -Destination ($part -replace '\.part$', '.txt') -Force }
        $script:pollSecs += [math]::Round(((Get-Date) - $script:pollStart).TotalSeconds, 1)
        $script:poll = $null; $script:pollEnd = Get-Date
        return
    }
    if (-not $script:polling -or ((Get-Date) - $script:pollEnd).TotalSeconds -lt $PollGapSec) { return }
    $script:pollN++
    $script:pollPart = "$pollsRel\poll_{0:D4}.part" -f $script:pollN
    $cmd = "mkdir -p /tmp/d; hdfs dfs -get $($N.out)/live/candidates_avro $($N.out)/live/predictions_avro /tmp/d/; echo TAR; tar -C /tmp/d -cf - . | base64 -w0; echo"
    $script:pollStart = Get-Date
    $script:poll = Start-Process powershell -PassThru -WindowStyle Hidden -ArgumentList '-NoProfile', '-File', $hdfs, '-Command', ('"' + $cmd + '"'), '-Out', $script:pollPart
    $null = $script:poll.Handle
}
function Last-Stats {
    $l = @(ReadLines "$log`_samples.jsonl" | Where-Object { $_ }) | Select-Object -Last 1
    if (-not $l) { return $null }
    try { return ($l | ConvertFrom-Json).stats } catch { return $null }
}
function Guard-Tick([string]$what) {
    Poll-Step
    $now = Get-Date; $step = ($now - $script:last).TotalSeconds; $script:last = $now
    $line = $null
    if (($now - $script:lastPower).TotalSeconds -ge 30) { $line = Get-PowerLine; $script:lastPower = $now }
    $v = Get-WatchdogVerdict -StepSeconds $step -PowerLine $line
    if ($v.Abort) { Stop-All "power watchdog: $($v.Reason), while waiting for $what" }
    if (($now - $script:lastGuard).TotalSeconds -ge 5) {
        $script:lastGuard = $now
        $st = Last-Stats
        if ($st) {
            $prod = @(My-Replay | ForEach-Object { $_.name })
            $stack = 0.0; $pm = 0.0
            foreach ($p in $st.PSObject.Properties) {
                if ($p.Name -like 'seismic-*') { $stack += [double]$p.Value }
                elseif ($prod -contains $p.Name) { $stack += [double]$p.Value; $pm += [double]$p.Value }
            }
            $u1 = [double]$st.($N.uc1); $u4 = [double]$st.($N.uc4)
            $script:uc1Seen = [math]::Max($script:uc1Seen, $u1); $script:uc4Seen = [math]::Max($script:uc4Seen, $u4)
            $script:stackSeen = [math]::Max($script:stackSeen, $stack); $script:prodSeen = [math]::Max($script:prodSeen, $pm)
            if ($u1 -gt $Uc1LimitMiB) { Stop-All "UC1 memory guard: $u1 MiB, more than $([int]$Uc1LimitMiB) MiB, while waiting for $what" }
            if ($stack -gt $StackLimitMiB) { Stop-All "stack guard: seismic-* containers and the producers use $([math]::Round($stack)) MiB, more than $([int]$StackLimitMiB) MiB, while waiting for $what" }
        }
    }
    if (($now - $script:lastDisk).TotalSeconds -ge 30) {
        $script:lastDisk = $now; $cf = (Get-PSDrive C).Free / 1GB
        $vc = Get-CFreeVerdict -FreeGB $cf -MinGB $MinFreeGB
        if ($vc.Abort) { Stop-All $vc.Reason }
        $vd = Get-CDropVerdict -BeforeGB $script:cBefore -FreeGB $cf
        if ($vd.Abort) { Stop-All $vd.Reason }
        if ($vd.Note -and -not $script:cDropNoted) { $script:cDropNoted = $true; Say $vd.Note }
    }
    if (($now - $script:lastOom).TotalSeconds -ge 30) {
        $script:lastOom = $now
        foreach ($f in "$log`_uc1_out.txt", "$log`_uc1_err.txt", "$log`_uc4_out.txt", "$log`_uc4_err.txt") {
            $pos = if ($script:oomPos.ContainsKey($f)) { [long]$script:oomPos[$f] } else { [long]0 }
            $r = Read-OomScan -Path $f -Position $pos; $script:oomPos[$f] = $r.Position
            if ($r.Found) { Stop-All "OutOfMemoryError or GC overhead in $f" }
        }
    }
}
# The power watchdog measures the time between two polls of one guarded wait: it starts again with each wait, so a step that ran without polls before it
# (demo-start, creating the topics) is never read as a suspension.
function Reset-Watchdog { $script:last = Get-Date }
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $t = Get-Date
    Reset-Watchdog
    while (-not (& $cond)) {
        if (((Get-Date) - $t).TotalSeconds -gt $timeoutSec) { Stop-All "TIMEOUT after $timeoutSec s waiting for $what" }
        Start-Sleep -Milliseconds 1000
        Guard-Tick $what
    }
}
function Start-Spark([string]$container, [string]$driverMemory, [string[]]$arguments, [string]$label) {
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $driverMemory
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$label`_out.txt" -RedirectStandardError "$log`_$label`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null
    Say "$label started (container $container)"
    return $p
}
# the warm-up check (scripts/demo_lib.py warmup, about every 2 s until it is decided): the view shows its result from the same file ($N.warmup)
function Warmup-Step {
    if ($script:wuDone -or ((Get-Date) - $script:wuLast).TotalSeconds -lt 2) { return }
    $script:wuLast = Get-Date
    $o = (Nat 60 'demo_lib warmup' @('-B', 'scripts\demo_lib.py', 'warmup', '--tag', $tag, '--wall-zero', "$wallZero", '--follow', "$log`_follow.jsonl",
                                      '--uc1', "$log`_uc1_out.txt", '--uc4', "$log`_uc4_out.txt", '--state', $N.warmup) $py) -join ''
    try { $w = $o | ConvertFrom-Json } catch { return }
    if ($w.uc1_wall_ms -and -not $script:wuUc1) {
        $script:wuUc1 = $true; Stamp 'warmup_read_by_uc1' ([DateTimeOffset]::FromUnixTimeMilliseconds([long]$w.uc1_wall_ms).LocalDateTime)
        Say "warm-up: UC1 has read the $($w.warmup_messages.wave) waveform messages sent before the wall zero (targets stable: $($w.stable))"
    }
    if ($w.phase -eq 'done' -or $w.phase -eq 'failed') {
        $script:wuDone = $true; $S.warmup = $w
        if ($w.phase -eq 'done') {
            Stamp 'warmup_read_by_both' ([DateTimeOffset]::FromUnixTimeMilliseconds([long]$w.consumed_wall_ms).LocalDateTime)
            Say ("warm-up read by both jobs, {0} s before the M7.1 data is sent (wall clock); before the M7.1: {1}" -f $w.before_m71_wall_s, $w.before_m71)
        } else { Say "warm-up check failed: $($w.reason)" }
    }
}
function Follow-Offsets {
    $l = @(ReadLines "$log`_follow.jsonl" | Where-Object { $_ -like '*"kind": "offsets"*' }) | Select-Object -Last 1
    if (-not $l) { return $null }
    try { return $l | ConvertFrom-Json } catch { return $null }
}

# ---------------------------------------------------------------------------------------------- before anything is started
if (@(Get-ChildItem -Path 'out\demo' -Filter "demo_$tag`_*" -ErrorAction SilentlyContinue).Count) { Write-Host "out\demo\demo_$tag`_* exists: run again in a second"; exit 2 }
$t0 = Get-Date; Stamp 'command_start' $t0
Say "demo-run ${tag}: data $ws to $we (warm-up before $al sent at once, real time from $al), 5 dev stations, speed 1; topics p6.demo-$tag.*, output $($N.out), run id $($N.run_id)"
$S.head = ((Nat 60 'git rev-parse' @('rev-parse', '--short', 'HEAD') 'git') -join '').Trim(); $S.dirty_paths = @(Nat 60 'git status' @('status', '--porcelain') 'git').Count
$rulesBefore = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower(); $S.rules_sha256_before = $rulesBefore
$script:cBefore = [math]::Round((Get-PSDrive C).Free / 1GB, 2); $S.c_free_gb_start = $script:cBefore; $script:cDropNoted = $false
Say "HEAD $($S.head) ($($S.dirty_paths) changed or untracked paths); rules hash $rulesBefore; C: free $($script:cBefore) GB (guard $MinFreeGB GB; a drop of more than 1.0 GB stops the run only while less than 20 GB is free)"
if ($script:cBefore -lt $MinFreeGB) { Say 'C: below the guard: stopped'; Save-Summary; exit 3 }
if ((Get-PowerLine) -ne 'Online') { Say 'on battery: stopped (the demo runs on mains power only)'; Save-Summary; exit 3 }
try {
    if (-not ('Native.Power' -as [type])) { Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);' }
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
if (-not $kept) { Say 'keep-awake refused: stopped'; Save-Summary; exit 3 }
Say "rclone processes (listed, never touched): $(@(Get-Process -Name rclone -ErrorAction SilentlyContinue).Count)"
foreach ($f in $N.wave_log, $N.cat_log) { if (Test-Path -LiteralPath "out\replay\$f") { Say "out\replay\$f exists: stopped"; Save-Summary; exit 2 } }
function Hive-Refusal([string]$when) {
    $f = "$log`_running_$when.txt"
    [IO.File]::WriteAllText((Join-Path $root $f), ((Nat 60 'docker ps' @('ps', '--format', '{{.Names}}')) -join "`n"), (New-Object Text.UTF8Encoding($false)))
    $msg = (Nat 60 'demo_lib hive-running' @('-B', 'scripts\demo_lib.py', 'hive-running', '--text', $f) $py) -join ' '
    if ($LASTEXITCODE -ne 0) { Say "REFUSED: $msg"; $S.refused = $msg; Save-Summary; exit 2 }
}
$null = Nat 120 'docker info' @('info', '--format', '{{.ServerVersion}}')
if ($LASTEXITCODE -eq 0) {
    Hive-Refusal 'before'
    $foreign = @((Nat 60 'docker ps' @('ps', '--format', '{{.Names}} {{.Image}}')) | Where-Object { $_ -and $_ -notmatch '^seismic-' })
    Say "foreign containers running (listed, never touched): $($foreign.Count) [$($foreign -join '; ')]"
}

# ---------------------------------------------------------------------------------------------- demo-start without Hive
Say 'demo-start -NoHive'
$null = Ps1 $StartTimeoutSec 'demo-start -NoHive (READY)' "$PSScriptRoot\demo-start.ps1" @('-NoHive', '-ResultsFile', "$log`_start_results.jsonl") -Stream
$rcStart = $LASTEXITCODE
$tReady = Get-Date; Stamp 'ready' $tReady
$S.demo_start_exit = $rcStart; $S.start_to_ready_s = Secs $t0 $tReady
if ($rcStart -ne 0) { Say "demo-start did not reach READY (exit $rcStart): stopped, nothing else is started"; $S.aborted = $true; $S.abort_reason = 'NOT READY'; Save-Summary; exit 1 }
Say "READY after $($S.start_to_ready_s) s"
Hive-Refusal 'after'
$topics = @(Topics)
$tf = "$log`_topics_before.txt"; [IO.File]::WriteAllText((Join-Path $root $tf), ($topics -join "`n"), (New-Object Text.UTF8Encoding($false)))
$null = Ps1 180 "HDFS test of $($N.root)" $hdfs @('-Script', 'hdfs-exists.sh', '-Path', $N.root)
$exists = [int]($LASTEXITCODE -eq 0)
$chk = (Nat 60 'demo_lib check-tag' @('-B', 'scripts\demo_lib.py', 'check-tag', '--tag', $tag, '--topics', $tf, '--hdfs-exists', "$exists") $py) -join ''
if ($LASTEXITCODE -ne 0) { Say "REFUSED: the tag is in use: $chk"; $S.refused = $chk; Save-Summary; exit 2 }
$S.seis_topics_before = @($topics | Where-Object { $_ -like 'seis.*' }).Count
$before = Service-State
$since = ((Nat 60 'docker info' @('info', '--format', '{{.SystemTime}}')) -join '').Substring(0, 19) + 'Z'

# ---------------------------------------------------------------------------------------------- samplers, topics, follower, jobs
$m1 = "$log`_samples.stop"; $m2 = "$log`_vm.stop"; $mf = "$log`_follow.stop"; $mv = "$log`_view.stop"
foreach ($m in $m1, $m2, $mf, $mv) { Remove-Item $m -ErrorAction SilentlyContinue }
$script:marks = @($m1, $m2, $mf, $mv)
$script:sampler = Start-Process $py -ArgumentList @('-B', 'scripts\p7c_sample.py', '--out', "$log`_samples.jsonl", '--marker', $m1, '--max-seconds', "$($PhaseTimeoutSec + 900)") -PassThru -WindowStyle Hidden `
    -RedirectStandardOutput "$log`_sampler_out.txt" -RedirectStandardError "$log`_sampler_err.txt"
$script:vmProc = Start-Process $py -ArgumentList @('-B', 'scripts\p7f_vmsample.py', '--out', "$log`_vm_samples.jsonl", '--marker', $m2, '--max-seconds', "$($PhaseTimeoutSec + 900)") -PassThru -WindowStyle Hidden `
    -RedirectStandardOutput "$log`_vm_out.txt" -RedirectStandardError "$log`_vm_err.txt"
$null = $script:sampler.Handle; $null = $script:vmProc.Handle
New-Item -ItemType Directory -Force $pollsRel | Out-Null
New-Topic $N.wave 12
New-Topic $N.catalog 1
New-Topic $N.triggers 1
$fname = Split-Path -Leaf "$log`_follow.jsonl"; $fstop = Split-Path -Leaf $mf
$null = Nat 120 'start the Kafka follower' @('run', '-d', '--rm', '--name', $N.follow, '--network', 'seismic_default', '--memory', '256m', '-v', "$root\scripts:/s:ro", '-v', "$root\out\demo:/o",
    'seismic-replay:1', 'python', '/s/demo_follow.py', '--triggers', $N.triggers, '--wave', $N.wave, '--catalog', $N.catalog, '--out', "/o/$fname", '--marker', "/o/$fstop")
if ($LASTEXITCODE -ne 0) { Stop-All 'the Kafka follower did not start' }
Say "Kafka follower started (container $($N.follow), reads $($N.triggers) only)"
$uc1Args = @('uc1_triggers', '--topic', $N.wave, '--output-root', $N.out, '--work-root', $N.work, '--replay-log', "/out/replay/$($N.wave_log)", '--uc4-features', '--model', $model,
             '--mode', 'live', '--run-id', $N.run_id, '--triggers-topic', $N.triggers, '--progress-log', '--live-trigger-seconds', '1')
$uc4Args = @('uc4_magnitude', '--catalog-topic', $N.catalog, '--model', $model, '--output-root', $N.out, '--work-root', $N.work, '--mode', 'live', '--run-id', $N.run_id,
             '--triggers-topic', $N.triggers, '--live-trigger-seconds', '1')
$S.uc1_args = $uc1Args -join ' '; $S.uc4_args = $uc4Args -join ' '
$tJobs = Get-Date; Stamp 'jobs_started' $tJobs
$script:job1 = Start-Spark $N.uc1 '' $uc1Args 'uc1'
$script:job2 = Start-Spark $N.uc4 '768m' $uc4Args 'uc4'
Say 'waiting until both jobs run their streaming query (no data flows yet)'
Wait-Until { (Started "$log`_uc1_out.txt") -and (Started "$log`_uc4_out.txt") -or $script:job1.HasExited -or $script:job2.HasExited } $JobReadySec 'both jobs to start'
if ($script:job1.HasExited -or $script:job2.HasExited) { Stop-All "a job ended before it was ready (UC1 exited $($script:job1.HasExited), UC2+UC4 exited $($script:job2.HasExited))" }
$tJobsReady = Get-Date; Stamp 'jobs_ready' $tJobsReady
$S.jobs_start_to_ready_s = Secs $tJobs $tJobsReady
Say "JOBS READY: UC1 and the UC2+UC4 job run their queries ($($S.jobs_start_to_ready_s) s after their start)"

# ---------------------------------------------------------------------------------------------- go: the producers with a wall zero in the future, the view
$wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) + 1000L * $LeadSeconds
$S.wall_zero_ms = $wallZero
$wzLocal = [DateTimeOffset]::FromUnixTimeMilliseconds($wallZero).LocalDateTime; Stamp 'wall_zero' $wzLocal
$m71Ms = 1562383193040L; $alMs = [long]([DateTimeOffset]::Parse($al).ToUnixTimeMilliseconds())
Stamp 'm71_origin_on_wall_clock' ([DateTimeOffset]::FromUnixTimeMilliseconds($wallZero + $m71Ms - $alMs).LocalDateTime)
$script:wuDone = $false; $script:wuUc1 = $false; $script:wuLast = (Get-Date).AddSeconds(-10)
$script:pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_wave_out.txt" -RedirectStandardError "$log`_producer_wave_err.txt" `
    -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $N.wave, '--bootstrap', 'kafka:19092', '--stations', 'dev', '--start', $ws, '--align-at', $al, '--end', $we,
    '--speed', '1', '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$($N.wave_log)"
$script:pc = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_cat_out.txt" -RedirectStandardError "$log`_producer_cat_err.txt" `
    -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'catalog', $N.catalog, '--bootstrap', 'kafka:19092', '--start', $catStart, '--end', $we,
    '--align-at', $al, '--pace-until', $we, '--speed', '1', '--wall-zero', "$wallZero", '--log', "/out/replay/$($N.cat_log)"
$null = $script:pw.Handle; $null = $script:pc.Handle
Say ("GO: producers started; warm-up {0} to {1} sent at once, real time from {1} at wall zero {2:HH:mm:ss.fff}; catalog from {3} (history before {1} at once); same align time and wall zero, speed 1" -f $ws, $al, $wzLocal, $catStart)
$script:viewer = Start-Process $py -NoNewWindow -PassThru -ArgumentList @('-B', 'scripts\demo_lib.py', 'view', '--wall-zero', "$wallZero", '--follow', "$log`_follow.jsonl", '--polls', $pollsRel,
    '--marker', $mv, '--log', "$log`_view.jsonl", '--first', "$log`_view_first.json", '--warmup', $N.warmup)
$null = $script:viewer.Handle
$script:polling = $true

$tFirst = $null; $tGo = Get-Date
Reset-Watchdog
while (-not ($script:pw.HasExited -and $script:pc.HasExited)) {
    if (((Get-Date) - $tGo).TotalSeconds -gt ($LeadSeconds + 180 + 300)) { Stop-All "TIMEOUT after $($LeadSeconds + 480) s: the producers did not finish the window" }
    Start-Sleep -Milliseconds 1000
    Guard-Tick 'the producers'
    Warmup-Step
    if (-not $tFirst) { $o = Follow-Offsets; if ($o -and [long]$o.wave -gt 0) { $tFirst = Get-Date; Stamp 'first_data_seen_warmup' $tFirst } }
    if ($script:job1.HasExited -or $script:job2.HasExited) { Stop-All 'a job ended during the replay' }
}
$tProd = Get-Date; Stamp 'producers_ended' $tProd
Say "producers ended (waveform exit $($script:pw.ExitCode), catalog exit $($script:pc.ExitCode))"
if ($script:pw.ExitCode -ne 0 -or $script:pc.ExitCode -ne 0) { Stop-All 'a producer failed' }

# ---------------------------------------------------------------------------------------------- the jobs read everything that is left, then stop gracefully
$total = End-Offsets $N.wave
$S.messages_waveform = $total; $S.messages_catalog = End-Offsets $N.catalog
Wait-Until { $script:job1.HasExited -or (Consumed "$log`_uc1_out.txt") -ge $total } 600 'UC1 to read the waveform topic'
if (-not $script:job1.HasExited) { $null = Nat 60 'stop file for UC1' @('exec', $N.uc1, 'touch', '/tmp/stop') }
Wait-Until { $script:job1.HasExited } 400 'UC1 to stop'
$S.uc1_exit = $script:job1.ExitCode; $S.uc1_batches = Batches "$log`_uc1_out.txt"
Say "UC1 stopped (exit $($S.uc1_exit)), it read $(Consumed "$log`_uc1_out.txt") of $total messages in $($S.uc1_batches) batches"
if ($S.uc1_exit -ne 0) { Stop-All 'UC1 failed' }
$eoi = Ps1 300 "end of input on $($N.triggers)" "$PSScriptRoot\replay.ps1" @('feed_uc2', '--topic', $N.triggers, '--end-of-input')
$rcEoi = $LASTEXITCODE
[IO.File]::WriteAllText((Join-Path $root "$log`_eoi.txt"), (@($eoi) -join "`n"), (New-Object Text.UTF8Encoding($false)))
if ($rcEoi -ne 0) { Stop-All "end of input on $($N.triggers) failed (exit $rcEoi)" }
$target = (End-Offsets $N.triggers) + (End-Offsets $N.catalog)
$S.uc4_target_offsets = $target
Say "trigger topic closed (end_of_input); the UC2+UC4 job reads up to offset sum $target"
Wait-Until { $script:job2.HasExited -or (Consumed "$log`_uc4_out.txt") -ge $target } 600 'the UC2+UC4 job to read both topics'
if (-not $script:job2.HasExited) { $null = Nat 60 'stop file for the UC2+UC4 job' @('exec', $N.uc4, 'touch', '/tmp/stop') }
Wait-Until { $script:job2.HasExited } 240 'the UC2+UC4 job to stop'
$S.uc4_exit = $script:job2.ExitCode; $S.uc4_batches = Batches "$log`_uc4_out.txt"
$tLiveEnd = Get-Date; Stamp 'live_end' $tLiveEnd
Say "UC2+UC4 stopped (exit $($S.uc4_exit)), offset sum $(Consumed "$log`_uc4_out.txt") of $target, $($S.uc4_batches) batches"
if ($S.uc4_exit -ne 0) { Stop-All 'the UC2+UC4 job failed' }

# ---------------------------------------------------------------------------------------------- the last dump, the end of the view, the summary
$script:polling = $false
Wait-Until { -not $script:poll } 180 'the last poll to end'
$finalRel = "$log`_final_dump.txt"
$tables = "$($N.out)/live/triggers_avro $($N.out)/live/candidates_avro $($N.out)/live/predictions_avro $($N.out)/live/station_health_avro $($N.out)/side/candidate_transitions_avro"
$null = Ps1 600 'the last dump of the output files' $hdfs @('-Command', "mkdir -p /tmp/d; hdfs dfs -get $tables /tmp/d/; echo TAR; tar -C /tmp/d -cf - . | base64 -w0; echo", '-Out', $finalRel)
if (-not (Test-Path -LiteralPath $finalRel)) { Stop-All "the last dump wrote no file (exit $LASTEXITCODE)" }
Copy-Item -LiteralPath $finalRel -Destination "$pollsRel\poll_9999_final.txt" -Force
Start-Sleep -Seconds 2
New-Item -ItemType File -Force $mv | Out-Null
if (-not $script:viewer.WaitForExit(30000)) { Stop-ProcessTree $script:viewer.Id; Say 'TIMEOUT after 30 s: the live view did not end on its marker and was ended' }
New-Item -ItemType File -Force $mf | Out-Null; New-Item -ItemType File -Force $m1 | Out-Null; New-Item -ItemType File -Force $m2 | Out-Null
$tw = Get-Date
while (((Get-Date) - $tw).TotalSeconds -lt 60) {
    $left = @((Invoke-Native -Exe docker -Arguments @('ps', '--filter', "name=$($N.follow)", '--format', '{{.Names}}') -TimeoutSec 30).Lines).Count
    if (-not $left -and $script:sampler.HasExited -and $script:vmProc.HasExited) { break }
    Start-Sleep -Seconds 1
}
$S.poll_seconds = $script:pollSecs; $S.polls = $script:pollSecs.Count
if ($script:pollSecs.Count) { $S.poll_seconds_median = ($script:pollSecs | Sort-Object)[[int][math]::Floor(($script:pollSecs.Count - 1) / 2)] }
Say ''
$sumLines = Nat 300 'demo_lib summary' @('-B', 'scripts\demo_lib.py', 'summary', '--dump', $finalRel, '--tag', $tag, '--out', "$log`_run.json") $py
$rcSum = $LASTEXITCODE
foreach ($l in @($sumLines)) { Say $l }
try { $run = Get-Content "$log`_run.json" -Raw | ConvertFrom-Json; $S.run = $run } catch { $run = $null }
# the trigger rows from the M7.1 origin on against 8g runs a and b (docs/results/p8g-m71-triggers.json), apart from run_id and emitted_wall_ms;
# exit 3 = the reference file is missing: "comparison skipped", the demo still completes
$cmpLines = Nat 120 'demo_lib compare-8g' @('-B', 'scripts\demo_lib.py', 'compare-8g', '--dump', $finalRel, '--out', "$log`_compare_8g.json") $py
$rcCmp = $LASTEXITCODE
foreach ($l in @($cmpLines)) { Say $l }
$S.comparison_8g = $(if ($rcCmp -eq 0) { 'equal' } elseif ($rcCmp -eq 3) { 'skipped' } else { 'different' })
$S.triggers_equal_8g = $(if ($rcCmp -eq 3) { $null } else { $rcCmp -eq 0 })
if (-not $S.warmup) { $S.warmup = [ordered]@{ phase = 'undecided'; reason = 'the warm-up check did not finish while the producers ran' } }
$S.warmup_before_m71 = ($S.warmup.phase -eq 'done' -and $S.warmup.before_m71 -eq $true)
Say ("warm-up read by both jobs before the M7.1 data: {0} ({1} s before; phase {2})" -f $S.warmup_before_m71, $S.warmup.before_m71_wall_s, $S.warmup.phase)
try { $S.view = Get-Content "$log`_view_first.json" -Raw | ConvertFrom-Json } catch { }

# ---------------------------------------------------------------------------------------------- memory and the checks after the run
$hs = @(ReadLines "$log`_samples.jsonl" | Where-Object { $_ } | ForEach-Object { try { ($_ | ConvertFrom-Json).stats } catch { } })
$S.samples = $hs.Count
$S.memory_peaks_mib = [ordered]@{ uc1 = $script:uc1Seen; uc2_uc4 = $script:uc4Seen; stack_with_producers = $script:stackSeen; producers = $script:prodSeen; uc1_limit = $Uc1LimitMiB; stack_limit = $StackLimitMiB }
foreach ($svc in 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1', $N.follow) {
    $S.memory_peaks_mib[$svc] = ($hs | ForEach-Object { [double]$_.$svc } | Measure-Object -Maximum).Maximum
}
$vm = @(ReadLines "$log`_vm_samples.jsonl" | Where-Object { $_ } | ForEach-Object { try { $_ | ConvertFrom-Json } catch { } })
if ($vm.Count) { try { $S.vm_min_mem_available_mib = [math]::Round(($vm | ForEach-Object { $_.meminfo_kb.MemAvailable } | Measure-Object -Minimum).Minimum / 1024) } catch { } }
$after = Service-State
$until = ((Nat 60 'docker info' @('info', '--format', '{{.SystemTime}}')) -join '').Substring(0, 19) + 'Z'
$S.oom_events = @(Nat 120 'docker events (oom)' @('events', '--since', $since, '--until', $until, '--filter', 'event=oom') | Where-Object { $_ }).Count
$S.service_state_changed = [bool](Compare-Object $before $after)
$S.seis_topics_after = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
$S.rules_sha256_after = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower()
$S.c_free_gb_end = [math]::Round((Get-PSDrive C).Free / 1GB, 2)
if ($S.service_state_changed) { $S.guards_fired += 'a service restarted'; Say "SERVICE STATE: $($before -join ' | ') -> $($after -join ' | ')" }
if ($S.oom_events -gt 0) { $S.guards_fired += 'oom event' }
Say ("memory peaks (MiB): UC1 {0}, UC2+UC4 {1}, stack incl. producers {2} (guard {3}); oom events {4}; service restarted {5}; seis.* topics {6} -> {7}; rules hash unchanged {8}" -f `
    $script:uc1Seen, $script:uc4Seen, [math]::Round($script:stackSeen), [int]$StackLimitMiB, $S.oom_events, $S.service_state_changed, $S.seis_topics_before, $S.seis_topics_after, ($S.rules_sha256_after -eq $rulesBefore))
$tEnd = Get-Date; Stamp 'end' $tEnd
$S.total_seconds = Secs $t0 $tEnd
$S.completed = ($rcSum -eq 0 -and $run -and $run.m71_ok -and -not $S.guards_fired.Count -and $S.seis_topics_after -eq 0 -and $S.rules_sha256_after -eq $rulesBefore -and
                $S.comparison_8g -ne 'different' -and $S.warmup_before_m71)
Save-Summary
Say ([string]::Format($inv, "RESULT: {0}; tag {1}; run id {2}; command start to READY {3} s, to the end of the live part {4} s; next: .\scripts\demo-hive.ps1", $(if ($S.completed) { 'OK' } else { 'CHECK' }), $tag, $N.run_id, $S.start_to_ready_s, (Secs $t0 $tLiveEnd)))
exit $(if ($S.completed) { 0 } else { 1 })
