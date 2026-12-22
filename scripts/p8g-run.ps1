# Phase 8g: one cold start and the time to the first trigger. Scratch only: topic p6.p8g-<Tag>.waveform.chunks, output below /spike/phase8/p8g-<Tag>; never /seismic, never seis.*.
#   .\scripts\p8g-run.ps1 -Tag a                   cold start 1: all seismic-* containers stopped (stopped here if not), Docker Desktop running
#   .\scripts\p8g-run.ps1 -Tag b -RestartDocker    cold start 2: Docker Desktop fully restarted first (docker desktop stop, then demo-start starts it again), but ONLY when no foreign
#                                                  container is running; otherwise Docker is not restarted, the run is a cold start 1 and the report says so
#   -DockerAlreadyStopped   cold start 2 when Docker Desktop was quit by hand before the run: the script only CHECKS that the engine is down (read-only docker info; exit 3 and nothing started if it
#                                                  still answers), records that in the summary, and never stops or restarts Docker; demo-start starts Docker Desktop itself
#   -FullListing   after the timed part, a full listing of /seismic (with checksums) is taken and compared with -ReferenceListing (nothing removed, nothing changed, 0 new files)
# The sequence of one run: demo-start (with Hive: HiveServer2 runs next to UC1, as in the demo) -> READY -> the waveform producer (5 dev stations CI.CLC, TOW2, SRT, JRC2, SLA, 2019-07-06
# 03:17-03:22 UTC, which contains the M7.1 at 03:19:53, --speed 1) and UC1 live with its defaults (no switch of the configuration; a 10 s micro-batch) are started together -> the first
# message in the topic -> UC1 streaming (its first micro-batch) -> the first trigger file in <output>/live/triggers_avro (polled through the HDFS client container; the HDFS modification
# time of the file is read too) -> the replay ends, UC1 reads the rest and is stopped gracefully -> demo-stop. Times: script start (start of demo-start) to READY, READY to UC1
# streaming, first message to the first trigger, and the total from the cold start to the first visible trigger. Memory peaks of UC1, HiveServer2 and the whole stack.
# Guards (a hit stops the run, kills only this run's own producer and UC1 container, and calls demo-stop -Force; nothing is retried or tuned): UC1 container > 1,900 MiB, stack of all
# seismic-* containers > 5.5 GiB (5,632 MiB), power watchdog (battery, or a gap of more than 60 s between two polls), C: free below -MinFreeGB (4) or a drop of more than 1.0 GB since the
# start, OutOfMemoryError in a job log, a restart or an OOM event of a service. Logs and the summary: out\demo\p8g_<Tag>_* (not committed).
param([Parameter(Mandatory)][string]$Tag, [switch]$RestartDocker, [switch]$DockerAlreadyStopped, [switch]$FullListing, [string]$ReferenceListing = 'out\p7g\k-serve_seismic_after.txt',
      [string]$WindowStart = '2019-07-06T03:17:00Z', [string]$WindowEnd = '2019-07-06T03:22:00Z', [double]$MinFreeGB = 4, [double]$Uc1LimitMiB = 1900, [double]$StackLimitMiB = 5632,
      [int]$PhaseTimeoutSec = 1200)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$py = Join-Path $root '.venv\Scripts\python.exe'
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\demo', 'out\replay' | Out-Null
. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
. (Join-Path $PSScriptRoot 'p7f-guard.ps1')
$log = "out\demo\p8g_$Tag"
$events = "$log`_events.txt"
$wave = "p6.p8g-$Tag.waveform.chunks"
$base = "/spike/phase8/p8g-$Tag"; $outRoot = "$base/out"; $workRoot = "$base/work"        # tables and checkpoints/staging are two folders below the scratch folder (the writer refuses staging inside the tables)
$runId = "p8g-$Tag"
$uc1Name = "seismic-uc1-p8g-$Tag"
$waveLog = "p8g_${Tag}_wave_log.jsonl"
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1', 'seismic-metastore-1', 'seismic-hiveserver2-1'
$script:uc1Pos = @{}
$script:marker = $null; $script:vmMarker = $null; $script:sampler = $null; $script:vmProc = $null; $script:pw = $null; $script:uc1 = $null
$S = [ordered]@{ tag = $Tag; scratch_topic = $wave; output_root = $outRoot; work_root = $workRoot; run_id = $runId; window = @($WindowStart, $WindowEnd); speed = 1; stations = 'dev (5)'; guards_fired = @(); aborted = $false }
function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l
    for ($i = 0; $i -lt 25; $i++) { try { Add-Content $events $l -Encoding ascii -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 } }
}
function Secs($a, $b) { if ($null -eq $a -or $null -eq $b) { return $null } return [math]::Round(($b - $a).TotalSeconds, 1) }
function Save-Summary { [IO.File]::WriteAllText((Join-Path $root "$log`_summary.json"), ($S | ConvertTo-Json -Depth 8), (New-Object Text.UTF8Encoding($false))) }
function My-Producers {
    $mine = @()
    foreach ($id in @(& docker ps -q --filter 'ancestor=seismic-replay:1')) {
        $cmd = (& docker inspect $id --format '{{.Config.Cmd}}') -join ' '
        if ($cmd -like "*$wave*") { $mine += $id }
    }
    return $mine
}
function Stop-All([string]$why) {
    Say "STOPPED, the run $Tag is aborted: $why"
    $S.aborted = $true; $S.abort_reason = $why; $S.guards_fired += $why
    foreach ($id in @(My-Producers)) { & docker kill $id *> $null; Say "producer container $id killed" }
    & docker kill $uc1Name *> $null
    if ($script:marker) { New-Item -ItemType File -Force $script:marker | Out-Null }
    if ($script:vmMarker) { New-Item -ItemType File -Force $script:vmMarker | Out-Null }
    & "$PSScriptRoot\demo-stop.ps1" -Force -JsonFile "$log`_stop.json" | Out-Null
    Report-Stop "$log`_stop.json"
    Save-Summary
    exit 1
}
function Report-Stop([string]$file) {
    try {
        $j = Get-Content (Join-Path $root $file) -Raw | ConvertFrom-Json
        Say ("demo-stop: compose stop exit {0} after {1} s" -f $j.compose_stop_exit, ([double]$j.compose_stop_seconds).ToString('0.0', [Globalization.CultureInfo]::InvariantCulture))
        foreach ($x in @($j.services)) { Say ("demo-stop: {0} exit code {1}, OOMKilled {2}, ended {3} s after the start of the stop" -f $x.service, $x.exit_code, $x.oom_killed, ([double]$x.ended_after_s).ToString('0.0', [Globalization.CultureInfo]::InvariantCulture)) }
    } catch { Say "demo-stop: no report ($file)" }
}
function Topics { & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list }
function End-Offsets([string]$topic) {
    $sum = 0
    foreach ($line in @(& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $topic 2>$null)) { if ($line -match ':(\d+)$') { $sum += [long]$Matches[1] } }
    return $sum
}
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
function Service-State { return @($services | ForEach-Object { "$_ " + (& docker inspect $_ --format '{{.RestartCount}} {{.State.StartedAt}} {{.State.Running}} {{.State.OOMKilled}}') }) }
function Stats-Check([string]$what) {
    # one docker stats call: the UC1 container and the stack (all seismic-* containers together)
    $rows = @(& docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}' 2>$null | Where-Object { $_ -like 'seismic-*' })
    $stack = 0.0; $uc1 = $null
    foreach ($r in $rows) {
        $p = $r.Split('|'); $mib = ConvertTo-Mib ($p[1].Split('/')[0])
        $stack += $mib
        if ($p[0] -eq $uc1Name) { $uc1 = $mib }
    }
    if ($null -ne $uc1 -and $uc1 -gt $Uc1LimitMiB) { Stop-All "UC1 memory guard: $uc1 MiB, more than $([int]$Uc1LimitMiB) MiB, while waiting for $what" }
    if ($stack -gt $StackLimitMiB) { Stop-All "stack guard: all seismic-* containers use $([math]::Round($stack)) MiB, more than $([int]$StackLimitMiB) MiB (HiveServer2 next to UC1), while waiting for $what" }
    $script:uc1Seen = [math]::Max([double]$script:uc1Seen, [double]$uc1); $script:stackSeen = [math]::Max([double]$script:stackSeen, $stack)
}
$script:uc1Seen = 0.0; $script:stackSeen = 0.0

# ---------------------------------------------------------------------------------------------- before the cold start (nothing is started)
if (Test-Path -LiteralPath $events) { Write-Host "$events exists: use a new -Tag"; exit 2 }
Say "p8g run $Tag (-RestartDocker $([bool]$RestartDocker), -FullListing $([bool]$FullListing)); window $WindowStart to $WindowEnd, speed 1, 5 dev stations; scratch topic $wave, output $outRoot, work $workRoot"
$head = (& git rev-parse --short HEAD).Trim(); $dirty = @(& git status --porcelain).Count
Say "HEAD $head, $dirty changed or untracked paths in the tree (code of the harness; nothing is committed in this step)"
$S.head = $head
$rulesBefore = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower()
$S.rules_sha256_before = $rulesBefore
$cBefore = [math]::Round((Get-PSDrive C).Free / 1GB, 2)
Say "C: free $cBefore GB (guard $MinFreeGB GB and a drop of 1.0 GB), D: free $([math]::Round((Get-PSDrive D).Free / 1GB, 1)) GB; rules hash $rulesBefore"
if ($cBefore -lt $MinFreeGB) { Say 'C: below the guard: stopped'; exit 3 }
if ((Get-PowerLine) -ne 'Online') { Say 'on battery: stopped'; exit 3 }
try {
    if (-not ('Native.Power' -as [type])) { Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);' }
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
if (-not $kept) { Say 'keep-awake refused: stopped'; exit 3 }
Say "rclone processes (listed, never touched): $(@(Get-Process -Name rclone -ErrorAction SilentlyContinue).Count)"

# ---- make the start cold: all seismic-* containers stopped; for cold start 2 Docker Desktop is restarted
& docker info *> $null
$engine = ($LASTEXITCODE -eq 0)
if ($DockerAlreadyStopped -and $RestartDocker) { Say '-DockerAlreadyStopped and -RestartDocker exclude each other: stopped'; exit 2 }
if ($DockerAlreadyStopped -and $engine) { Say 'the Docker engine still answers, but -DockerAlreadyStopped was given: quit Docker Desktop by hand and run again (this script never stops Docker): stopped, nothing started'; exit 3 }
$S.cold_start_kind = 'cold start 1'
if ($engine) {
    $foreign = @((& docker ps --format '{{.Names}} {{.Image}}') | Where-Object { $_ -and $_ -notmatch '^seismic-' })
    Say "foreign containers running (listed, never touched): $($foreign.Count) [$($foreign -join '; ')]"
    $mineRunning = @((& docker ps --format '{{.Names}}') | Where-Object { $_ -match '^seismic-' })
    if ($mineRunning.Count) {
        Say "seismic-* containers are running ($($mineRunning -join ', ')): demo-stop first, so that the start is cold"
        & "$PSScriptRoot\demo-stop.ps1" -JsonFile "$log`_pre_stop.json" | Out-Null
        Report-Stop "$log`_pre_stop.json"
    }
    if ($RestartDocker) {
        if ($foreign.Count) {
            $S.cold_start_kind = 'cold start 1 (Docker NOT restarted: a foreign container is running)'
            Say "-RestartDocker given, but a foreign container is running ($($foreign -join '; ')): Docker is not restarted, this run is a cold start 1"
        } else {
            $S.cold_start_kind = 'cold start 2 (Docker Desktop fully restarted)'
            $tr = Get-Date
            Say 'Docker Desktop is stopped now (docker desktop stop)'
            & docker desktop stop 2>&1 | ForEach-Object { Say "docker desktop: $_" }
            $down = $false
            while (((Get-Date) - $tr).TotalSeconds -lt 300) {
                & docker info *> $null
                if ($LASTEXITCODE -ne 0) { $down = $true; break }
                Start-Sleep -Seconds 3
            }
            $S.docker_stop_seconds = Secs $tr (Get-Date)
            Say "the Docker engine is down: $down, $($S.docker_stop_seconds) s after the stop; Docker Desktop processes left: $(@(Get-Process -Name 'Docker Desktop' -ErrorAction SilentlyContinue).Count)"
            if (-not $down) { Say 'Docker did not stop within 300 s: stopped'; exit 3 }
            Start-Sleep -Seconds 5
        }
    }
} else {
    Say 'the Docker engine does not answer at the start (Docker Desktop is not running): the start is cold; demo-start starts it'
    if ($RestartDocker) { $S.cold_start_kind = 'cold start 2 (Docker Desktop was not running)' }
    if ($DockerAlreadyStopped) {
        $S.cold_start_kind = 'cold start 2 (Docker Desktop quit by hand before the run; engine verified down, Docker Desktop processes: ' + @(Get-Process -Name 'Docker Desktop', 'com.docker.backend' -ErrorAction SilentlyContinue).Count + ')'
        $S.docker_engine_down_at_start = $true
    }
}
Say "kind: $($S.cold_start_kind)"

# ---------------------------------------------------------------------------------------------- the timed sequence
$t0 = Get-Date
Say 'T0: scripts\demo-start.ps1'
$startResults = "$log`_start_results.jsonl"
& "$PSScriptRoot\demo-start.ps1" -ResultsFile $startResults | ForEach-Object { Write-Host $_ }
$rcStart = $LASTEXITCODE
$tReady = Get-Date
$S.demo_start_exit = $rcStart
$S.start_to_ready_s = Secs $t0 $tReady
$S.demo_start_checks = @(ReadLines $startResults | Where-Object { $_ } | ForEach-Object { $_ | ConvertFrom-Json } | ForEach-Object { [ordered]@{ name = $_.name; ok = $_.ok; seconds = $_.seconds; detail = $_.detail } })
if ($rcStart -ne 0) {
    Say "demo-start did not reach READY (exit $rcStart): the run stops, nothing is retried"
    $S.aborted = $true; $S.abort_reason = 'NOT READY'
    & "$PSScriptRoot\demo-stop.ps1" -Force -JsonFile "$log`_stop.json" | Out-Null
    Report-Stop "$log`_stop.json"
    Save-Summary
    exit 1
}
Say "READY after $($S.start_to_ready_s) s"

# baseline at READY
$before = Service-State
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$seisBefore = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
$S.seis_topics_before = $seisBefore
if ((Topics) -contains $wave) { Stop-All "$wave exists: use a new -Tag" }
$script:marker = "$log`_samples.stop"; Remove-Item $script:marker -ErrorAction SilentlyContinue
$script:sampler = Start-Process $py -ArgumentList @('-B', 'scripts\p7c_sample.py', '--out', "$log`_samples.jsonl", '--marker', $script:marker, '--max-seconds', "$($PhaseTimeoutSec + 900)", '--detail', $uc1Name) -PassThru -WindowStyle Hidden `
    -RedirectStandardOutput "$log`_sampler_out.txt" -RedirectStandardError "$log`_sampler_err.txt"
$script:vmMarker = "$log`_vm.stop"; Remove-Item $script:vmMarker -ErrorAction SilentlyContinue
$script:vmProc = Start-Process $py -ArgumentList @('-B', 'scripts\p7f_vmsample.py', '--out', "$log`_vm_samples.jsonl", '--marker', $script:vmMarker, '--max-seconds', "$($PhaseTimeoutSec + 900)") -PassThru -WindowStyle Hidden `
    -RedirectStandardOutput "$log`_vm_out.txt" -RedirectStandardError "$log`_vm_err.txt"
$null = $script:sampler.Handle; $null = $script:vmProc.Handle

# go: the producer and UC1 together (the demo starts them at the same moment)
$tGo = Get-Date
$wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds())
$uc1Out = "$log`_uc1_out.txt"; $uc1Err = "$log`_uc1_err.txt"
$script:pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_out.txt" -RedirectStandardError "$log`_producer_err.txt" `
    -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', 'dev', '--start', $WindowStart, '--end', $WindowEnd,
    '--speed', '1', '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$waveLog"
$env:SPARK_RUN_NAME = $uc1Name
$script:uc1 = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput $uc1Out -RedirectStandardError $uc1Err `
    -ArgumentList '-NoProfile', '-File', 'scripts\spark-submit.ps1', 'uc1_triggers', '--topic', $wave, '--output-root', $outRoot, '--work-root', $workRoot, '--replay-log', "/out/replay/$waveLog",
    '--mode', 'live', '--run-id', $runId, '--progress-log'
$env:SPARK_RUN_NAME = $null
$null = $script:pw.Handle; $null = $script:uc1.Handle
Say "GO: producer (5 dev stations, speed 1, $WindowStart to $WindowEnd) into $wave and UC1 live (container $uc1Name, output $outRoot, no switch of the configuration)"

$tFirstMsg = $null; $tStream = $null; $tTrig = $null; $trigFile = $null; $trigMtime = $null
$last = Get-Date; $lastPower = $last; $lastGuard = $last; $lastDisk = $last; $lastOom = $last; $lastOff = [datetime]::MinValue; $lastHdfs = [datetime]::MinValue
$producerEnded = $null; $caught = $false
$total = 0
while ($true) {
    Start-Sleep -Milliseconds 1000
    $now = Get-Date; $step = ($now - $last).TotalSeconds; $last = $now
    $line = $null
    if (($now - $lastPower).TotalSeconds -ge 30) { $line = Get-PowerLine; $lastPower = $now }
    $v = Get-WatchdogVerdict -StepSeconds $step -PowerLine $line
    if ($v.Abort) { Stop-All "power watchdog: $($v.Reason)" }
    if (($now - $lastGuard).TotalSeconds -ge 15) { $lastGuard = $now; Stats-Check 'the first trigger' }
    if (($now - $lastDisk).TotalSeconds -ge 30) {
        $lastDisk = $now; $cf = (Get-PSDrive C).Free / 1GB
        $vc = Get-CFreeVerdict -FreeGB $cf -MinGB $MinFreeGB
        if ($vc.Abort) { Stop-All $vc.Reason }
        if (($cBefore - $cf) -gt 1.0) { Stop-All ("C: free dropped by {0:N2} GB since the start of the run (rule: 1.0 GB)" -f ($cBefore - $cf)) }
    }
    if (($now - $lastOom).TotalSeconds -ge 30) {
        $lastOom = $now
        foreach ($f in @($uc1Out, $uc1Err)) {
            $pos = if ($script:uc1Pos.ContainsKey($f)) { [long]$script:uc1Pos[$f] } else { [long]0 }
            $r = Read-OomScan -Path $f -Position $pos; $script:uc1Pos[$f] = $r.Position
            if ($r.Found) { Stop-All "OutOfMemoryError or GC overhead in $f" }
        }
    }
    if (-not $tFirstMsg -and ($now - $lastOff).TotalSeconds -ge 3) {
        $lastOff = $now
        if ((Topics) -contains $wave -and (End-Offsets $wave) -gt 0) { $tFirstMsg = Get-Date; Say "first message in $wave ($(Secs $tGo $tFirstMsg) s after GO)" }
    }
    if (-not $tStream -and (Batches $uc1Out) -ge 1) { $tStream = Get-Date; Say "UC1 streaming: its first micro-batch ($(Secs $tGo $tStream) s after GO, $(Secs $tReady $tStream) s after READY)" }
    if ($tStream -and -not $tTrig -and ($now - $lastHdfs).TotalSeconds -ge 10) {
        $o = @(& $hdfs -Command "hdfs dfs -ls -R $outRoot/live/triggers_avro | grep part-")
        $lastHdfs = Get-Date
        $hit = @($o | Where-Object { $_ -match 'part-.*\.avro' } | Sort-Object)
        if ($hit.Count) {
            $tTrig = Get-Date
            $trigFile = ($hit[0] -split '\s+')[-1]
            Say "first trigger file visible in the output: $trigFile ($(Secs $tGo $tTrig) s after GO); $($hit.Count) file(s) so far"
            $m = @(& $hdfs -Command "hdfs dfs -stat %Y $trigFile")
            if ($m -match '^\d{13}$') { $trigMtime = [DateTimeOffset]::FromUnixTimeMilliseconds([long]($m -match '^\d{13}$')[0]).LocalDateTime; Say "HDFS modification time of that file: $($trigMtime.ToString('HH:mm:ss.fff'))" }
        }
    }
    if ($script:pw.HasExited -and -not $producerEnded) {
        $producerEnded = Get-Date
        $total = End-Offsets $wave
        Say "producer ended (exit $($script:pw.ExitCode)) after $(Secs $tGo $producerEnded) s; $wave holds $total messages"
        if ($script:pw.ExitCode -ne 0) { Stop-All 'the producer failed' }
    }
    if ($producerEnded -and (Consumed $uc1Out) -ge $total -and $tTrig) { $caught = $true; Say "UC1 consumed all $total messages, $(Batches $uc1Out) batches"; break }
    if ($producerEnded -and (Consumed $uc1Out) -ge $total -and ((Get-Date) - $producerEnded).TotalSeconds -gt 60) { Say 'UC1 caught up and no trigger file was seen in 60 s'; break }
    if ($script:uc1.HasExited) { Say "UC1 ended on its own (exit $($script:uc1.ExitCode))"; break }
    if (($now - $tGo).TotalSeconds -gt $PhaseTimeoutSec) { Stop-All "TIMEOUT after $PhaseTimeoutSec s" }
}
if (-not $script:uc1.HasExited) { & docker exec $uc1Name touch /tmp/stop | Out-Null }
$tw = Get-Date
while (-not $script:uc1.HasExited -and ((Get-Date) - $tw).TotalSeconds -lt 400) { Start-Sleep -Seconds 1 }
if (-not $script:uc1.HasExited) { Stop-All 'UC1 did not stop within 400 s' }
Say "UC1 exit $($script:uc1.ExitCode), consumed $(Consumed $uc1Out) of $total, $(Batches $uc1Out) batches"
if ($script:uc1.ExitCode -ne 0) { Stop-All 'UC1 failed' }
Stats-Check 'the end of UC1'
if (-not $tTrig) {      # one more look (the poll runs every 10 s)
    $o = @(& $hdfs -Command "hdfs dfs -ls -R $outRoot/live/triggers_avro | grep part-")
    $hit = @($o | Where-Object { $_ -match 'part-.*\.avro' } | Sort-Object)
    if ($hit.Count) { $tTrig = Get-Date; $trigFile = ($hit[0] -split '\s+')[-1]; Say "trigger file found after UC1 had stopped: $trigFile (detection time is an upper bound only)"; $S.trigger_found_only_after_stop = $true }
}
# the output of the run: files of every table below the scratch root (sizes only)
$outList = @(& $hdfs -Command "hdfs dfs -ls -R $outRoot/live | grep part- | grep avro")
$S.output_files_live = $outList.Count
$S.trigger_files = @($outList | Where-Object { $_ -like '*triggers_avro*' }).Count
$S.first_trigger_file = $trigFile
Say "output below $outRoot/live: $($outList.Count) avro files, $($S.trigger_files) of them in triggers_avro"
# stop the samplers; cgroup figures of HiveServer2 and the metastore (raw peak and the events)
New-Item -ItemType File -Force $script:marker | Out-Null; New-Item -ItemType File -Force $script:vmMarker | Out-Null
$tw = Get-Date
while (-not ($script:sampler.HasExited -and $script:vmProc.HasExited) -and ((Get-Date) - $tw).TotalSeconds -lt 60) { Start-Sleep -Seconds 1 }
$cg = @{}
foreach ($c in 'seismic-hiveserver2-1', 'seismic-metastore-1', 'seismic-kafka-1') {
    $o = foreach ($f in 'memory.peak', 'memory.max', 'memory.events') { "== $f"; & docker exec $c cat "/sys/fs/cgroup/$f" }
    [IO.File]::WriteAllText((Join-Path $root "$log`_cgroup_$c.txt"), ($o -join "`n"), (New-Object Text.UTF8Encoding($false)))
    $cg[$c] = $o -join ' '
}
$figs = & $py -B scripts\p7g_session_stats.py --samples "$log`_samples.jsonl" --uc1-out $uc1Out
Say "session figures: $figs"
try { $S.session_figures = ($figs -join '') | ConvertFrom-Json } catch { $S.session_figures = "$figs" }
$hs2peak = 0.0
foreach ($l in @(ReadLines "$log`_samples.jsonl" | Where-Object { $_ })) { try { $x = ($l | ConvertFrom-Json).stats; $h = $x.'seismic-hiveserver2-1'; if ($h -gt $hs2peak) { $hs2peak = $h } } catch { } }
$S.hiveserver2_peak_mib_sampler = $hs2peak
$S.cgroup_text = $cg
$S.uc1_peak_mib_guard_checks = $script:uc1Seen; $S.stack_peak_mib_guard_checks = $script:stackSeen
$vm = @(ReadLines "$log`_vm_samples.jsonl" | Where-Object { $_ } | ForEach-Object { try { $_ | ConvertFrom-Json } catch { } })
if ($vm.Count) { $S.vm_samples = $vm.Count; try {
        $S.vm_min_mem_available_mib = [math]::Round(($vm | ForEach-Object { $_.meminfo_kb.MemAvailable } | Measure-Object -Minimum).Minimum / 1024)
        $S.vm_max_swap_used_mib = [math]::Round(($vm | ForEach-Object { ($_.meminfo_kb.SwapTotal - $_.meminfo_kb.SwapFree) } | Measure-Object -Maximum).Maximum / 1024)
        $S.vm_max_mem_psi_full_avg10 = ($vm | ForEach-Object { $_.psi.mem_full_avg10 } | Measure-Object -Maximum).Maximum
    } catch { } }

# ---- the times
$S.ready_to_first_message_s = Secs $tReady $tFirstMsg
$S.ready_to_uc1_streaming_s = Secs $tReady $tStream
$S.go_to_first_message_s = Secs $tGo $tFirstMsg
$S.go_to_uc1_streaming_s = Secs $tGo $tStream
$S.first_message_to_first_trigger_s = Secs $tFirstMsg $tTrig
$S.ready_to_first_trigger_s = Secs $tReady $tTrig
$S.start_to_first_trigger_s = Secs $t0 $tTrig
if ($trigMtime) { $S.first_message_to_first_trigger_hdfs_mtime_s = Secs $tFirstMsg $trigMtime; $S.start_to_first_trigger_hdfs_mtime_s = Secs $t0 $trigMtime }
$S.poll_note = 'the first trigger is detected by a poll of the HDFS client container every 10 s plus its run time (about 8 s): the detection time is an upper bound; the HDFS modification time of the file is the lower bound'
$S.uc1_exit = $script:uc1.ExitCode; $S.uc1_batches = Batches $uc1Out; $S.messages = $total
$S.trigger_seen = [bool]$tTrig

# ---- checks after the run: restart, OOM, seis.* topics, rules hash, /seismic
$after = Service-State
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ }).Count
$S.oom_events = $oom
$S.service_state_changed = [bool](Compare-Object $before $after)
$S.seis_topics_after = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
$S.rules_sha256_after = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower()
Say "oom events $oom; service state changed: $($S.service_state_changed); seis.* topics $seisBefore -> $($S.seis_topics_after); rules hash unchanged: $($S.rules_sha256_after -eq $rulesBefore)"
if ($S.service_state_changed) { Say "SERVICE STATE: $($before -join ' | ') -> $($after -join ' | ')"; $S.guards_fired += 'a service restarted' }
if ($oom -gt 0) { $S.guards_fired += 'oom event' }
$listFile = "$log`_seismic_after.txt"
if ($FullListing) {
    $tl = Get-Date
    & $hdfs -Script list-seismic.sh -Out $listFile
    Say "full listing of /seismic: $(Secs $tl (Get-Date)) s"
} else {
    & $hdfs -Script list-seismic-light.sh -Out $listFile
}
$diffLine = & $py -B scripts\p7g_listing_diff.py --before $ReferenceListing --after $listFile --new-prefix 'p8g-' --out "$log`_seismic_diff.json" --checksums $(if ($FullListing) { 'always' } else { 'auto' })
$S.seismic_diff_exit = $LASTEXITCODE
try { $S.seismic_diff = ($diffLine -join '') | ConvertFrom-Json } catch { $S.seismic_diff = "$diffLine" }
Say "/seismic listing against ${ReferenceListing}: exit $($S.seismic_diff_exit): $diffLine"

# ---- demo-stop
$tS = Get-Date
& "$PSScriptRoot\demo-stop.ps1" -JsonFile "$log`_stop.json" | Out-Null
$S.demo_stop_exit = $LASTEXITCODE
Report-Stop "$log`_stop.json"
$S.demo_stop_seconds = Secs $tS (Get-Date)
try { $S.demo_stop = Get-Content "$log`_stop.json" -Raw | ConvertFrom-Json } catch { }
$S.total_run_seconds = Secs $t0 (Get-Date)
$S.c_free_gb_start = $cBefore; $S.c_free_gb_end = [math]::Round((Get-PSDrive C).Free / 1GB, 2)
Save-Summary
Say "summary: $log`_summary.json"
Say ([string]::Format([Globalization.CultureInfo]::InvariantCulture, "RESULT: {0}; start to READY {1} s; READY to UC1 streaming {2} s; first message to first trigger {3} s; cold start to first trigger {4} s; guards fired: {5}", $(if ($S.trigger_seen -and $S.demo_stop_exit -eq 0 -and -not $S.guards_fired.Count) { 'OK' } else { 'CHECK' }), $S.start_to_ready_s, $S.ready_to_uc1_streaming_s, $S.first_message_to_first_trigger_s, $S.start_to_first_trigger_s, $S.guards_fired.Count))
exit $(if ($S.trigger_seen -and -not $S.guards_fired.Count -and $S.demo_stop_exit -eq 0) { 0 } else { 1 })
