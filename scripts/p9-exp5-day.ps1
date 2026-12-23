# Phase 9d, Step A: Experiment 5 on one full day. UC1 bounded with the defaults of the code (no switch: no UC4 hook, no triggers topic) on 2019-07-06, 40 stations,
# from the existing complete topic p6.p7g-c-0706.waveform.chunks (read only), at local[2], local[4] and local[1] in this order (-Order), one fresh container each.
# Output only below /spike/report/exp5-day-<Tag> (one folder per setting: l<N>/seismic for the tables, l<N>/work for checkpoints and staging); nothing in /seismic,
# no topic is created or written, Hive is not started. Everything else is equal between the runs.
# Guards as in 8d (scripts/p7f-guard.ps1, scripts/p6e-watchdog.ps1): power watchdog and keep-awake, UC1 memory guard (1,900 MiB), OOM scan of the job log, free space of
# C: (-MinFreeGB, 4), the time limit of the step (-MaxMinutes, 75): a run is not started when it cannot finish within the step (estimate: 1.3 x the longest run so far,
# x 2 for local[1]; 900 s before the first run). When the memory guard stops a run, that is a result: the run is recorded as "not possible within the 2 GiB container",
# it is not repeated, no limit is changed, and the next run starts. Any other failure (power, C:, time-out of the step, a service restart) stops the step.
# Per run: wall time (UC1 container start to exit), messages consumed, messages per second of the wall time and of the span of the batches (first batch start to last
# batch end: without the JVM, Spark and Python start-up), batch count and median, UC1 peak memory (container sampler), host CPU before and during (VM sampler).
# Acceptance per completed run: it consumed every message of the topic, and its triggers and station-health rows equal those of p7-exp1b-0706-bounded (export of
# the 14-day serve session, out/p8e/k/export-p8e-k), apart from run_id and the wall-clock fields (scripts/p7g_compare_bounded.py).
# The cluster stays up at the end (Step B starts Hive); stop it with scripts\demo-stop.ps1. Logs: out\p9\exp5day-<Tag>_* (not committed).
#   .\scripts\p9-exp5-day.ps1 -ExpectedHead <hash> -Tag a
param([Parameter(Mandatory)][string]$ExpectedHead, [string]$Tag = 'a', [string]$Order = '2,4,1', [int]$MaxMinutes = 75, [long]$ExpectedMessages = 4234578,
      [string]$Topic = 'p6.p7g-c-0706.waveform.chunks', [string]$ReplayLog = 'p7g_c_0706_wave_log.jsonl', [double]$MinFreeGB = 4,
      [string]$Reference = 'p7-exp1b-0706-bounded', [string]$ReferenceExport = 'out\p8e\k\export-p8e-k\seismic', [double]$StackLimitMiB = 5632)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\p9' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'
$log = "out\p9\exp5day-$Tag"
$base = "/spike/report/exp5-day-$Tag"
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$gcOpts = '-Xlog:gc:stdout:uptime -XX:NativeMemoryTracking=summary'                       # as in the 7g and 8d sessions (logging only)
$coresList = @($Order -split ',' | Where-Object { $_ } | ForEach-Object { [int]$_ })
$script:jobName = $null; $script:sampler = $null; $script:marker = $null; $script:vmMarker = $null; $script:vmProc = $null
$script:runGuard = $null; $script:stackSeen = 0.0
$R = [ordered]@{ tag = $Tag; topic = $Topic; order = $coresList; max_minutes = $MaxMinutes; runs = @(); ok = $false }

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
. (Join-Path $PSScriptRoot 'p7f-guard.ps1')
function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l
    for ($i = 0; $i -lt 25; $i++) { try { Add-Content "$log`_events.txt" $l -Encoding ascii -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 } }
}
function Save { [IO.File]::WriteAllText((Join-Path $root "$log`_result.json"), ($R | ConvertTo-Json -Depth 8), (New-Object Text.UTF8Encoding($false))) }
function Stop-All([string]$why) {
    Say "STOPPED, step A (tag $Tag) is aborted: $why"
    foreach ($id in @(& docker ps -q --filter 'name=seismic-uc1-p9e5-')) { & docker kill $id 2>$null | Out-Null; Say "job container $id killed" }
    if ($script:marker) { New-Item -ItemType File -Force $script:marker | Out-Null }
    if ($script:vmMarker) { New-Item -ItemType File -Force $script:vmMarker | Out-Null }
    $R.failed = $why; Save
    Say 'the cluster stays as it is (no stop here): stop it with scripts\demo-stop.ps1'
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
$script:oomPos = @{}
function Find-Oom {
    foreach ($f in @(Get-ChildItem -Path "$log`_*_out.txt", "$log`_*_err.txt" -ErrorAction SilentlyContinue)) {
        $pos = if ($script:oomPos.ContainsKey($f.FullName)) { [long]$script:oomPos[$f.FullName] } else { [long]0 }
        $scan = Read-OomScan -Path $f.FullName -Position $pos
        $script:oomPos[$f.FullName] = $scan.Position
        if ($scan.Found) { return "OutOfMemoryError or GC overhead in $($f.Name)" }
    }
    return $null
}
# waits for $cond; a guard of the running UC1 container (memory, OOM in its log) ends the wait with 'guard' (the caller records it); everything else stops the step
function Wait-Run([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date; $lastPower = $last; $lastOom = $last; $lastGuard = $last; $lastDisk = $last
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return 'done' }
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds
        $line = $null
        if (($now - $lastPower).TotalSeconds -ge 30) { $line = Get-PowerLine; $lastPower = $now }
        $verdict = Get-WatchdogVerdict -StepSeconds $step -PowerLine $line
        if ($verdict.Abort) { Stop-All "power watchdog: $($verdict.Reason), while waiting for $what" }
        if (($now - $lastOom).TotalSeconds -ge 30) { $lastOom = $now; $o = Find-Oom; if ($o -and $script:jobName) { $script:runGuard = $o; return 'guard' } elseif ($o) { Stop-All $o } }
        if (($now - $lastGuard).TotalSeconds -ge 15) {
            # one docker stats call: the UC1 container (run guard, 1,900 MiB) and the stack of all seismic-* containers (step guard, -StackLimitMiB, as in 8g/8i)
            $lastGuard = $now
            $rows = @(& docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}' 2>$null | Where-Object { $_ -like 'seismic-*' })
            $stack = 0.0; $usage = ''
            foreach ($row in $rows) { $q = $row.Split('|'); $stack += ConvertTo-Mib ($q[1].Split('/')[0]); if ($q[0] -eq $script:jobName) { $usage = $q[1] } }
            $script:stackSeen = [math]::Max([double]$script:stackSeen, $stack)
            if ($stack -gt $StackLimitMiB) { Stop-All "stack guard: the seismic-* containers use $([math]::Round($stack)) MiB, more than $([int]$StackLimitMiB) MiB, while waiting for $what" }
            if ($script:jobName) {
                $v = Get-Uc1GuardVerdict -UsageText ([string]$usage)
                if ($v.Abort) { $script:runGuard = $v.Reason; return 'guard' }
            }
        }
        if (($now - $lastDisk).TotalSeconds -ge 30) {
            $lastDisk = $now
            $c = Get-CFreeVerdict -FreeGB ((Get-PSDrive C).Free / 1GB) -MinGB $MinFreeGB
            if ($c.Abort) { Stop-All "$($c.Reason), while waiting for $what" }
        }
        if ($null -eq $script:cpuLogged -or ($now - $script:cpuLogged).TotalSeconds -ge 60) { Log-HostCpu }
        $awake += $step; $last = $now
    }
    return 'timeout'
}
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {                # Export-Guarded of p7f-guard.ps1 calls this name
    $wr = Wait-Run $cond $timeoutSec $what
    if ($wr -ne 'done') { Stop-All "$wr while waiting for $what" }
}
function ReadLines([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite')
    try { $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd() } finally { $fs.Dispose() }
    return @($t -split "`r?`n")
}
function Topics { & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list }
function Offsets([string]$name, [string]$time) {
    $o = [ordered]@{}
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $name --time $time)) {
        $p = $line.Split(':'); if ($p.Count -ge 3) { $o[$p[1]] = [long]$p[2] }
    }
    return $o
}
function Service-State { return @($services | ForEach-Object { "$_ " + (& docker inspect $_ --format '{{.RestartCount}} {{.State.StartedAt}} {{.State.Running}} {{.State.OOMKilled}}') }) }
function Check-Rules([string]$when) {
    $h = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower()
    Say "rules.v1.json SHA-256 $when`: $h"
    if ($h -ne $rulesHash) { Stop-All 'conf/rules.v1.json differs' }
    return $h
}
function Start-Sampler([string]$label, [string]$detail, [int]$seconds) {
    $script:marker = "$log`_$label.stop"
    $a = @('-B', 'scripts\p7c_sample.py', '--out', "$log`_$label`_samples.jsonl", '--marker', $script:marker, '--max-seconds', "$seconds", '--detail', $detail)
    $script:sampler = Start-Process $py -ArgumentList $a -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_$label`_sampler_out.txt" -RedirectStandardError "$log`_$label`_sampler_err.txt"
}
function Stop-Sampler {
    New-Item -ItemType File -Force $script:marker | Out-Null
    Wait-Until { $script:sampler.HasExited } 60 'the sampler to end'
    $script:marker = $null
}
function Start-VmMon([int]$seconds) {
    $script:vmMarker = "$log`_vm.stop"
    $script:vmProc = Start-Process $py -ArgumentList @('-B', 'scripts\p7f_vmsample.py', '--out', "$log`_vm_samples.jsonl", '--marker', $script:vmMarker, '--max-seconds', "$seconds") -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_vm_out.txt" -RedirectStandardError "$log`_vm_err.txt"
    $null = $script:vmProc.Handle
    Say 'VM sampler started (p7f-vmmon)'
}
function Stop-VmMon {
    if ($script:vmMarker) { New-Item -ItemType File -Force $script:vmMarker | Out-Null }
    if ($script:vmProc) { Wait-Until { $script:vmProc.HasExited } 60 'the VM sampler to end' }
    $script:vmMarker = $null
}

# ---------------------------------------------------------------------------------------------- start
try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
$power = Get-PowerLine
$head = (& git rev-parse --short HEAD).Trim()
$free = [math]::Round((Get-PSDrive C).Free / 1GB, 1)
if (Test-Path -LiteralPath "$log`_events.txt") { Write-Host "$log`_events.txt exists: step A of tag $Tag ran before, use a new -Tag"; exit 2 }
Say "step A tag ${Tag}: UC1 bounded, defaults of the code, topic $Topic, order local[$($coresList -join '], local[')], output $base; keep-awake: $kept; power: $power; HEAD $head; C: free $free GB"
Say "tree: $((& git status --porcelain) -join '; ')"
if ($power -ne 'Online' -or -not $kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
if (-not $head.StartsWith($ExpectedHead) -or (& git rev-parse origin/main) -ne (& git rev-parse HEAD)) { Say "HEAD is not $ExpectedHead == origin/main: stopped"; exit 3 }
if ($free -lt $MinFreeGB) { Say "less than $MinFreeGB GB free on C: ($free GB): stopped before anything was started"; exit 3 }
if (-not (Test-Path -LiteralPath "out\replay\$ReplayLog")) { Say "out\replay\$ReplayLog is missing: stopped"; exit 3 }
if (-not (Test-Path -LiteralPath $ReferenceExport)) { Say "$ReferenceExport is missing: stopped"; exit 3 }
$R.rules_sha256_before = Check-Rules 'before'
$all = @(& docker ps -a --format '{{.Names}} {{.Image}} {{.State}}')
$busy = @($all | Where-Object { $_ -match '^seismic-(uc\d|demoview|spark|p7g|hiveclient|hdfsclient)\S* .* running$' })
if ($busy.Count) { Say "a job container runs: $($busy -join '; '): stopped"; exit 3 }
$foreign = @($all | Where-Object { $_ -notmatch '^seismic-' })
Say "foreign containers (listed, not touched): $($foreign.Count) [$($foreign -join '; ')]"
$stepStart = Get-Date
& "$PSScriptRoot\compose.ps1" start namenode datanode kafka *> "$log`_compose_start.txt"; Must 'compose start'
Wait-Until { @($services | Where-Object { (& docker inspect $_ --format '{{.State.Health.Status}}') -ne 'healthy' }).Count -eq 0 } 300 'the services to be healthy'
$before = Service-State
$seisBefore = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
$topicsBefore = @(Topics).Count
Say "services healthy; seis.* topics: $seisBefore; topics: $topicsBefore"
Log-HostCpu -Start

# ---- the topic, read only: complete?
$end = Offsets $Topic -1; $earliest = Offsets $Topic -2
$endSum = ($end.Values | Measure-Object -Sum).Sum; $earlySum = ($earliest.Values | Measure-Object -Sum).Sum
$R.topic_check = [ordered]@{ partitions = $end.Count; end_offsets_sum = $endSum; earliest_offsets_sum = $earlySum; expected = $ExpectedMessages
                             replay_log_messages = [string](Get-Content "out\replay\$ReplayLog" | Select-Object -Last 1) }   # [string]: a Get-Content line carries provider properties that ConvertTo-Json walks without end
Say "topic $Topic`: $($end.Count) partitions, end offsets $endSum, earliest offsets $earlySum (expected $ExpectedMessages, from 0)"
if ($end.Count -ne 12 -or $endSum -ne $ExpectedMessages -or $earlySum -ne 0) {
    $R.topic_complete = $false; Save
    Say 'STEP A SKIPPED: the topic is not complete (nothing was produced or started); the cluster stays up for step B'
    exit 4
}
$R.topic_complete = $true
& $hdfs -Script hdfs-exists.sh -Path $base | Out-Null
if ($LASTEXITCODE -eq 0) { Stop-All "$base exists: use a new -Tag" }
Start-VmMon ($MaxMinutes * 60 + 600)
Save

# ---- the runs
$longest = 0.0
foreach ($c in $coresList) {
    $run = "p9-exp5-day-$Tag-local$c"; $container = "seismic-uc1-p9e5-$Tag-l$c"; $label = "l$c"
    $elapsed = ((Get-Date) - $stepStart).TotalSeconds
    $est = if ($longest -gt 0) { 1.3 * $longest * $(if ($c -eq 1) { 2 } else { 1 }) } else { 900 }
    $left = $MaxMinutes * 60 - $elapsed
    $rec = [ordered]@{ run_id = $run; cores = $c; container = $container; output_root = "$base/$label/seismic" }
    if ($elapsed + $est + 180 -gt $MaxMinutes * 60) {
        $rec.status = 'not started: it would not finish within the step'; $rec.estimate_s = [math]::Round($est); $rec.left_s = [math]::Round($left)
        Say "run $run NOT STARTED: estimate $([math]::Round($est)) s, $([math]::Round($left)) s left of the $MaxMinutes minutes"
        $R.runs += $rec; Save; continue
    }
    $cpuBefore = Get-HostCpuTotal
    Log-HostCpu
    Start-Sampler $label $container ([int]$left + 300)
    $a = @('uc1_triggers', '--topic', $Topic, '--output-root', "$base/$label/seismic", '--work-root', "$base/$label/work", '--replay-log', "/out/replay/$ReplayLog",
           '--mode', 'bounded', '--run-id', $run, '--progress-log')
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = ''; $env:SPARK_LOCAL_CORES = "$c"; $env:SPARK_EXTRA_JAVA_OPTIONS = $gcOpts
    $t0 = Get-Date
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $a) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$label`_out.txt" -RedirectStandardError "$log`_$label`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null; $env:SPARK_LOCAL_CORES = $null; $env:SPARK_EXTRA_JAVA_OPTIONS = $null
    $script:jobName = $container; $script:runGuard = $null
    Say "run $run started (local[$c], container $container, $([math]::Round($left)) s left)"
    $w = Wait-Run { $p.HasExited } ([int]$left) "UC1 bounded local[$c]"
    $t1 = Get-Date
    if ($w -ne 'done') {
        & docker kill $container 2>$null | Out-Null
        $null = Wait-Run { $p.HasExited } 60 'the killed UC1 to end'
    }
    $script:jobName = $null
    Stop-Sampler
    $rec.start = $t0.ToUniversalTime().ToString('o'); $rec.end = $t1.ToUniversalTime().ToString('o')
    $rec.wall_s = [math]::Round(($t1 - $t0).TotalSeconds, 1); $rec.exit = $p.ExitCode; $rec.host_cpu_before = $cpuBefore
    if ($w -eq 'guard') { $rec.status = 'not possible within the 2 GiB container'; $rec.guard = $script:runGuard; Say "run $run STOPPED BY THE GUARD: $($script:runGuard); recorded, not repeated" }
    elseif ($w -eq 'timeout') { $rec.status = 'stopped: the step time ran out'; Say "run $run stopped: the step time ran out" }
    else { $rec.status = $(if ($p.ExitCode -eq 0) { 'completed' } else { "failed (exit $($p.ExitCode))" }); $longest = [math]::Max($longest, $rec.wall_s) }
    $fig = & $py -B scripts\p9_exp5_day.py run --out-log "$log`_$label`_out.txt" --samples "$log`_$label`_samples.jsonl" --vm-samples "$log`_vm_samples.jsonl" `
        --container $container --start $rec.start --end $rec.end --wall $rec.wall_s --expected $ExpectedMessages
    try { $rec.figures = ($fig -join '') | ConvertFrom-Json } catch { $rec.figures = "no figures: $fig" }
    Say "run $run`: $($rec.status), wall $($rec.wall_s) s, figures $($fig -join '')"
    if ($rec.status -eq 'completed') {
        Export-Guarded -Path "$base/$label/seismic" -Name "p9-exp5-day-$Tag-$label" -TimeoutSec 900
        $cmp = & $py -B scripts\p7g_compare_bounded.py --a-export "out\export\p9-exp5-day-$Tag-$label\seismic" --a-run $run --b-export $ReferenceExport --b-run $Reference `
            --out "$log`_$label`_rows_vs_reference.json"
        $rec.rows_equal_reference = ($LASTEXITCODE -eq 0); $rec.compare = ($cmp -join ' ')
        Say "rows of $run against $Reference (triggers, station health; run_id and wall-clock fields left out): exit $LASTEXITCODE $($cmp -join ' ')"
    }
    $R.runs += $rec; Save
    if ($w -eq 'timeout') { break }
}

# ---- end of step A
Stop-VmMon
$after = Service-State
$R.service_restart = (($before -join '|') -ne ($after -join '|'))
$R.services_before = $before; $R.services_after = $after
$R.oom_killed = @($after | Where-Object { $_ -match ' true$' }).Count
$R.seis_topics_after = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
$R.topics_after = @(Topics).Count; $R.topics_before = $topicsBefore
$R.rules_sha256_after = Check-Rules 'after'
$R.step_minutes = [math]::Round(((Get-Date) - $stepStart).TotalMinutes, 1)
$R.stack_peak_mib_guard_checks = [math]::Round($script:stackSeen)
$completed = @($R.runs | Where-Object { $_.status -eq 'completed' })
$R.ok = (-not $R.service_restart) -and $R.seis_topics_after -eq 0 -and $R.topics_after -eq $topicsBefore -and `
        @($completed | Where-Object { -not $_.rows_equal_reference -or -not $_.figures.consumed_all }).Count -eq 0
Save
Say ("STEP A {0}: {1} of {2} runs completed in {3} min; service restart: {4}; seis.* topics {5}; topics before/after {6}/{7}; the cluster stays up (step B)" -f `
    $(if ($R.ok) { 'OK' } else { 'CHECK' }), $completed.Count, $coresList.Count, $R.step_minutes, $R.service_restart, $R.seis_topics_after, $topicsBefore, $R.topics_after)
exit $(if ($R.ok) { 0 } else { 1 })
