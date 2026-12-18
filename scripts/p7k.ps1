# Phase 7k, Experiment 3 (ROADMAP: reprocessing with v2): the live chain of 2019-07-06 (40 stations) run again from the EARLIEST offset of the topics that the committed Experiment 1 run
# p7-exp1b-0706-live read (p6.p7g-c-0706.*, read only), with the v2 rules (conf/rules.v2.json: ON threshold 3.5) and, in run v2, eew_magnitude v2 (conf/models/eew_magnitude.v2.json:
# the v1 estimate stretched, one new defaulted prediction field). Scratch only: trigger topics p6.p7k-<Tag>.<run>.triggers, output below /spike/phase7/p7k-<Tag>, run ids p7k-<Tag>-<run>;
# nothing is written to /seismic or to a seis.* topic (the listing of /seismic is taken before and after and must be identical). No producer runs: the input is the baseline's own.
#   -Runs v2,r2   v2 = rules v2 + model v2;  r2 = rules v2 + model v1 (v2 rules only: separates the two effects)
# Per run: UC1 live (--uc4-features, --live-trigger-seconds 1, as the baseline) and the UC2+UC4 job live, UC1 stopped when it has read the topic, trigger topic closed, UC2+UC4 stopped, the
# trigger topic dumped, finalize_run. At the end of the session the output is exported (under the wait guards). Guards: power watchdog and keep-awake, UC1 and UC2+UC4 memory guards (1,900 MiB)
# in every wait, OOM scan, session samplers, VM sampler, host CPU log, -ExpectedHead, rules hash before and after, no service restart, the 40-minute cap (a run is not started after it). A failure
# stops the session (Stop-All): nothing is repeated or tuned. The two baseline topics must still end at the offsets the baseline session recorded; if not, the session stops before any job.
#   .\scripts\p7k.ps1 -Tag a -ExpectedHead d1d0acb -Runs v2,r2
param([Parameter(Mandatory)][string]$ExpectedHead,
      [string]$Tag = 'a', [string[]]$Runs = @('v2', 'r2'), [int]$MaxMinutes = 40,
      [string]$BaseWave = 'p6.p7g-c-0706.waveform.chunks', [string]$BaseCatalog = 'p6.p7g-c-0706.catalog.feed', [string]$BaseTopicsFile = 'out\p7g\c-live-0706_topics.txt',
      [string]$BaseWaveLog = 'p7g_c_0706_wave_log.jsonl')
$ErrorActionPreference = 'Continue'
$Runs = @($Runs | ForEach-Object { $_ -split ',' } | Where-Object { $_ })     # powershell -File passes 'v2,r2' as one string
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\p7k' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'
$workBase = "/spike/phase7/p7k-$Tag"
$outRoot = "$workBase/seismic"
$Kind = 'runs'
$log = "out\p7k\$Tag-$Kind"
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$script:job = $null; $script:jobName = $null; $script:uc3Name = $null; $script:sampler = $null; $script:marker = $null; $script:vmMarker = $null; $script:vmProc = $null
$script:exitCode = 0

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
. (Join-Path $PSScriptRoot 'p7f-guard.ps1')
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
        if ($cmd -like '*p6.p7k-*') { $mine += $id }
    }
    return $mine
}
function Stop-All([string]$why) {
    Say "STOPPED, session $Kind (tag $Tag) is aborted: $why"
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null; Say "producer container $id killed" }
    foreach ($id in @(& docker ps -q --filter 'name=-p7k-')) { & docker kill $id 2>$null | Out-Null; Say "job container $id killed" }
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
# a job in its own container; no switch of the configuration is passed (the defaults of the code apply), as in scripts/p7g.ps1
$gcOpts = '-Xlog:gc:stdout:uptime -XX:NativeMemoryTracking=summary'
function Start-Spark([string]$container, [string]$driverMemory, [string[]]$arguments, [string]$label, [string]$javaOpts) {
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $driverMemory; $env:SPARK_EXTRA_JAVA_OPTIONS = $javaOpts
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$label`_out.txt" -RedirectStandardError "$log`_$label`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null; $env:SPARK_EXTRA_JAVA_OPTIONS = $null
    Say "$label started (container $container)"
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


# ---------------------------------------------------------------------------------------------- one run
function Run-One([string]$name) {
    $run = "p7k-$Tag-$name"; $trig = "p6.p7k-$Tag.$name.triggers"
    $uc1 = "seismic-uc1-p7k-$Tag-$name"; $uc4 = "seismic-uc4-p7k-$Tag-$name"
    $rules = '/work/conf/rules.v2.json'
    $model = if ($name -eq 'v2') { '/work/conf/models/eew_magnitude.v2.json' } else { '/work/conf/models/eew_magnitude.v1.json' }
    $work = "$workBase/work/$name"
    New-Topic $trig
    $t0 = Get-Date
    $a1 = @('--topic', $BaseWave, '--config', $rules, '--output-root', $outRoot, '--work-root', $work, '--replay-log', "/out/replay/$BaseWaveLog", '--uc4-features', '--model', $model,
            '--mode', 'live', '--run-id', $run, '--triggers-topic', $trig, '--progress-log', '--live-trigger-seconds', '1')
    $a4 = @('uc4_magnitude', '--catalog-topic', $BaseCatalog, '--config', $rules, '--model', $model, '--output-root', $outRoot, '--work-root', $work, '--mode', 'live', '--run-id', $run,
            '--triggers-topic', $trig, '--live-trigger-seconds', '1')
    $script:jobName = $uc1; $script:uc3Name = $uc4          # the memory guards: the UC1 container and (in the slot of the second guard) the UC2+UC4 container
    $l1 = "$log`_$name`_uc1_out.txt"; $l4 = "$log`_$name`_uc4_out.txt"
    Say "run $name ($run): rules v2, model $(Split-Path -Leaf $model), from the earliest offset of $BaseWave ($($script:total) messages) and $BaseCatalog ($($script:totalCat))"
    $j1 = Start-Spark $uc1 '' (@('uc1_triggers') + $a1) "$name`_uc1" $gcOpts
    $j4 = Start-Spark $uc4 '768m' $a4 "$name`_uc4" ''
    Wait-Until { $j1.HasExited -or (Consumed $l1) -ge $script:total } 1500 'UC1 to consume the topic'
    $caught = [math]::Round(((Get-Date) - $t0).TotalSeconds)
    Say "UC1 consumed $(Consumed $l1) of $($script:total) after $caught s"
    if (-not $j1.HasExited) { & docker exec $uc1 touch /tmp/stop | Out-Null }
    Wait-Until { $j1.HasExited } 400 'UC1 to stop'
    Say "UC1 exit $($j1.ExitCode), consumed $(Consumed $l1) of $($script:total), $(Batches $l1) batch records"
    $script:jobName = $null
    if ($j1.ExitCode -ne 0) { Stop-All 'UC1 failed' }
    Close-Topic $trig $name
    $target = (End-Offsets $trig) + $script:totalCat
    Say "trigger topic closed ($(End-Offsets $trig) messages); the UC2+UC4 job has to reach offset sum $target"
    Wait-Until { $j4.HasExited -or (Consumed $l4) -ge $target } 900 'the UC2+UC4 job to read both topics'
    & docker exec $uc4 touch /tmp/stop | Out-Null
    Wait-Until { $j4.HasExited } 240 'the UC2+UC4 job to stop'
    Say "UC2+UC4 exit $($j4.ExitCode), consumed $(Consumed $l4) of $target"
    $script:uc3Name = $null
    $t2 = Get-Date
    if ($j4.ExitCode -ne 0) { Stop-All 'the UC2+UC4 job failed' }
    & docker run --rm --memory 512m --network seismic_default -v "$root\scripts:/s:ro" -v "$root\out:/out" seismic-replay:1 python /s/p7c_container.py dump-topic $trig "/out/p7k/$Tag-$name`_triggers.jsonl" 2>&1 | Out-Null
    Must "dump of $trig"
    $pf = Start-Spark "seismic-p7k-fin-$Tag-$name" '1024m' @('finalize_run', '--run-id', $run, '--output-root', $outRoot, '--work-root', $work) "$name`_finalize" ''
    Wait-Until { $pf.HasExited } 900 'finalize_run'
    Say "finalize_run exit $($pf.ExitCode)"
    if ($pf.ExitCode -ne 0) { Stop-All 'finalize_run failed' }
    Record-Run $name 'reprocessing run' $uc1 $t0 $t2 0 @{ run_id = $run; model = (Split-Path -Leaf $model); rules = 'rules.v2.json'; messages = $script:total; catalog_messages = $script:totalCat; uc1_caught_up_s = $caught
                                                          export_dir = "p7k-$Tag"; uc1_container = $uc1; uc4_container = $uc4; trigger_topic = $trig }
    Stage-Seconds "run $name" $t0
}
function Run-All {
    foreach ($n in $Runs) {
        if (Cap-Reached $n) { continue }
        Run-One $n
    }
    Stop-Sampler; Stop-VmMon
    $script:marker = $null
    Export-Guarded -Path $outRoot -Name "p7k-$Tag"
    Say "outputs exported to out\export\p7k-$Tag"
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
Say "session $Kind tag $Tag (defaults of the code, rules v2; runs: $($Runs -join ' ')); input $BaseWave and $BaseCatalog from the earliest offset (read only); cap $MaxMinutes min; keep-awake: $kept; power: $power; HEAD $head; origin/main $((& git rev-parse --short origin/main).Trim()); C: free $free GB"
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
# the baseline topics must still end where the baseline session left them (read only; no replay is started here)
$expected = @(Get-Content $BaseTopicsFile)
$script:total = End-Offsets $BaseWave; $script:totalCat = End-Offsets $BaseCatalog
Say "baseline topics: $BaseWave $($script:total) messages, $BaseCatalog $($script:totalCat); recorded by the baseline session: $($expected -join ', ')"
if ($expected[0] -ne "wave $($script:total)" -or $expected[1] -ne "catalog $($script:totalCat)") { Stop-All 'the baseline topics are not as the baseline session left them' }
$sessionSeconds = $MaxMinutes * 60 + 1800
Start-VmMon $sessionSeconds
Start-Sampler $sessionSeconds
Log-HostCpu -Start          # the host CPU at the start of the session
$sessionStart = Get-Date

# ---------------------------------------------------------------------------------------------- the session
Run-All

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
