# Full Dev day into the contract tables under /seismic (append only: every repetition needs a new -Tag).
#   live:    UC1 (publishing its triggers) and UC2 side by side over p2.dev.waveform.chunks and p3.catalog.feed
#   bounded: UC1, then UC2, over the same topics
# Run ids p3-live-dev-<Tag> and p3-bounded-dev-<Tag>, shared by UC1 and UC2. The tree must be clean, so that every run
# records its commit. Needs kafka, namenode and datanode up and the dry runs out/replay/p2_dev_dryrun.jsonl and
# p3_catalog_dryrun.jsonl. Exports /seismic to out/export/p3e-<Tag>. Logs: out/logs/p3e_<Tag>_*.
#   .\scripts\uc2-day.ps1 -Tag b
param([Parameter(Mandatory)][string]$Tag)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
}
$py = "$root\.venv\Scripts\python.exe"
$log = "out\logs\p3e_$Tag"
New-Item -ItemType Directory -Force 'out\logs' | Out-Null
$wave = 'p2.dev.waveform.chunks'; $catalog = 'p3.catalog.feed'
$messages = 1468800
$liveRun = "p3-live-dev-$Tag"; $boundedRun = "p3-bounded-dev-$Tag"
$liveTriggers = "p3.dev.live-$Tag.triggers"; $boundedTriggers = "p3.dev.bounded-$Tag.triggers"
$commit = (& git rev-parse --short HEAD).Trim()
$uc1Name = 'seismic-uc1-dev'; $uc2Name = 'seismic-uc2-dev'
$replayLog = '/out/replay/p2_dev_log.jsonl'

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker kill $uc1Name $uc2Name 2>$null | Out-Null
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
function Clean-Tree {
    $head = (& git rev-parse --short HEAD).Trim()
    if ($head -ne $commit -or (& git status --porcelain)) { Stop-All "tree is not clean at $commit (HEAD $head)" }
}
function Topics { & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list }
function New-Topic([string]$name) {
    & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $name `
        --partitions 1 --replication-factor 1 --config retention.ms=-1 | Out-Null
    Must "create $name"
}
function End-Offsets([string]$name) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $name)) {
        $sum += [long]($line.Split(':')[-1])
    }
    return $sum
}
function ReadLines([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite')
    try { $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd() } finally { $fs.Dispose() }
    return @($t -split "`r?`n")
}
function Consumed([string]$path) {
    $last = @(ReadLines $path | Where-Object { $_ -like 'BATCH *' }) | Select-Object -Last 1
    if (-not $last) { return 0 }
    $end = ($last.Substring(6) | ConvertFrom-Json).end | ConvertFrom-Json
    $sum = 0
    foreach ($topic in $end.PSObject.Properties) { foreach ($p in $topic.Value.PSObject.Properties) { $sum += [long]$p.Value } }
    return $sum
}
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return }
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds
        if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s while waiting for $what" } else { $awake += $step }
        $last = $now
    }
    Stop-All "TIMEOUT waiting for $what"
}
function Start-Spark([string]$container, [string]$driverMemory, [string[]]$arguments, [string]$name) {
    Clean-Tree
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $driverMemory
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$name`_out.txt" -RedirectStandardError "$log`_$name`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null
    Say "$name started"
    return $p
}
function Close-Topic([string]$topic, [string]$name) {
    & "$root\scripts\replay.ps1" feed_uc2 --topic $topic --end-of-input *> "$log`_$name`_eoi.txt"
    Must "end of input on $topic"
}
function Uc1([string]$mode, [string]$run, [string]$topic) {
    $a = @('uc1_triggers', '--mode', $mode, '--topic', $wave, '--run-id', $run, '--output-root', '/seismic', '--work-root', '/spike/phase3',
           '--replay-log', $replayLog, '--triggers-topic', $topic)
    if ($mode -eq 'live') { $a += @('--stop-at-offset-sum', "$messages") }
    return $a
}
function Uc2([string]$mode, [string]$run, [string]$topic) {
    return @('uc2_candidates', '--mode', $mode, '--triggers-topic', $topic, '--catalog-topic', $catalog, '--run-id', $run,
             '--output-root', '/seismic', '--work-root', '/spike/phase3', '--replay-log', $replayLog)
}

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Say "keep-awake request accepted: $kept"
Clean-Tree
$existing = Topics
foreach ($t in $liveTriggers, $boundedTriggers) { if ($existing -contains $t) { Stop-All "$t exists" } }
& "$root\scripts\replay.ps1" verify_topic --topic $wave --compare /out/replay/p2_dev_dryrun.jsonl *> "$log`_input_waveform.txt"
Must "$wave check"
& "$root\scripts\replay.ps1" verify_topic --topic $catalog --compare /out/replay/p3_catalog_dryrun.jsonl *> "$log`_input_catalog.txt"
Must "$catalog check"
Say 'input topics equal their dry runs'
Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '5400' -WindowStyle Hidden | Out-Null
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'

# ------------------------------------------------------------ live
New-Topic $liveTriggers
$job1 = Start-Spark $uc1Name '896m' (Uc1 'live' $liveRun $liveTriggers) 'live_uc1'
$job2 = Start-Spark $uc2Name '768m' (Uc2 'live' $liveRun $liveTriggers) 'live_uc2'
Wait-Until { $job1.HasExited } 1800 'live UC1'
Say "live UC1 exit $($job1.ExitCode)"
if ($job1.ExitCode -ne 0) { Stop-All 'live UC1 failed' }
Close-Topic $liveTriggers 'live'
$target = (End-Offsets $liveTriggers) + (End-Offsets $catalog)
Say "trigger topic closed; UC2 has to reach offset sum $target"
Wait-Until { $job2.HasExited -or (Consumed "$log`_live_uc2_out.txt") -ge $target } 900 'live UC2 to read both topics'
& docker exec $uc2Name touch /tmp/stop | Out-Null
Wait-Until { $job2.HasExited } 180 'live UC2 stop'
Say "live UC2 exit $($job2.ExitCode), consumed $(Consumed "$log`_live_uc2_out.txt") of $target"
if ($job2.ExitCode -ne 0) { Stop-All 'live UC2 failed' }

# ------------------------------------------------------------ bounded
New-Topic $boundedTriggers
$job = Start-Spark $uc1Name '896m' (Uc1 'bounded' $boundedRun $boundedTriggers) 'bounded_uc1'
Wait-Until { $job.HasExited } 1800 'bounded UC1'
Say "bounded UC1 exit $($job.ExitCode)"
if ($job.ExitCode -ne 0) { Stop-All 'bounded UC1 failed' }
Close-Topic $boundedTriggers 'bounded'
$job = Start-Spark $uc2Name '768m' (Uc2 'bounded' $boundedRun $boundedTriggers) 'bounded_uc2'
Wait-Until { $job.HasExited } 900 'bounded UC2'
Say "bounded UC2 exit $($job.ExitCode)"
if ($job.ExitCode -ne 0) { Stop-All 'bounded UC2 failed' }

New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
Say "oom events: $($oom.Count)"
& $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
Clean-Tree
& "$root\scripts\export-hdfs.ps1" -Path /seismic -Name "p3e-$Tag"
Must 'export of /seismic'
Say "runs done; /seismic exported to out\export\p3e-$Tag"
exit [int]($oom.Count -ne 0)
