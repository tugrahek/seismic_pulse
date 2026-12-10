# UC1 -> UC2 on the real Dev hour 2019-07-06 03:00-04:00, scratch topics p3.* and output /spike/phase3/uc2-hour-<Tag>.
#   live:    the waveform replay at 20x into its own topic, the UC1 job publishing its triggers and the UC2 job beside it;
#            after UC1 the trigger topic is closed (end_of_input) and UC2 is stopped once it has read everything.
#   bounded: UC1 and then UC2 over the same waveform topic and catalog topic.
# Both runs must hold the rows of the core run offline on their UC1 triggers and the catalog dry run, and the same rows as
# each other. UC1 and UC2 of one run share the run id.
#   .\scripts\uc2-hour.ps1 -Tag a
# Standby freezes the containers (on battery after a few idle minutes), so the script asks Windows to stay awake while it
# runs (no power setting is changed) and its timeouts count awake time only.
# Needs kafka, namenode and datanode up, and out/replay/p3_catalog_dryrun.jsonl (README, UC2). A repetition needs a new
# -Tag. Logs: out/logs/p3c_hour_<tag>_*.
param([Parameter(Mandatory)][string]$Tag, [int]$Speed = 20, [string]$Uc2DriverMemory = '768m')
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', 'out\p3', 'out\replay' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$catalog = 'p3.catalog.feed'
$dryRun = 'out\replay\p3_catalog_dryrun.jsonl'
$out = "/spike/phase3/uc2-hour-$Tag"
$log = "out\logs\p3c_hour_$Tag"
$messages = 61200
$wave = "p3.hour.live-$Tag.waveform.chunks"
$liveRun = "p3-hour-live-$Tag"; $boundedRun = "p3-hour-bounded-$Tag"
$liveTriggers = "p3.hour.live-$Tag.triggers"; $boundedTriggers = "p3.hour.bounded-$Tag.triggers"
$replayLog = "p3_hour_$Tag`_log.jsonl"
$uc1Name = "seismic-uc1-$Tag"; $uc2Name = "seismic-uc2-$Tag"

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker kill $uc1Name $uc2Name 2>$null | Out-Null
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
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
        Start-Sleep -Milliseconds 500
        $now = Get-Date
        $step = ($now - $last).TotalSeconds
        if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s while waiting for $what" } else { $awake += $step }
        $last = $now
    }
    Stop-All "TIMEOUT waiting for $what"
}
function Start-Logged([string[]]$arguments, [string]$name) {
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$name`_out.txt" -RedirectStandardError "$log`_$name`_err.txt"
    $null = $p.Handle
    return $p
}
function Start-Job-Container([string]$container, [string]$driverMemory, [string[]]$arguments, [string]$name) {
    $env:SPARK_RUN_NAME = $container
    $env:SPARK_DRIVER_MEMORY = $driverMemory
    $p = Start-Logged (@('scripts\spark-submit.ps1') + $arguments) $name
    $env:SPARK_RUN_NAME = $null
    $env:SPARK_DRIVER_MEMORY = $null
    Say "$name started"
    return $p
}
$uc1 = @('uc1_triggers', '--topic', $wave, '--output-root', $out, '--work-root', '/spike/phase3', '--replay-log', "/out/replay/$replayLog")
$uc2 = @('uc2_candidates', '--catalog-topic', $catalog, '--output-root', $out, '--work-root', '/spike/phase3', '--replay-log', "/out/replay/$replayLog")

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    # continuous + system required + display required; released when this process ends
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Say "keep-awake request accepted: $kept"

$existing = Topics
foreach ($name in $wave, $liveTriggers, $boundedTriggers) { if ($existing -contains $name) { Write-Host "$name exists: use a new -Tag"; exit 2 } }
Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'   # event filters use the VM clock

if ($existing -notcontains $catalog) {
    & "$PSScriptRoot\replay.ps1" run_producer catalog $catalog --bootstrap kafka:19092 --start 2019-07-06T00:00:00Z `
        --end 2019-07-14T00:00:00Z --log /out/replay/p3_catalog_log.jsonl *> "$log`_catalog_replay.txt"
    Must 'catalog replay'
    Say "$catalog written by the course catalog producer"
}
& "$PSScriptRoot\replay.ps1" verify_topic --topic $catalog --compare /out/replay/p3_catalog_dryrun.jsonl *> "$log`_catalog_topic.txt"
Must 'catalog topic check'
Say "$catalog equals the producer dry run"

Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '3600' `
    -WindowStyle Hidden | Out-Null

# ------------------------------------------------------------ live
New-Topic $liveTriggers
$replay = Start-Logged @('scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', 'dev',
    '--start', '2019-07-06T03:00:00Z', '--end', '2019-07-06T04:00:00Z', '--speed', "$Speed", '--data-dir', '/cache', '--log', "/out/replay/$replayLog") 'replay'
Say "replay at ${Speed}x into $wave"
Wait-Until { (Topics) -contains $wave } 60 "$wave to exist"
$job1 = Start-Job-Container $uc1Name '896m' ($uc1 + @('--mode', 'live', '--run-id', $liveRun, '--triggers-topic', $liveTriggers, '--stop-at-offset-sum', "$messages")) 'live_uc1'
$job2 = Start-Job-Container $uc2Name $Uc2DriverMemory ($uc2 + @('--mode', 'live', '--run-id', $liveRun, '--triggers-topic', $liveTriggers)) 'live_uc2'
Wait-Until { $replay.HasExited } 900 'replay end'
Say "replay finished (exit $($replay.ExitCode))"
Wait-Until { $job1.HasExited } 600 'UC1 to consume the topic'
Say "live UC1 exit $($job1.ExitCode)"
if ($job1.ExitCode -ne 0) { Stop-All 'live UC1 failed' }
& "$PSScriptRoot\replay.ps1" feed_uc2 --topic $liveTriggers --end-of-input *> "$log`_live_eoi.txt"
Must 'end of input'
$target = (End-Offsets $liveTriggers) + (End-Offsets $catalog)
Say "trigger topic closed; UC2 has to reach offset sum $target"
Wait-Until { $job2.HasExited -or (Consumed "$log`_live_uc2_out.txt") -ge $target } 600 'UC2 to read both topics'
& docker exec $uc2Name touch /tmp/stop | Out-Null
Wait-Until { $job2.HasExited } 120 'UC2 stop'
Say "live UC2 exit $($job2.ExitCode), consumed $(Consumed "$log`_live_uc2_out.txt") of $target"
if ($job2.ExitCode -ne 0) { Stop-All 'live UC2 failed' }

# ------------------------------------------------------------ bounded
New-Topic $boundedTriggers
$a = $uc1 + @('--mode', 'bounded', '--run-id', $boundedRun, '--triggers-topic', $boundedTriggers)
& "$PSScriptRoot\spark-submit.ps1" @a *> "$log`_bounded_uc1_out.txt"
Say "bounded UC1 exit $LASTEXITCODE"
Must 'bounded UC1'
& "$PSScriptRoot\replay.ps1" feed_uc2 --topic $boundedTriggers --end-of-input *> "$log`_bounded_eoi.txt"
Must 'end of input'
$env:SPARK_DRIVER_MEMORY = $Uc2DriverMemory
$a = $uc2 + @('--mode', 'bounded', '--run-id', $boundedRun, '--triggers-topic', $boundedTriggers)
& "$PSScriptRoot\spark-submit.ps1" @a *> "$log`_bounded_uc2_out.txt"
$rc = $LASTEXITCODE
$env:SPARK_DRIVER_MEMORY = $null
Say "bounded UC2 exit $rc"
if ($rc -ne 0) { Stop-All 'bounded UC2 failed' }

# ------------------------------------------------------------ compare
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
& "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p3c-hour-$Tag"
Must 'export'
$export = "out\export\p3c-hour-$Tag"
& $py -B src\replay\check_uc2.py --export $export --run $liveRun --uc1-run $liveRun --catalog $dryRun --other $boundedRun --out "$log`_live_check.json" | Out-Null
$r1 = $LASTEXITCODE; Say "live rows equal the offline core and the bounded run: exit $r1"
& $py -B src\replay\check_uc2.py --export $export --run $boundedRun --uc1-run $boundedRun --catalog $dryRun --out "$log`_bounded_check.json" | Out-Null
$r2 = $LASTEXITCODE; Say "bounded rows equal the offline core: exit $r2"
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
Say "oom events: $($oom.Count)"
& $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
exit [int](($r1 + $r2 + $oom.Count) -ne 0)
