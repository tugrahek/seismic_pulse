# Phase 6b on the real Dev hour 2019-07-06 03:00-04:00: UC1 with the UC4 feature flag (publishing triggers, features and progress to
# p6.*) and the job that runs the UC2 core and the UC4 join (jobs/uc4_magnitude.py, placeholder model), live (replay at 20x) and
# bounded, into /spike/phase6/hour-<Tag> with scratch topics p6.<Tag>.*. Also UC1 with the flag off (bounded, no publishing), to
# be compared with the Phase 4 run of the same hour. Then the one experiment_runs row of each run (finalize_run), a listing of
# /seismic and the topics before and after (nothing may change), an export, and the host checks (scripts/check_p6b.py, the
# live against bounded reconciliation). /seismic and the topics seis.* are not written. The Hive part is p6b-hive.ps1.
#   .\scripts\p6b.ps1 -Tag a
# Needs kafka, namenode and datanode up, out/replay/p3_catalog_dryrun.jsonl, p3.catalog.feed, the Phase 4 export out/export/p4d-hour-a and
# out/p6a/hour/ (the offline feature table of 6a). Standby freezes the containers: the script asks Windows to stay awake and stops on battery
# power; its timeouts count awake time only. A repetition needs a new -Tag. Logs: out/logs/p6b_<Tag>_*. Runs record "<commit>-dirty"
# while the tree has uncommitted changes.
param([Parameter(Mandatory)][string]$Tag, [int]$Speed = 20, [string]$Uc2DriverMemory = '768m', [int]$Uc1LiveTriggerSeconds = 15)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', 'out\replay', 'out\p6b' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$catalog = 'p3.catalog.feed'
$out = "/spike/phase6/hour-$Tag"; $work = '/spike/phase6'
$log = "out\logs\p6b_$Tag"
$messages = 61200
$wave = "p6.$Tag.waveform.chunks"
$liveRun = "p6b-live-$Tag"; $boundedRun = "p6b-bounded-$Tag"; $offRun = "p6b-off-$Tag"
$liveTriggers = "p6.$Tag.live.triggers"; $boundedTriggers = "p6.$Tag.bounded.triggers"
$replayLog = "p6b_hour_$Tag`_log.jsonl"
$model = '/work/conf/models/eew_magnitude.p6b-placeholder.json'
$uc1Name = "seismic-uc1-p6b-$Tag"; $uc4Name = "seismic-uc4-p6b-$Tag"
$export = "out\export\p6b-$Tag"

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker kill $uc1Name $uc4Name 2>$null | Out-Null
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
function Spark([string]$name, [string[]]$arguments) {
    & "$PSScriptRoot\spark-submit.ps1" @arguments *> "$log`_$name`_out.txt"
    $rc = $LASTEXITCODE
    Say "$name exit $rc"
    return $rc
}
function List([string]$path, [string]$file) { & (Join-Path $PSScriptRoot 'hdfs-client.ps1') -Script list-hdfs.sh -Path $path -Out $file }
function Foreign([string]$tag) {
    # containers that are not part of this project (other sessions); only read, never stopped
    $names = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
    $lines = @("foreign containers running: $($names.Count)")
    if ($names.Count) { $lines += & docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' @names }
    $lines | Set-Content "$log`_foreign_$tag.txt" -Encoding ascii
    Say ($lines -join '; ')
}
$uc1On = @('uc1_triggers', '--topic', $wave, '--output-root', $out, '--work-root', $work, '--replay-log', "/out/replay/$replayLog",
           '--uc4-features', '--model', $model)
$uc1Off = @('uc1_triggers', '--topic', $wave, '--output-root', $out, '--work-root', $work, '--replay-log', "/out/replay/$replayLog")
$uc4 = @('uc4_magnitude', '--catalog-topic', $catalog, '--model', $model, '--output-root', $out, '--work-root', $work)

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Add-Type -AssemblyName System.Windows.Forms
$power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
Say "keep-awake request accepted: $kept; power line: $power"
if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }
if (-not $kept) { Say 'keep-awake not accepted: stopped'; exit 3 }
Foreign 'start'

$existing = Topics
foreach ($name in $wave, $liveTriggers, $boundedTriggers) { if ($existing -contains $name) { Write-Host "$name exists: use a new -Tag"; exit 2 } }
& "$PSScriptRoot\hdfs-client.ps1" -Script hdfs-exists.sh -Path $out | Out-Null
if ($LASTEXITCODE -eq 0) { Write-Host "$out exists: use a new -Tag"; exit 2 }
List '/seismic' "$log`_seismic_before.txt"
List '/spike/phase4/hour-a' "$log`_phase4_before.txt"
$seis = @($existing | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii
Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'   # event filters use the VM clock

& "$PSScriptRoot\replay.ps1" verify_topic --topic $catalog --compare /out/replay/p3_catalog_dryrun.jsonl *> "$log`_catalog_topic.txt"
Must 'catalog topic check'
Say "$catalog equals the producer dry run"
& "$PSScriptRoot\replay.ps1" uc4_expected --triggers /out/p6a/hour/dev_day_triggers.jsonl --features /out/p6a/hour/dev_day_features.jsonl `
    --model $model --out /out/p6b/expected_hour.jsonl *> "$log`_expected.txt"
Must 'expected rows'
Say "expected rows from the offline feature table: $((Get-Content "$log`_expected.txt" | Select-Object -Last 1))"
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '3600' `
    -WindowStyle Hidden | Out-Null

# ------------------------------------------------------------ live
New-Topic $liveTriggers
$replay = Start-Logged @('scripts\replay.ps1', 'run_producer', 'waveform', $wave, '--bootstrap', 'kafka:19092', '--stations', 'dev',
    '--start', '2019-07-06T03:00:00Z', '--end', '2019-07-06T04:00:00Z', '--speed', "$Speed", '--data-dir', '/cache', '--log', "/out/replay/$replayLog") 'replay'
Say "replay at ${Speed}x into $wave"
Wait-Until { (Topics) -contains $wave } 60 "$wave to exist"
$job1 = Start-Job-Container $uc1Name '896m' ($uc1On + @('--mode', 'live', '--run-id', $liveRun, '--triggers-topic', $liveTriggers,
    '--stop-at-offset-sum', "$messages", '--live-trigger-seconds', "$Uc1LiveTriggerSeconds")) 'live_uc1'
$job2 = Start-Job-Container $uc4Name $Uc2DriverMemory ($uc4 + @('--mode', 'live', '--run-id', $liveRun, '--triggers-topic', $liveTriggers)) 'live_uc4'
Wait-Until { $replay.HasExited } 900 'replay end'
Say "replay finished (exit $($replay.ExitCode))"
Wait-Until { $job1.HasExited } 600 'UC1 to consume the topic'
Say "live UC1 exit $($job1.ExitCode)"
if ($job1.ExitCode -ne 0) { Stop-All 'live UC1 failed' }
& "$PSScriptRoot\replay.ps1" feed_uc2 --topic $liveTriggers --end-of-input *> "$log`_live_eoi.txt"
Must 'end of input'
$target = (End-Offsets $liveTriggers) + (End-Offsets $catalog)
Say "trigger topic closed ($(End-Offsets $liveTriggers) messages); the UC2+UC4 job has to reach offset sum $target"
Wait-Until { $job2.HasExited -or (Consumed "$log`_live_uc4_out.txt") -ge $target } 600 'the UC2+UC4 job to read both topics'
& docker exec $uc4Name touch /tmp/stop | Out-Null
Wait-Until { $job2.HasExited } 120 'UC2+UC4 stop'
Say "live UC2+UC4 exit $($job2.ExitCode), consumed $(Consumed "$log`_live_uc4_out.txt") of $target"
if ($job2.ExitCode -ne 0) { Stop-All 'live UC2+UC4 failed' }
Foreign 'after_live'

# ------------------------------------------------------------ bounded, and UC1 with the flag off
New-Topic $boundedTriggers
if ((Spark 'bounded_uc1' ($uc1On + @('--mode', 'bounded', '--run-id', $boundedRun, '--triggers-topic', $boundedTriggers))) -ne 0) { Stop-All 'bounded UC1 failed' }
& "$PSScriptRoot\replay.ps1" feed_uc2 --topic $boundedTriggers --end-of-input *> "$log`_bounded_eoi.txt"
Must 'end of input'
$env:SPARK_DRIVER_MEMORY = $Uc2DriverMemory
$rc = Spark 'bounded_uc4' ($uc4 + @('--mode', 'bounded', '--run-id', $boundedRun, '--triggers-topic', $boundedTriggers))
$env:SPARK_DRIVER_MEMORY = $null
if ($rc -ne 0) { Stop-All 'bounded UC2+UC4 failed' }
if ((Spark 'off_uc1' ($uc1Off + @('--mode', 'bounded', '--run-id', $offRun))) -ne 0) { Stop-All 'flag-off UC1 failed' }

# ------------------------------------------------------------ one experiment_runs row per run
$final = @('--output-root', $out, '--work-root', $work)
foreach ($run in $liveRun, $boundedRun, $offRun) {
    if ((Spark "finalize_$run" (@('finalize_run', '--run-id', $run) + $final)) -ne 0) { Stop-All "finalize of $run failed" }
}
List '/seismic' "$log`_seismic_after.txt"
$seis = @(Topics | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
Foreign 'end'

# ------------------------------------------------------------ compare
& "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p6b-$Tag"
Must 'export'
& $py -B scripts\check_p6b.py main --export $export --dir "hour-$Tag" --live $liveRun --bounded $boundedRun --off $offRun `
    --ref-export out\export\p4d-hour-a --ref-live p4d-live-a --ref-bounded p4d-bounded-a --expected out\p6b\expected_hour.jsonl `
    --out "$log`_check.json" | Out-Null
$r1 = $LASTEXITCODE; Say "UC1 flag off/on, UC2 tables and predictions against the Phase 4 run and the offline rows: exit $r1"
& $py -B src\replay\reconcile.py --export "$export\hour-$Tag" --live-run-id $liveRun --bounded-run-id $boundedRun --out "$log`_reconcile.json" 2> "$log`_reconcile.txt"
$r2 = $LASTEXITCODE; Say "reconcile live against bounded: exit $r2"
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
Say "oom events: $($oom.Count)"
@("oom events: $($oom.Count)") | Set-Content "$log`_oom.txt" -Encoding ascii
& $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
Say "power line at the end: $([System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus)"
exit [int](($r1 + $r2 + $oom.Count) -ne 0)
