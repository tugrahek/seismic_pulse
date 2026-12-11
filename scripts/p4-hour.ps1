# Phase 4d on the real Dev hour 2019-07-06 03:00-04:00: UC1 (publishing its triggers) and UC2, live (replay at 20x) and bounded,
# into /spike/phase4/hour-<Tag> with scratch topics p3.p4d.* and their own checkpoints. Then: the one experiment_runs row of each
# run (finalize_run, twice), a list-only report on the sink folders of Phase 1, and the host checks: the rows against the
# offline core, live against bounded (reconcile.py), the TIMESTAMP twins and the Avro schemas (check_timestamps.py).
# /seismic and the topics seis.* are not written; their listing before and after is recorded. Needs kafka, namenode and datanode
# up, out/replay/p3_catalog_dryrun.jsonl and p3.catalog.feed. A repetition needs a new -Tag. The Hive part is p4-hive.ps1.
#   .\scripts\p4-hour.ps1 -Tag a
# Standby freezes the containers, so the script asks Windows to stay awake and stops on battery power; its timeouts count awake
# time only. Logs: out/logs/p4d_<Tag>_*. Runs record "<commit>-dirty" when the tree has uncommitted changes.
param([Parameter(Mandatory)][string]$Tag, [int]$Speed = 20, [string]$Uc2DriverMemory = '768m', [int]$Uc1LiveTriggerSeconds = 15)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', 'out\replay' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$catalog = 'p3.catalog.feed'
$dryRun = 'out\replay\p3_catalog_dryrun.jsonl'
$out = "/spike/phase4/hour-$Tag"; $work = '/spike/phase4'
$log = "out\logs\p4d_$Tag"
$messages = 61200
$wave = "p3.p4d.$Tag.waveform.chunks"
$liveRun = "p4d-live-$Tag"; $boundedRun = "p4d-bounded-$Tag"
$liveTriggers = "p3.p4d.live-$Tag.triggers"; $boundedTriggers = "p3.p4d.bounded-$Tag.triggers"
$replayLog = "p4d_hour_$Tag`_log.jsonl"
$uc1Name = "seismic-uc1-p4d-$Tag"; $uc2Name = "seismic-uc2-p4d-$Tag"
$export = "out\export\p4d-hour-$Tag"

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
function Spark([string]$name, [string[]]$arguments) {
    & "$PSScriptRoot\spark-submit.ps1" @arguments *> "$log`_$name`_out.txt"
    $rc = $LASTEXITCODE
    Say "$name exit $rc"
    return $rc
}
function List([string]$path, [string]$file) { & docker exec seismic-namenode-1 bash /tmp/list-hdfs.sh $path | Set-Content $file -Encoding ascii }
function Foreign([string]$tag) {
    # containers that are not part of this project (other sessions); only read, never stopped
    $names = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
    $lines = @("foreign containers running: $($names.Count)")
    if ($names.Count) { $lines += & docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' @names }
    $lines | Set-Content "$log`_foreign_$tag.txt" -Encoding ascii
    Say ($lines -join '; ')
}
$uc1 = @('uc1_triggers', '--topic', $wave, '--output-root', $out, '--work-root', $work, '--replay-log', "/out/replay/$replayLog")
$uc2 = @('uc2_candidates', '--catalog-topic', $catalog, '--output-root', $out, '--work-root', $work, '--replay-log', "/out/replay/$replayLog")

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Add-Type -AssemblyName System.Windows.Forms
$power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
Say "keep-awake request accepted: $kept; power line: $power"
if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }
Foreign 'start'

$existing = Topics
foreach ($name in $wave, $liveTriggers, $boundedTriggers) { if ($existing -contains $name) { Write-Host "$name exists: use a new -Tag"; exit 2 } }
& docker exec seismic-namenode-1 hdfs dfs -test -e $out
if ($LASTEXITCODE -eq 0) { Write-Host "$out exists: use a new -Tag"; exit 2 }
& docker cp 'scripts\list-hdfs.sh' 'seismic-namenode-1:/tmp/list-hdfs.sh'
List '/seismic' "$log`_seismic_before.txt"
List '/spike/phase1' "$log`_phase1_before.txt"
$seis = @($existing | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii
Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'   # event filters use the VM clock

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
$job1 = Start-Job-Container $uc1Name '896m' ($uc1 + @('--mode', 'live', '--run-id', $liveRun, '--triggers-topic', $liveTriggers,
    '--stop-at-offset-sum', "$messages", '--live-trigger-seconds', "$Uc1LiveTriggerSeconds")) 'live_uc1'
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
Foreign 'after_live'

# ------------------------------------------------------------ bounded
New-Topic $boundedTriggers
if ((Spark 'bounded_uc1' ($uc1 + @('--mode', 'bounded', '--run-id', $boundedRun, '--triggers-topic', $boundedTriggers))) -ne 0) { Stop-All 'bounded UC1 failed' }
& "$PSScriptRoot\replay.ps1" feed_uc2 --topic $boundedTriggers --end-of-input *> "$log`_bounded_eoi.txt"
Must 'end of input'
$env:SPARK_DRIVER_MEMORY = $Uc2DriverMemory
$rc = Spark 'bounded_uc2' ($uc2 + @('--mode', 'bounded', '--run-id', $boundedRun, '--triggers-topic', $boundedTriggers))
$env:SPARK_DRIVER_MEMORY = $null
if ($rc -ne 0) { Stop-All 'bounded UC2 failed' }

# ------------------------------------------------------------ one experiment_runs row per run; a second finalize changes nothing
$final = @('--output-root', $out, '--work-root', $work)
foreach ($run in $liveRun, $boundedRun) {
    if ((Spark "finalize_$run" (@('finalize_run', '--run-id', $run) + $final)) -ne 0) { Stop-All "finalize of $run failed" }
}
List "$out/bounded/experiment_runs" "$log`_runs_after_first_finalize.txt"
foreach ($run in $liveRun, $boundedRun) {
    if ((Spark "finalize_again_$run" (@('finalize_run', '--run-id', $run) + $final)) -ne 0) { Stop-All "second finalize of $run failed" }
}
List "$out/bounded/experiment_runs" "$log`_runs_after_second_finalize.txt"

# ------------------------------------------------------------ list-only report on the sink folders of Phase 1 (nothing may change)
$rc = Spark 'sink_report' @('sink_report', '--sink-root', '/spike/phase1/live/chunk_index_runs_avro', '--checkpoint-root', '/spike/phase1/checkpoints/chunk_index')
List '/spike/phase1' "$log`_phase1_after.txt"
List '/seismic' "$log`_seismic_after.txt"
$seis = @(Topics | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
Foreign 'end'

# ------------------------------------------------------------ compare
& "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p4d-hour-$Tag"
Must 'export'
& $py -B src\replay\check_uc2.py --export $export --run $liveRun --uc1-run $liveRun --catalog $dryRun --other $boundedRun --out "$log`_live_check.json" | Out-Null
$r1 = $LASTEXITCODE; Say "live rows equal the offline core and the bounded run: exit $r1"
& $py -B src\replay\check_uc2.py --export $export --run $boundedRun --uc1-run $boundedRun --catalog $dryRun --out "$log`_bounded_check.json" | Out-Null
$r2 = $LASTEXITCODE; Say "bounded rows equal the offline core: exit $r2"
& $py -B src\replay\reconcile.py --export $export --live-run-id $liveRun --bounded-run-id $boundedRun --out "$log`_reconcile.json" 2> "$log`_reconcile.txt"
$r3 = $LASTEXITCODE; Say "reconcile live against bounded: exit $r3"
& $py -B src\replay\check_timestamps.py --export $export --bounded $boundedRun --live $liveRun --out "$log`_timestamps.json" | Out-Null
$r4 = $LASTEXITCODE; Say "TIMESTAMP twins and Avro schemas: exit $r4"
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
Say "oom events: $($oom.Count)"
@("oom events: $($oom.Count)") | Set-Content "$log`_oom.txt" -Encoding ascii
& $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
Say "power line at the end: $([System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus)"
exit [int](($r1 + $r2 + $r3 + $r4 + $oom.Count + [int]($rc -ne 0)) -ne 0)
