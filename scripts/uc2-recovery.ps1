# Interrupts UC2 (and UC1) and resumes them, then compares with what an uninterrupted run produces. Input: the closed
# trigger topic and the waveform topic of an hour run (uc2-hour.ps1 -Tag <Source>) and p3.catalog.feed, all read only
# here. Output below /spike/phase3/uc2-rec-<Tag>; checkpoints below /spike/phase3.
#   .\scripts\uc2-recovery.ps1 -Tag a -Source b
# UC2 cases (live mode, small micro-batches, resumed with the same run id):
#   graceful      stop file between two micro-batches
#   killearly     docker kill as soon as a micro-batch starts, before it has put any file in place
#   kill          docker kill 1.2 s into a micro-batch
#   killpublish   docker kill after a batch's candidates file is in place, before its history file
#   killfinal     the same in the last batches, where end_of_input releases most rows
#   fail          injected failure between two renames
#   uc1dup        UC1 killed after it published a batch and before it committed it (the NameNode is paused for a few
#                 seconds so that the commit cannot be written), resumed; UC2 then reads the topic with the repeats
# A repetition needs a new -Tag. Logs: out/logs/p3d_<tag>_*.
param([Parameter(Mandatory)][string]$Tag, [string]$Source = 'b',
      [string[]]$Cases = @('graceful', 'killearly', 'kill', 'killpublish', 'killfinal', 'fail', 'uc1dup'))
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', "out\p3\rec-$Tag" | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$catalog = 'p3.catalog.feed'
$triggers = "p3.hour.live-$Source.triggers"
$wave = "p3.hour.live-$Source.waveform.chunks"
$dupTopic = "p3.hour.rec-$Tag.triggers"
$out = "/spike/phase3/uc2-rec-$Tag"
$log = "out\logs\p3d_$Tag"
$batchSize = 3000

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker unpause seismic-namenode-1 2>$null | Out-Null
    foreach ($c in @(& docker ps --filter "name=seismic-rec-$Tag-" --format '{{.Names}}')) { if ($c) { & docker kill $c | Out-Null } }
    exit 1
}
function ReadLines([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite')
    try { $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd() } finally { $fs.Dispose() }
    return @($t -split "`r?`n")
}
function Matching([string]$path, [string]$pattern) { @(ReadLines $path | Where-Object { $_ -match $pattern }) }
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what, [int]$pollMs = 300) {
    $awake = 0.0; $last = Get-Date
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return }
        Start-Sleep -Milliseconds $pollMs
        $now = Get-Date; $step = ($now - $last).TotalSeconds
        if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s while waiting for $what" } else { $awake += $step }
        $last = $now
    }
    Stop-All "TIMEOUT waiting for $what"
}
function Hdfs([string]$cmd) { & "$PSScriptRoot\hdfs-client.ps1" -Command $cmd }   # client container, not the NameNode's
function End-Offsets([string]$name) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $name)) {
        $sum += [long]($line.Split(':')[-1])
    }
    return $sum
}
function Consumed([string]$path) {
    $last = @(Matching $path '^BATCH ') | Select-Object -Last 1
    if (-not $last) { return 0 }
    $end = ($last.Substring(6) | ConvertFrom-Json).end | ConvertFrom-Json
    $sum = 0
    foreach ($topic in $end.PSObject.Properties) { foreach ($p in $topic.Value.PSObject.Properties) { $sum += [long]$p.Value } }
    return $sum
}
function Batches([string]$path) { (Matching $path '^BATCH .*"rows": [1-9]').Count }
function Start-Segment([string]$case, [int]$n, [string[]]$arguments) {
    $container = "seismic-rec-$Tag-$case"
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = '768m'
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$case`_seg$n`_out.txt" -RedirectStandardError "$log`_$case`_seg$n`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null
    Say "$case segment $n started"
    return $p
}
function Wait-Gone([string]$container) {
    Wait-Until { -not @(& docker ps -a --filter "name=^$container$" --format '{{.Names}}') } 60 "removal of $container"
}
# what the interruption left behind: planned and committed batches, the last files of the run, staging
function Save-State([string]$job, [string]$run, [string]$case) {
    $ckpt = "/spike/phase3/checkpoints/$job/$run"
    $offsets = @(Hdfs "hdfs dfs -ls $ckpt/offsets" | Where-Object { $_ -match '/offsets/\d+$' }).Count
    $commits = @(Hdfs "hdfs dfs -ls $ckpt/commits" | Where-Object { $_ -match '/commits/\d+$' }).Count
    Say "$case after the interruption: planned batches=$offsets committed=$commits"
    Hdfs "hdfs dfs -ls -R $out | grep $run-b | sort -k8" | Set-Content "$log`_$case`_tables_after_stop.txt" -Encoding ascii
    Hdfs "hdfs dfs -ls -R /spike/phase3/staging/$run" | Set-Content "$log`_$case`_staging_after_stop.txt" -Encoding ascii
    return $offsets - $commits
}

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Say "keep-awake request accepted: $kept"

if (Test-Path -LiteralPath "out\p3\rec-$Tag\clean.jsonl") { Say "out\p3\rec-$Tag exists: use a new -Tag"; exit 2 }
$total = (End-Offsets $triggers) + (End-Offsets $catalog)
Say "input: $triggers and $catalog, offset sum $total, micro-batches of $batchSize"
& "$PSScriptRoot\replay.ps1" dump_topic --topic $triggers --save "/out/p3/rec-$Tag/clean.jsonl" *> "$log`_dump_clean.txt"
if ($LASTEXITCODE -ne 0) { Stop-All 'dump of the clean trigger topic failed' }

$runs = @()
foreach ($case in ($Cases | Where-Object { $_ -ne 'uc1dup' })) {
    $run = "p3-rec-$case-$Tag"; $runs += $run
    $container = "seismic-rec-$Tag-$case"
    $a = @('uc2_candidates', '--mode', 'live', '--triggers-topic', $triggers, '--catalog-topic', $catalog, '--run-id', $run,
           '--output-root', $out, '--work-root', '/spike/phase3', '--max-offsets-per-trigger', "$batchSize",
           '--stop-at-offset-sum', "$total", '--announce-trigger')
    $first = $a
    if ($case -eq 'fail') { $first = $a + @('--fail-after-publishes', '5') }
    $job = Start-Segment $case 1 $first
    $log1 = "$log`_$case`_seg1_out.txt"
    if ($case -eq 'fail') {
        Wait-Until { $job.HasExited } 400 "$case to fail"
        if ($job.ExitCode -eq 0) { Stop-All "$case`: the injected failure did not happen" }
    } else {
        Wait-Until { (Batches $log1) -ge 4 } 300 "$case`: four micro-batches"
        if ($case -eq 'graceful') {
            & docker exec $container touch /tmp/stop | Out-Null
            Say "$case`: stop file created"
        } elseif ($case -eq 'kill' -or $case -eq 'killearly') {
            $delay = if ($case -eq 'kill') { 1200 } else { 0 }
            $seen = (Matching $log1 '^TRIGGER_ACTIVE').Count
            Wait-Until { (Matching $log1 '^TRIGGER_ACTIVE').Count -gt $seen } 60 "$case`: the next micro-batch" 50
            Start-Sleep -Milliseconds $delay
            & docker kill $container | Out-Null
            Say "$case`: docker kill $delay ms after a micro-batch started"
        } else {
            if ($case -eq 'killfinal') { Wait-Until { (Consumed $log1) -ge ($total - $batchSize) } 400 "$case`: the last micro-batches" }
            $next = [int](((@(Matching $log1 '^BATCH ') | Select-Object -Last 1).Substring(6) | ConvertFrom-Json).batch) + 1
            $line = '^SINK deleted own staging .*/candidates_avro/{0}-b{1:d6}' -f $run, $next
            Wait-Until { (Matching $log1 $line).Count -ge 1 } 120 "$case`: batch $next to publish its candidates" 50
            & docker kill $container | Out-Null
            Say "$case`: docker kill after the candidates file of batch $next"
        }
        Wait-Until { $job.HasExited } 120 "$case segment 1 exit"
    }
    Say "$case segment 1 exit $($job.ExitCode)"
    Wait-Gone $container
    $null = Save-State 'uc2' $run $case
    $job = Start-Segment $case 2 $a
    Wait-Until { $job.HasExited } 600 "$case segment 2 to read both topics"
    Say "$case segment 2 exit $($job.ExitCode)"
    if ($job.ExitCode -ne 0) { Stop-All "$case segment 2 failed" }
    Wait-Gone $container
}

$dupArgs = @()
if ($Cases -contains 'uc1dup') {
    $case = 'uc1dup'; $run = "p3-rec-$case-$Tag"; $container = "seismic-rec-$Tag-$case"
    & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $dupTopic `
        --partitions 1 --replication-factor 1 --config retention.ms=-1 | Out-Null
    if ($LASTEXITCODE -ne 0) { Stop-All "could not create $dupTopic" }
    $messages = End-Offsets $wave
    $a = @('uc1_triggers', '--mode', 'live', '--topic', $wave, '--run-id', $run, '--output-root', $out, '--work-root', '/spike/phase3',
           '--replay-log', "/out/replay/p3_hour_$Source`_log.jsonl", '--triggers-topic', $dupTopic,
           '--max-offsets-per-trigger', '4000', '--stop-at-offset-sum', "$messages")
    $job = Start-Segment $case 1 $a
    $log1 = "$log`_$case`_seg1_out.txt"
    Wait-Until { (Batches $log1) -ge 3 } 300 "$case`: three micro-batches"
    $killed = $false
    for ($attempt = 1; $attempt -le 5 -and -not $killed; $attempt++) {
        $next = [int](((@(Matching $log1 '^BATCH ') | Select-Object -Last 1).Substring(6) | ConvertFrom-Json).batch) + 1
        # the last table of the batch is in place; the publish to Kafka and then the commit are still to come
        $tables = '^SINK deleted own staging .*/station_health_avro/{0}-b{1:d6}' -f $run, $next
        Wait-Until { (Matching $log1 $tables).Count -ge 1 } 120 "$case`: the tables of batch $next" 20
        & docker pause seismic-namenode-1 | Out-Null
        Start-Sleep -Seconds 8
        $published = (Matching $log1 ('^SINK \{{"batch": {0},' -f $next)).Count
        $committed = (Matching $log1 ('^BATCH \{{"batch": {0},' -f $next)).Count
        if ($published -eq 1 -and $committed -eq 0) {
            & docker kill $container | Out-Null
            $killed = $true
            Say "$case`: batch $next published and not committed; docker kill (attempt $attempt)"
        } else { Say "$case`: batch $next published=$published committed=$committed, trying a later batch" }
        & docker unpause seismic-namenode-1 | Out-Null
        if (-not $killed) { Wait-Until { (Matching $log1 ('^BATCH \{{"batch": {0},' -f $next)).Count -ge 1 } 90 "$case`: batch $next to finish" }
    }
    if (-not $killed) { Stop-All "$case`: no attempt caught a batch between publish and commit" }
    Wait-Until { $job.HasExited } 120 "$case segment 1 exit"
    Say "$case segment 1 exit $($job.ExitCode)"
    Wait-Gone $container
    Wait-Until { (& docker inspect -f '{{.State.Health.Status}}' seismic-namenode-1) -eq 'healthy' } 180 'the NameNode to be healthy again' 2000
    $open = Save-State 'uc1' $run $case
    if ($open -ne 1) { Stop-All "$case`: expected one planned, uncommitted batch, found $open" }
    $job = Start-Segment $case 2 $a
    Wait-Until { $job.HasExited } 600 "$case segment 2 to read the waveform topic"
    Say "$case segment 2 exit $($job.ExitCode)"
    if ($job.ExitCode -ne 0) { Stop-All "$case segment 2 failed" }
    Wait-Gone $container
    & "$PSScriptRoot\replay.ps1" feed_uc2 --topic $dupTopic --end-of-input *> "$log`_$case`_eoi.txt"
    if ($LASTEXITCODE -ne 0) { Stop-All 'end of input failed' }
    & "$PSScriptRoot\replay.ps1" dump_topic --topic $dupTopic --save "/out/p3/rec-$Tag/dup.jsonl" *> "$log`_dump_dup.txt"
    if ($LASTEXITCODE -ne 0) { Stop-All 'dump of the repeated trigger topic failed' }
    $env:SPARK_DRIVER_MEMORY = '768m'
    & "$PSScriptRoot\spark-submit.ps1" uc2_candidates --mode bounded --triggers-topic $dupTopic --catalog-topic $catalog --run-id $run `
        --output-root $out --work-root /spike/phase3 *> "$log`_$case`_uc2_out.txt"
    $rc = $LASTEXITCODE
    $env:SPARK_DRIVER_MEMORY = $null
    Say "$case UC2 over the repeated topic exit $rc"
    if ($rc -ne 0) { Stop-All 'UC2 over the repeated topic failed' }
    $runs += $run
    $dupArgs = @('--dup-run', $run, '--dup-triggers', "out\p3\rec-$Tag\dup.jsonl", '--uc1-export', "out\export\p3c-hour-$Source",
                 '--uc1-run', "p3-hour-live-$Source")
}

& "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p3d-$Tag"
if ($LASTEXITCODE -ne 0) { Stop-All 'export failed' }
$check = @('-B', 'scripts\check_uc2_recovery.py', '--export', "out\export\p3d-$Tag", '--runs') + $runs +
         @('--triggers', "out\p3\rec-$Tag\clean.jsonl", '--catalog', 'out\replay\p3_catalog_dryrun.jsonl', '--out', "$log`_check.json") + $dupArgs
& $py @check | Out-Null
$rc = $LASTEXITCODE
Say "interrupted runs hold exactly the rows of an uninterrupted run: exit $rc"
exit $rc
