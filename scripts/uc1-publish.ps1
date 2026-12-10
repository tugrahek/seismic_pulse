# UC1 with and without publishing its triggers for UC2, on the Dev hour or the whole Dev day (existing p2.* input topic,
# read only). Four runs: bounded and live, each without and with --triggers-topic, everything below /spike/phase3. Then
# the tables are compared row by row (with, without, and the Phase 2 run) and the published topic is checked.
#   .\scripts\uc1-publish.ps1 -Data hour -Tag a
#   .\scripts\uc1-publish.ps1 -Data day -Tag a
# Needs kafka, namenode and datanode up. A repetition needs a new -Tag (topics, run ids and outputs are never reused).
# Logs: out/logs/p3b_<data>_<tag>_*.
param(
    [Parameter(Mandatory)][ValidateSet('hour', 'day')][string]$Data,
    [Parameter(Mandatory)][string]$Tag
)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', 'out\p3' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
if ($Data -eq 'hour') {
    $topic = 'p2.hour.waveform.chunks'; $messages = 61200; $replayLog = 'p2_hour_log.jsonl'; $dryRun = 'waveform_dryrun.jsonl'
    $refExport = 'out\export\hour-c'; $refRun = @{ bounded = 'p2-uc1-bounded-a'; live = 'p2-uc1-live-a' }
    # different micro-batches in the two modes
    $batch = @{ bounded = @('--max-offsets-per-trigger', '7000'); live = @('--max-offsets-per-trigger', '20000') }
} else {
    $topic = 'p2.dev.waveform.chunks'; $messages = 1468800; $replayLog = 'p2_dev_log.jsonl'; $dryRun = 'p2_dev_dryrun.jsonl'
    $refExport = 'out\export\dev-a'; $refRun = @{ bounded = 'p2-uc1-bounded-dev-a'; live = 'p2-uc1-live-dev-a' }
    $batch = @{ bounded = @(); live = @() }
}
$out = "/spike/phase3/uc1-$Data-$Tag"
$log = "out\logs\p3b_$Data`_$Tag"

function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii
}
function Stop-All([string]$why) { Say $why; New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null; exit 1 }

Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop" `
    -WindowStyle Hidden | Out-Null
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'   # event filters use the VM clock

& "$PSScriptRoot\replay.ps1" verify_topic --topic $topic --compare "/out/replay/$dryRun" *> "$log`_input_topic.txt"
if ($LASTEXITCODE -ne 0) { Stop-All "$topic does not equal its dry run" }
Say "$topic equals its dry run"

$existing = & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
$failed = 0
foreach ($mode in 'bounded', 'live') {
    $derived = "p3.3b.$Data.$mode-$Tag.triggers"
    if ($existing -contains $derived) { Stop-All "$derived exists: use a new -Tag" }
    & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $derived `
        --partitions 1 --replication-factor 1 --config retention.ms=-1 | Out-Null
    if ($LASTEXITCODE -ne 0) { Stop-All "could not create $derived" }
    foreach ($publish in 'off', 'on') {
        $run = "p3-uc1-$Data-$mode-$publish-$Tag"
        $a = @('uc1_triggers', '--mode', $mode, '--topic', $topic, '--run-id', $run, '--output-root', $out,
               '--work-root', '/spike/phase3', '--replay-log', "/out/replay/$replayLog") + $batch[$mode]
        if ($mode -eq 'live') { $a += @('--stop-at-offset-sum', "$messages") }
        if ($publish -eq 'on') { $a += @('--triggers-topic', $derived) }
        & "$PSScriptRoot\spark-submit.ps1" @a *> "$log`_$mode`_$publish.txt"
        $rc = $LASTEXITCODE
        Say "$run exit $rc"
        if ($rc -ne 0) { Stop-All "$run failed" }
    }
    & "$PSScriptRoot\replay.ps1" dump_topic --topic $derived --save "/out/p3/$derived.jsonl" *> "$log`_$mode`_dump.txt"
    if ($LASTEXITCODE -ne 0) { Stop-All "dump of $derived failed" }
}
& "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p3b-$Data-$Tag"
if ($LASTEXITCODE -ne 0) { Stop-All 'export failed' }
foreach ($mode in 'bounded', 'live') {
    & $py -B src\replay\check_publish.py --export "out\export\p3b-$Data-$Tag" --on "p3-uc1-$Data-$mode-on-$Tag" `
        --off "p3-uc1-$Data-$mode-off-$Tag" --dump "out\p3\p3.3b.$Data.$mode-$Tag.triggers.jsonl" `
        --reference-export $refExport --reference-run $refRun[$mode] --out "$log`_$mode`_check.json" | Out-Null
    Say "$mode tables and topic: exit $LASTEXITCODE"
    if ($LASTEXITCODE -ne 0) { $failed = 1 }
}
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
Say "oom events: $($oom.Count)"
exit $failed
