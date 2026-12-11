# UC1 live job interrupted while the replay of the Dev hour is still arriving, then resumed with the same run id.
#   .\scripts\uc1-recovery.ps1 -Name graceful1 -Action graceful      stop between two micro-batches
#   .\scripts\uc1-recovery.ps1 -Name kill1     -Action kill          docker kill while a micro-batch runs
#   .\scripts\uc1-recovery.ps1 -Name killpub1  -Action kill-publish  docker kill right after a batch's first table file
#                                                                    was renamed into place
# Own scratch topic p2.hour.<Name>.chunks (a repetition needs a new name), output /spike/phase2/hour/live under run id
# p2-uc1-<Name>. The state at the moment of the interruption is saved; the comparison with a bounded run of the same hour
# is made afterwards (src/replay/compare_uc1.py). Everything is logged to out/logs/p2c_<Name>_*.
param(
    [Parameter(Mandatory)][string]$Name,
    [Parameter(Mandatory)][ValidateSet('graceful', 'kill', 'kill-publish')][string]$Action,
    [int]$Speed = 20,
    [int]$ActAfterBatches = 3,
    [int]$KillDelayMs = 1200
)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', 'out\replay' | Out-Null
$topic = "p2.hour.$Name.chunks"
$run = "p2-uc1-$Name"
$container = "seismic-uc1-$Name"
$log = "out\logs\p2c_$Name"
$messages = 61200

function Say([string]$m) { $l = '{0:HH:mm:ss.fff} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function ReadLines([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite')
    try { $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd() } finally { $fs.Dispose() }
    return @($t -split "`r?`n")
}
function Matching([string]$path, [string]$pattern) { @(ReadLines $path | Where-Object { $_ -match $pattern }) }
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $end = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $end) { if (& $cond) { return $true }; Start-Sleep -Milliseconds 100 }
    Say "TIMEOUT waiting for $what"; return $false
}
function Hdfs([string]$cmd) { & "$PSScriptRoot\hdfs-client.ps1" -Command $cmd }   # client container, not the NameNode's
function Stop-All([string]$why) {
    Say $why
    & docker kill $container 2>$null | Out-Null
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    exit 1
}
function Start-Segment([int]$n) {
    $env:SPARK_RUN_NAME = $container
    $a = @('-NoProfile', '-File', 'scripts\spark-submit.ps1', 'uc1_triggers', '--mode', 'live', '--topic', $topic, '--run-id', $run,
           '--output-root', '/spike/phase2/hour', '--replay-log', "/out/replay/p2_$Name`_log.jsonl",
           '--stop-at-offset-sum', "$messages", '--announce-trigger')
    $p = Start-Process powershell -ArgumentList $a -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_seg$n`_out.txt" -RedirectStandardError "$log`_seg$n`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null
    Say "segment $n started"
    return $p
}

$topics = & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
if ($topics -contains $topic) { Write-Host "$topic exists: use a new -Name"; exit 2 }
Get-ChildItem "$log`_*" -ErrorAction SilentlyContinue | Remove-Item -Force

$since = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop" `
    -WindowStyle Hidden | Out-Null
Say "topic=$topic run_id=$run speed=$Speed action=$Action"
$replay = Start-Process powershell -PassThru -WindowStyle Hidden `
    -ArgumentList @('-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $topic, '--bootstrap', 'kafka:19092',
                    '--stations', 'dev', '--start', '2019-07-06T03:00:00Z', '--end', '2019-07-06T04:00:00Z',
                    '--speed', "$Speed", '--data-dir', '/cache', '--log', "/out/replay/p2_$Name`_log.jsonl") `
    -RedirectStandardOutput "$log`_replay_out.txt" -RedirectStandardError "$log`_replay_err.txt"
$null = $replay.Handle
Start-Sleep -Seconds 8   # the producer creates the topic at start; the job must find it

$job = Start-Segment 1
$out1 = "$log`_seg1_out.txt"
$batches = '^SINK \{"batch": \d+, "rows": [1-9]'
if (-not (Wait-Until { (Matching $out1 $batches).Count -ge $ActAfterBatches } 300 "$ActAfterBatches batches")) { Stop-All 'no batches' }

if ($Action -eq 'graceful') {
    & docker exec $container touch /tmp/stop | Out-Null
    Say 'stop file created (graceful stop between micro-batches)'
} elseif ($Action -eq 'kill') {
    $seen = (Matching $out1 '^TRIGGER_ACTIVE').Count
    if (-not (Wait-Until { (Matching $out1 '^TRIGGER_ACTIVE').Count -gt $seen } 60 'next micro-batch')) { Stop-All 'no next batch' }
    Start-Sleep -Milliseconds $KillDelayMs
    & docker kill $container | Out-Null
    Say "docker kill sent, $KillDelayMs ms after a micro-batch started"
} else {
    $first = "^SINK deleted own staging .*/triggers_avro/$run-b0000(0[3-9]|[1-9]\d)"
    if (-not (Wait-Until { (Matching $out1 $first).Count -ge 1 } 120 'first publish of a batch')) { Stop-All 'no publish seen' }
    & docker kill $container | Out-Null
    Say "docker kill sent after: $(@(Matching $out1 $first)[0])"
}
if (-not (Wait-Until { $job.HasExited } 120 'segment 1 exit')) { Stop-All 'segment 1 did not end' }
Say "segment 1 exit code $($job.ExitCode)"
$null = Wait-Until { -not @(& docker ps -a --filter "name=^$container$" --format '{{.Names}}') } 60 'container removal'

# the state at the moment of the interruption: checkpoint, files of this run in the tables, staging
$ckpt = "/spike/phase2/checkpoints/uc1/$run"
$offsets = @(Hdfs "hdfs dfs -ls $ckpt/offsets" | Where-Object { $_ -match '/offsets/\d+$' }).Count
$commits = @(Hdfs "hdfs dfs -ls $ckpt/commits" | Where-Object { $_ -match '/commits/\d+$' }).Count
Say "checkpoint after the interruption: planned batches=$offsets committed batches=$commits"
Hdfs "hdfs dfs -ls -R /spike/phase2/hour/live | grep $run-b | sort -k8" | Set-Content "$log`_tables_after_stop.txt" -Encoding ascii
Hdfs "hdfs dfs -ls -R /spike/phase2/staging/$run" | Set-Content "$log`_staging_after_stop.txt" -Encoding ascii

$job = Start-Segment 2
if (-not (Wait-Until { $replay.HasExited } 900 'replay end')) { Stop-All 'replay did not end' }
Say "replay finished (exit $($replay.ExitCode))"
if (-not (Wait-Until { $job.HasExited } 400 'job to consume the whole topic')) { Stop-All 'segment 2 did not end' }
Say "segment 2 exit code $($job.ExitCode)"
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
& "$PSScriptRoot\replay.ps1" verify_topic --topic $topic --compare /out/replay/waveform_dryrun.jsonl *> "$log`_topic.txt"
Say "topic equals the dry run: exit $LASTEXITCODE"
$oom = @(& docker events --since $since --until (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ') --filter event=oom 2>$null | Where-Object { $_ })
Say "oom events: $($oom.Count)"
exit [int]($job.ExitCode -ne 0 -or $replay.ExitCode -ne 0)
