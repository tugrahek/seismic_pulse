# Phase 1b recovery test of the live chunk-index job against its own scratch topic p1.live.<Name>.waveform.chunks.
#   .\scripts\recovery-test.ps1 -Name a -Speed 60 -Action none        live run, no interruption
#   .\scripts\recovery-test.ps1 -Name b -Speed 20 -Action graceful    stop between two micro-batches, resume from the checkpoint
#   .\scripts\recovery-test.ps1 -Name c -Speed 20 -Action kill        docker kill while a micro-batch runs, resume
# Starts the replay (producer container, paced by -Speed) and the live job (compose service spark), interrupts the job as
# asked, restarts it with the same --run-id, waits until the job has consumed the whole topic, stops it gracefully,
# then reads the output back through Hive and compares it with the producer dry run (src/replay/compare_index.py).
# Everything is logged to out/logs/live_<Name>_*. Exit code 0 only if the comparison passes.
param(
    [Parameter(Mandatory)][string]$Name,
    [int]$Speed = 20,
    [ValidateSet('none', 'graceful', 'kill')][string]$Action = 'none',
    [int]$ActAfterBatches = 3,
    [int]$KillDelayMs = 1200,
    [int]$ExpectedMessages = 61200,
    [switch]$NoReconcile   # negative control: resume without deleting uncommitted files (expects duplicates)
)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
$topic = "p1.live.$Name.waveform.chunks"
$runId = "p1-live-$Name"
$container = "seismic-live-$Name"
$log = "out\logs\live_$Name"
$ckpt = "/spike/phase1/checkpoints/chunk_index/$runId"
$sink = "/spike/phase1/live/chunk_index_runs_avro/run_id=$runId"
$py = Join-Path $root '.venv\Scripts\python.exe'
Get-ChildItem "$log*" -ErrorAction SilentlyContinue | Remove-Item -Force

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function ReadLines([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite')
    try { $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd() } finally { $fs.Dispose() }
    return @($t -split "`r?`n")
}
function BatchLines([string]$path) { @(ReadLines $path | Where-Object { $_ -like 'BATCH *' }) }
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $end = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $end) { if (& $cond) { return $true }; Start-Sleep -Milliseconds 200 }
    Say "TIMEOUT waiting for $what"; return $false
}
function Start-Job-Segment([int]$n) {
    $env:SPARK_RUN_NAME = $container
    $a = @('-NoProfile', '-File', 'scripts\spark-submit.ps1', 'phase1_chunk_index', '--mode', 'live', '--topic', $topic,
           '--run-id', $runId, '--replay-log', "/out/replay/live_$Name`_log.jsonl", '--announce-trigger')
    if (-not $NoReconcile -and $n -ge 2) { $a += '--reconcile-delete' }   # the job only lists them without it
    $p = Start-Process powershell -ArgumentList $a -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_seg$n`_out.txt" -RedirectStandardError "$log`_seg$n`_err.txt"
    $null = $p.Handle
    Say "segment $n started (pid $($p.Id))"
    return $p
}
function Container-Gone { -not (@(& docker ps -a --filter "name=^$container$" --format '{{.Names}}')) }
function Hdfs([string]$cmd) { & "$PSScriptRoot\hdfs-client.ps1" -Command "hdfs dfs $cmd" }   # client container, not the NameNode's

$t0 = (Get-Date).ToUniversalTime()
$stopMarker = "$log`_stats.stop"
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', $stopMarker `
    -WindowStyle Hidden | Out-Null

Say "topic=$topic run_id=$runId speed=$Speed action=$Action"
$replay = Start-Process powershell -PassThru -WindowStyle Hidden `
    -ArgumentList @('-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $topic, '--bootstrap', 'kafka:19092',
                    '--stations', 'dev', '--start', '2019-07-06T03:00:00Z', '--end', '2019-07-06T04:00:00Z',
                    '--speed', "$Speed", '--data-dir', '/cache', '--log', "/out/replay/live_$Name`_log.jsonl") `
    -RedirectStandardOutput "$log`_replay_out.txt" -RedirectStandardError "$log`_replay_err.txt"
$null = $replay.Handle   # without this, ExitCode stays empty for a process started with -PassThru
Say "replay started (pid $($replay.Id))"
Start-Sleep -Seconds 8   # the producer creates the topic at start; the job must find it

$seg = 1
$job = Start-Job-Segment $seg
$null = Wait-Until { (ReadLines "$log`_seg1_out.txt") -match '^QUERY_STARTED' } 240 'query start'

if ($Action -ne 'none') {
    $null = Wait-Until { (@(BatchLines "$log`_seg1_out.txt" | Where-Object { $_ -notmatch '"rows": 0,' })).Count -ge $ActAfterBatches } 300 "batch $ActAfterBatches"
    if ($Action -eq 'kill') {
        $seen = @(ReadLines "$log`_seg1_out.txt" | Where-Object { $_ -like 'TRIGGER_ACTIVE*' }).Count
        $null = Wait-Until { @(ReadLines "$log`_seg1_out.txt" | Where-Object { $_ -like 'TRIGGER_ACTIVE*' }).Count -gt $seen } 60 'next micro-batch start'
        Start-Sleep -Milliseconds $KillDelayMs
        $kt = Get-Date
        & docker kill $container | Out-Null
        Say "docker kill $container sent (SIGKILL), $KillDelayMs ms after a micro-batch started"
    } else {
        & docker exec $container touch /tmp/stop | Out-Null
        Say "stop file created in $container (graceful stop between micro-batches)"
    }
    $null = Wait-Until { $job.HasExited } 120 'segment 1 exit'
    Say "segment 1 exit code $($job.ExitCode)"
    $null = Wait-Until { Container-Gone } 60 'container removal'
    # state of the checkpoint and the sink at the moment of the interruption
    Hdfs "-ls $ckpt/offsets $ckpt/commits" | Out-File "$log`_hdfs_checkpoint_after_stop.txt" -Encoding ascii
    Hdfs "-ls -R $sink" | Out-File "$log`_hdfs_sink_after_stop.txt" -Encoding ascii
    Hdfs "-ls $sink/_spark_metadata" | Out-File "$log`_hdfs_sink_metadata_after_stop.txt" -Encoding ascii
    $seg = 2
    $job = Start-Job-Segment $seg
}

# wait for the replay to end and for the job to have consumed every message
$null = Wait-Until { $replay.HasExited } 900 'replay end'
Say "replay finished (exit $($replay.ExitCode))"
if ($replay.ExitCode -ne 0) {
    Say 'replay failed, see the _replay_err log'
    & docker exec $container touch /tmp/stop | Out-Null
    New-Item -ItemType File -Force $stopMarker | Out-Null
    exit 3
}
$out = "$log`_seg$seg`_out.txt"
$total = {
    $last = @(BatchLines $out) | Select-Object -Last 1
    if (-not $last) { return 0 }
    $j = $last.Substring(6) | ConvertFrom-Json
    if (-not $j.end) { return 0 }
    $o = $j.end | ConvertFrom-Json
    $sum = 0; foreach ($tp in $o.PSObject.Properties) { foreach ($pp in $tp.Value.PSObject.Properties) { $sum += [int64]$pp.Value } }
    return $sum
}
$null = Wait-Until { (& $total) -ge $ExpectedMessages } 300 "job to reach offset sum $ExpectedMessages"
Say "job consumed offset sum $(& $total)"
Start-Sleep -Seconds 12   # let the last micro-batch commit and a further (empty) one run
& docker exec $container touch /tmp/stop | Out-Null
$null = Wait-Until { $job.HasExited } 180 'final graceful stop'
Say "final segment exit code $($job.ExitCode)"
New-Item -ItemType File -Force $stopMarker | Out-Null

# out-of-memory events since the start of this test, container states
& docker events --since $t0.ToString('yyyy-MM-ddTHH:mm:ssZ') --until (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ') --filter event=oom 2>$null |
    Out-File "$log`_oom_events.txt" -Encoding ascii
Say ("oom events: {0}" -f @(ReadLines "$log`_oom_events.txt" | Where-Object { $_ }).Count)

# read the output back through Hive and compare with the dry run
$hive = Join-Path $PSScriptRoot 'hive.ps1'
# a run folder without data yet (e.g. a run that read nothing) would make MSCK fail on its path depth, so such paths are skipped
& $hive -Query 'SET hive.msck.path.validation=skip; MSCK REPAIR TABLE spike.chunk_index_runs_avro' | Out-Null
& $hive -Query "SELECT seed_id, start_event_ms, n_samples, kafka_partition, kafka_offset FROM spike.chunk_index_runs_avro WHERE run_id='$runId'" |
    Set-Content "$log`_rows.tsv" -Encoding ascii
& $py src\replay\compare_index.py --dry-run out\replay\waveform_dryrun.jsonl --rows "$log`_rows.tsv" --out "$log`_verdict.json" | Out-Null
$rc = $LASTEXITCODE
Hdfs "-ls -R $sink" | Out-File "$log`_hdfs_sink_final.txt" -Encoding ascii
Say "comparison exit code $rc (0 = no lost, no duplicate rows); verdict in $log`_verdict.json"
exit $rc
