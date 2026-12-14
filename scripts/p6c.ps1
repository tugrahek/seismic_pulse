# Phase 6c: training of the UC4 model eew_magnitude v1. Scratch only: /spike/phase6/p6c-<Tag>; nothing is written under /seismic or to the
# topics seis.*; /seismic and the topic list are read before and after the fit.
#   -Stage rows   the training rows from the course training windows (replay image, ObsPy: src/replay/uc4_training_rows.py, the UC1 hook,
#                 the UC2 core and the UC4 join of Phase 6a). No cluster is needed. Output out\p6c\rows-<Tag>\.
#   -Stage fit    the MLlib fit (src/jobs/uc4_train.py), run twice from the same rows (fit-1, fit-2; coefficients must be identical), with the
#                 memory of every container sampled. Needs the namenode, datanode and kafka up (the engine container depends on them).
#   -Stage eval   the host evaluation (scripts/p6c_evaluate.py): NumPy cross-check, 2018 metrics, the model file and the results JSON.
# Standby freezes the containers, so the script asks Windows to stay awake and stops on battery power.
#   .\scripts\p6c.ps1 -Tag a -Stage rows
param([Parameter(Mandatory)][string]$Tag, [Parameter(Mandatory)][ValidateSet('rows', 'fit', 'eval')][string]$Stage,
      [string]$Years = '2010-2018', [string]$DriverMemory = '1024m', [int]$TimeoutSec = 3600)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
$py = Join-Path $root '.venv\Scripts\python.exe'
New-Item -ItemType Directory -Force 'out\logs', 'out\p6c' | Out-Null
$log = "out\logs\p6c_$Tag`_$Stage"
$rowsDir = "out\p6c\rows-$Tag"
$spike = "/spike/phase6/p6c-$Tag"
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker ps --format '{{.Names}}' | Where-Object { $_ -like "seismic-uc4-p6c-$Tag-*" } | ForEach-Object { & docker kill $_ | Out-Null }
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
function Foreign([string]$when) {
    $names = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
    $lines = @("foreign containers running: $($names.Count)")
    if ($names.Count) { $lines += & docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' @names }
    $lines | Set-Content "$log`_foreign_$when.txt" -Encoding ascii
    Say ($lines -join '; ')
}
function Stage-Start {
    try {
        Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
        $script:kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
    } catch { $script:kept = $false }
    Add-Type -AssemblyName System.Windows.Forms
    $power = [string][System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
    $commit = (& git rev-parse --short HEAD).Trim()
    if (& git status --porcelain) { $commit = "$commit-dirty" }
    Say "keep-awake request accepted: $script:kept; power line: $power; stage $Stage tag $Tag commit $commit"
    if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }
    if (-not $script:kept) { Say 'keep-awake not accepted: stopped'; exit 3 }
    Foreign 'start'
}
function Wait-Awake($p, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date
    while (-not $p.HasExited) {
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds; $last = $now
        if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s while waiting for $what" } else { $awake += $step }
        if ($awake -gt $timeoutSec) { Stop-All "TIMEOUT waiting for $what" }
    }
    return $awake
}

if ($Stage -eq 'rows') {
    Stage-Start
    if (Test-Path -LiteralPath $rowsDir) { Stop-All "$rowsDir exists: use a new -Tag" }
    New-Item -ItemType Directory -Force $rowsDir | Out-Null
    $sw = [Diagnostics.Stopwatch]::StartNew()
    & "$PSScriptRoot\replay.ps1" uc4_training_rows --out "/out/p6c/rows-$Tag" --years $Years *> "$log`_console.txt"
    $rc = $LASTEXITCODE
    Say "uc4_training_rows exit $rc after $([int]$sw.Elapsed.TotalSeconds) s"
    if ($rc -ne 0) { Stop-All 'training rows failed (see the report in the rows directory)' }
    foreach ($f in 'rows.jsonl', 'unscored.jsonl', 'events.jsonl', 'report.json') {
        Say ("{0} {1} bytes sha256 {2}" -f $f, (Get-Item "$rowsDir\$f").Length, (Get-FileHash "$rowsDir\$f" -Algorithm SHA256).Hash)
    }
    Foreign 'end'
    exit 0
}

if ($Stage -eq 'fit') {
    Stage-Start
    foreach ($c in 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1') {
        if ((& docker inspect $c --format '{{.State.Running}}') -ne 'true') { Stop-All "$c is not running: start the cluster first" }
    }
    if (-not (Test-Path -LiteralPath "$rowsDir\rows.jsonl")) { Stop-All "$rowsDir\rows.jsonl is missing: run -Stage rows first" }
    & $hdfs -Script hdfs-exists.sh -Path $spike | Out-Null
    if ($LASTEXITCODE -eq 0) { Stop-All "$spike exists: use a new -Tag" }
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before'
    $seisBefore = @(& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seisBefore.Count)") + $seisBefore) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii
    Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
    Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '7200', '-IntervalSeconds', '1' -WindowStyle Hidden | Out-Null
    $since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
    $summary = @()
    foreach ($n in 1, 2) {
        $container = "seismic-uc4-p6c-$Tag-fit$n"
        $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $DriverMemory
        $p = Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\spark-submit.ps1', 'uc4_train', '--rows', "file:///out/p6c/rows-$Tag/rows.jsonl",
            '--run-id', "p6c-fit-$Tag-$n", '--output-root', "$spike/fit-$n" -PassThru -WindowStyle Hidden `
            -RedirectStandardOutput "$log`_fit$n`_out.txt" -RedirectStandardError "$log`_fit$n`_err.txt"
        $null = $p.Handle
        $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null
        Say "fit $n started ($container)"
        $sw = [Diagnostics.Stopwatch]::StartNew()
        $awake = Wait-Awake $p $TimeoutSec "fit $n"
        Say "fit $n exit $($p.ExitCode) after $([int]$sw.Elapsed.TotalSeconds) s ($([int]$awake) s awake)"
        if ($p.ExitCode -ne 0) { Stop-All "fit $n failed" }
        $summary += @{ fit = $n; container = $container; run_id = "p6c-fit-$Tag-$n"; seconds = [int]$sw.Elapsed.TotalSeconds; exit = $p.ExitCode }
    }
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    $until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
    $oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
    @("oom events: $($oom.Count)") | Set-Content "$log`_oom.txt" -Encoding ascii
    Say "oom events: $($oom.Count)"
    & $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
    Say (Get-Content "$log`_memory.txt" -TotalCount 1)
    & $hdfs -Script list-hdfs.sh -Path $spike -Out "$log`_output_listing.txt"
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_after.txt"; Must 'listing of /seismic after'
    $same = (Get-Content "$log`_seismic_before.txt" -Raw) -eq (Get-Content "$log`_seismic_after.txt" -Raw)
    $seisAfter = @(& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list | Where-Object { $_ -like 'seis.*' })
    Say "/seismic listing unchanged: $same; seis topics: $($seisAfter.Count) (before $($seisBefore.Count))"
    (@("seis topics: $($seisAfter.Count)") + $seisAfter) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
    @{ tag = $Tag; spike = $spike; fits = $summary; oom_events = $oom.Count; seismic_listing_unchanged = $same; seis_topics_before = $seisBefore.Count;
       seis_topics_after = $seisAfter.Count } | ConvertTo-Json -Depth 4 | Set-Content "$log`_summary.json" -Encoding ascii
    Foreign 'end'
    exit 0
}

if ($Stage -eq 'eval') {
    & $py -B scripts\p6c_evaluate.py --tag $Tag
    exit $LASTEXITCODE
}
