# Phase 5c: training of the UC3 model. Spark jobs over scratch topics p5.* and scratch folders under /spike/phase5c; nothing is written
# under /seismic or to the topics seis.*; /seismic is listed before and after every stage that runs a job.
#   -Stage time      the short timing measurement: a topic with the feed 2000-01-01..2001-07-01, one bounded run of the training-set job over
#                    the half year 2001-H1 (window trtime), and the extrapolation to the full run (scripts/p5c_extrapolate.py); nothing else
#   -Stage topic     the whole feed 2000-01-01..2020-01-15 (history producer, no heartbeats) into p5.catalog-<Tag>.feed, compared with a dry run
#   -Stage features  the training-set job over the whole feed for one parameter set (-Set lit = conf/uc3.v1.json, 5a = the Phase 5a values);
#                    resume a failed run with -Resume (same run id, same checkpoint)
#   -Stage train     the MLlib fit job for one set (reads the tables of -Stage features; the result line P5C_RESULT is in the log)
#   -Stage export    the training tables of one set from HDFS to out\export\ for the host checks
#   -Stage live      the 5b live job with the trained model over the window live14 (one live slot checked on the host)
# Needs kafka, namenode and datanode up. Standby freezes the containers, so the script asks Windows to stay awake and stops on battery power.
#   .\scripts\p5c.ps1 -Tag c1 -Stage time
# Logs: out/logs/p5c_<Tag>_<Stage>[_<Set>]_*. HDFS commands run in client containers (scripts/hdfs-client.ps1).
param([Parameter(Mandatory)][string]$Tag, [Parameter(Mandatory)][ValidateSet('time', 'topic', 'features', 'train', 'export', 'live')][string]$Stage,
      [ValidateSet('lit', '5a')][string]$Set = 'lit', [switch]$Resume, [string]$DriverMemory = '1024m', [int]$MaxOffsets = 20000,
      [string]$Model = 'forecast_m3_7d.v1', [int]$TimeoutSec = 9000)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
}
$py = "$root\.venv\Scripts\python.exe"
$suffix = if ($Stage -in 'features', 'train', 'export') { "_$($Set -replace '5a','5a')" } else { '' }
$log = "out\logs\p5c_$Tag`_$Stage$suffix"
New-Item -ItemType Directory -Force 'out\logs', 'out\replay' | Out-Null
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$nn = 'seismic-namenode-1'
$config = '/work/conf/uc3.v1.json'
$spike = '/spike/phase5c'
$kafkaTopics = '/opt/kafka/bin/kafka-topics.sh'
$full = "p5.catalog-$Tag.feed"; $timeTopic = "p5.rt-$Tag.catalog"
$timeRun = "p5c-time-$Tag"; $featRun = "p5c-feat-$Set-$Tag"; $fitRun = "p5c-fit-$Set-$Tag"; $liveRun = "p5c-live-$Tag"
$featOut = "$spike/$featRun"; $featWork = "$spike/work/$featRun"

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker ps --format '{{.Names}}' | Where-Object { $_ -like "seismic-p5c-*-$Tag*" } | ForEach-Object { & docker kill $_ | Out-Null }
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
function Topics { & docker exec seismic-kafka-1 $kafkaTopics --bootstrap-server kafka:19092 --list }
function End-Offset([string]$name) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $name)) { $sum += [long]($line.Split(':')[-1]) }
    return $sum
}
function Exists([string]$path) { & $hdfs -Script hdfs-exists.sh -Path $path | Out-Null; return ($LASTEXITCODE -eq 0) }
function Power { Add-Type -AssemblyName System.Windows.Forms; return [string][System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus }
function Foreign([string]$tag) {
    $names = @(& docker ps --format '{{.Names}}' | Where-Object { $_ -notmatch '^seismic-' })
    $lines = @("foreign containers running: $($names.Count)")
    if ($names.Count) { $lines += & docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' @names }
    $lines | Set-Content "$log`_foreign_$tag.txt" -Encoding ascii
    Say ($lines -join '; ')
}
function NameNode-Sample([string]$label) {
    "#### $label $((Get-Date).ToUniversalTime().ToString('HH:mm:ss'))Z" | Add-Content "$log`_namenode_jmx.txt" -Encoding ascii
    & docker exec $nn sh /tmp/namenode-mem.sh | Add-Content "$log`_namenode_jmx.txt" -Encoding ascii
}
function Wait-Process-Awake($p, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date; $sinceJmx = 0.0; $sincePower = 0.0
    while (-not $p.HasExited) {
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds; $last = $now
        if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s while waiting for $what" } else { $awake += $step; $sinceJmx += $step; $sincePower += $step }
        if ($sinceJmx -ge 30) { NameNode-Sample "waiting for $what"; $sinceJmx = 0.0 }
        if ($sincePower -ge 60) { $sincePower = 0.0; if ((Power) -ne 'Online') { Say "WARNING: power line is $(Power) while waiting for $what" } }
        if ($awake -gt $timeoutSec) { Stop-All "TIMEOUT waiting for $what" }
    }
    return $awake
}
function Spark-Job([string]$name, [string]$job, [string[]]$arguments, [int]$timeoutSec) {
    $container = "seismic-p5c-$name-$Tag"
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $DriverMemory
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1', $job) + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$name`_out.txt" -RedirectStandardError "$log`_$name`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null
    Say "$name started ($job)"
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $awake = Wait-Process-Awake $p $timeoutSec $name
    Say "$name exit $($p.ExitCode) after $([int]$sw.Elapsed.TotalSeconds) s ($([int]$awake) s awake)"
    if ($p.ExitCode -ne 0) { Stop-All "$name failed" }
    return $sw.Elapsed.TotalSeconds
}
function Set-Args { if ($Set -eq '5a') { return @('--override', 'max_mag_min_magnitude=1.5', '--override', 'pseudo_count=0.5') } else { return @() } }
function Stage-Start {
    try {
        Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
        $script:kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
    } catch { $script:kept = $false }
    $power = Power
    Say "keep-awake request accepted: $script:kept; power line: $power; stage $Stage set $Set tag $Tag"
    if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }
    Foreign 'start'
}
function Start-Samplers {
    & docker cp 'scripts\namenode-mem.sh' "$nn`:/tmp/namenode-mem.sh"
    & docker cp 'scripts\cgroup-memory.sh' "$nn`:/tmp/cgroup-memory.sh"
    & docker exec $nn sh -c 'rm -f /tmp/nn_cg.txt'
    & docker exec -d $nn sh -c 'sh /tmp/cgroup-memory.sh > /tmp/nn_cg.txt'
    Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
    Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '14400' -WindowStyle Hidden | Out-Null
    NameNode-Sample 'start'
    $script:since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
}
function Stop-Samplers {
    NameNode-Sample 'end'
    & docker exec $nn sh -c 'pkill -f cgroup-memory.sh; true'
    & docker cp "$nn`:/tmp/nn_cg.txt" "$log`_namenode_cgroup.txt"
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    $until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
    $oom = @(& docker events --since $script:since --until $until --filter event=oom 2>$null | Where-Object { $_ })
    @("oom events: $($oom.Count)") + (@($nn, 'seismic-kafka-1', 'seismic-datanode-1') | ForEach-Object { "$_ " + (& docker inspect $_ --format 'running={{.State.Running}} oom_killed={{.State.OOMKilled}} restarts={{.RestartCount}}') }) |
        Set-Content "$log`_oom.txt" -Encoding ascii
    Say "oom events: $($oom.Count)"
    & $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
    Say (Get-Content "$log`_memory.txt" -TotalCount 1)
}
function Seismic-Before { & $hdfs -Script list-seismic.sh -Out "$log`_seismic_before.txt"; Must 'listing of /seismic before' }
function Seismic-After {
    & $hdfs -Script list-seismic.sh -Out "$log`_seismic_after.txt"; Must 'listing of /seismic after'
    $same = (Get-Content "$log`_seismic_before.txt" -Raw) -eq (Get-Content "$log`_seismic_after.txt" -Raw)
    Say "/seismic listing unchanged: $same"
    $seis = @(Topics | Where-Object { $_ -like 'seis.*' })
    (@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
}
function Make-Topic([string]$topic, [string]$end, [string]$tag) {
    if ((Topics) -contains $topic) { Stop-All "$topic exists: use a new -Tag" }
    $dry = "out\replay\p5c_dryrun_$tag.jsonl"
    & $py -B src\replay\catalog_history.py --out $dry --log "out\replay\p5c_dryrun_$tag`_log.jsonl" --start 2000-01-01T00:00:00Z --end $end *> "$log`_dryrun.txt"
    Must 'history dry run'
    $sw = [Diagnostics.Stopwatch]::StartNew()
    & "$PSScriptRoot\replay.ps1" catalog_history --topic $topic --bootstrap kafka:19092 --start 2000-01-01T00:00:00Z --end $end --log /out/replay/p5c_history_log.jsonl *> "$log`_producer.txt"
    Must 'history producer'
    $n = End-Offset $topic
    Say "$topic holds $n messages (producer $([int]$sw.Elapsed.TotalSeconds) s)"
    & "$PSScriptRoot\replay.ps1" verify_topic --topic $topic --compare "/out/replay/p5c_dryrun_$tag.jsonl" *> "$log`_verify_topic.txt"
    Must "$topic equals the dry run of the history producer"
    Say "$topic equals the dry run of the history producer"
    return $n
}

# =============================================================== time
if ($Stage -eq 'time') {
    Stage-Start
    if (Exists $featOut) { Stop-All "$featOut exists: use a new -Tag" }
    $outRoot = "$spike/$timeRun"
    if (Exists $outRoot) { Stop-All "$outRoot exists: use a new -Tag" }
    Seismic-Before
    Start-Samplers
    $messages = Make-Topic $timeTopic '2001-07-01T00:00:00Z' 'time'
    $job = Spark-Job 'time' 'uc3_training_set' @('--mode', 'bounded', '--topic', $timeTopic, '--window', 'trtime', '--config', $config, '--run-id', $timeRun,
        '--output-root', $outRoot, '--work-root', "$spike/work/$timeRun", '--max-offsets-per-trigger', "$MaxOffsets") 1800
    @{ run_id = $timeRun; topic = $timeTopic; messages = $messages; spark_job_seconds = $job; max_offsets_per_trigger = $MaxOffsets; driver_memory = $DriverMemory } |
        ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    & $hdfs -Script list-hdfs.sh -Path $outRoot -Out "$log`_output_listing.txt"
    Foreign 'end'
    Seismic-After
    Stop-Samplers
    Say 'done (the extrapolation is scripts\p5c_extrapolate.py)'
    exit 0
}

# =============================================================== topic
if ($Stage -eq 'topic') {
    Stage-Start
    Seismic-Before
    $n = Make-Topic $full '2020-01-15T00:00:00Z' 'full'
    @{ topic = $full; messages = $n } | ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    Seismic-After
    Say 'done'
    exit 0
}

# =============================================================== features
if ($Stage -eq 'features') {
    Stage-Start
    if (-not ((Topics) -contains $full)) { Stop-All "$full does not exist: run -Stage topic first" }
    $total = End-Offset $full
    if ($Resume) { if (-not (Exists "$featWork/checkpoints")) { Stop-All "-Resume: no checkpoint of $featRun under $featWork" } }
    elseif (Exists $featOut) { Stop-All "$featOut exists: resume with -Resume or use a new -Tag" }
    Seismic-Before
    Start-Samplers
    $job = Spark-Job 'features' 'uc3_training_set' (@('--mode', 'bounded', '--topic', $full, '--window', 'trainset', '--config', $config, '--run-id', $featRun,
        '--output-root', $featOut, '--work-root', $featWork, '--max-offsets-per-trigger', "$MaxOffsets") + (Set-Args)) $TimeoutSec
    @{ run_id = $featRun; set = $Set; topic = $full; messages = $total; spark_job_seconds = $job; max_offsets_per_trigger = $MaxOffsets; driver_memory = $DriverMemory; resumed = [bool]$Resume } |
        ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    & $hdfs -Script list-hdfs.sh -Path $featOut -Out "$log`_output_listing.txt"
    Foreign 'end'
    Seismic-After
    Stop-Samplers
    Say 'done'
    exit 0
}

# =============================================================== train
if ($Stage -eq 'train') {
    Stage-Start
    if (-not (Exists "$featOut/bounded/uc3_train_features")) { Stop-All "no training rows of $featRun under $featOut" }
    Seismic-Before
    Start-Samplers
    $job = Spark-Job 'train' 'uc3_train' @('--features', "$featOut/bounded/uc3_train_features", '--labels', "$featOut/bounded/uc3_train_labels", '--run-id', $fitRun) $TimeoutSec
    @{ run_id = $fitRun; set = $Set; features_run = $featRun; spark_job_seconds = $job; driver_memory = $DriverMemory } | ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    Foreign 'end'
    Seismic-After
    Stop-Samplers
    Say 'done'
    exit 0
}

# =============================================================== export
if ($Stage -eq 'export') {
    Stage-Start
    & "$PSScriptRoot\export-hdfs.ps1" -Path "$featOut/bounded" -Name "p5c-$Set-$Tag"; Must 'export'
    Say "exported to out\export\p5c-$Set-$Tag"
    exit 0
}

# =============================================================== live
if ($Stage -eq 'live') {
    Stage-Start
    if (-not (Test-Path "conf\models\$Model.json")) { Stop-All "conf\models\$Model.json does not exist" }
    $total = End-Offset $full
    $liveOut = "$spike/live-$Tag"
    if (Exists $liveOut) { Stop-All "$liveOut exists: use a new -Tag" }
    Seismic-Before
    Start-Samplers
    $job = Spark-Job 'live' 'uc3_forecast' @('--mode', 'live', '--topic', $full, '--window', 'live14', '--config', $config, '--run-id', $liveRun, '--model', "/work/conf/models/$Model.json",
        '--output-root', $liveOut, '--work-root', "$spike/work/$liveRun", '--stop-at-offset-sum', "$total") 2400
    @{ run_id = $liveRun; model = $Model; topic = $full; messages = $total; spark_job_seconds = $job } | ConvertTo-Json | Set-Content "$log`_summary.json" -Encoding ascii
    & $hdfs -Script list-hdfs.sh -Path $liveOut -Out "$log`_output_listing.txt"
    Foreign 'end'
    Seismic-After
    Stop-Samplers
    & "$PSScriptRoot\export-hdfs.ps1" -Path "$liveOut/live" -Name "p5c-live-$Tag"; Must 'export'
    Say 'done'
    exit 0
}
