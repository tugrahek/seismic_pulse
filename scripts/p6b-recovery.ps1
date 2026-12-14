# Interrupts the UC2+UC4 job (jobs/uc4_magnitude.py) and UC1 with the UC4 flag, resumes them with the same run id, and compares the
# tables with an uninterrupted run. Input: the closed trigger topic p6.<Source>.live.triggers and the waveform topic of p6b.ps1 -Tag <Source>
# and p3.catalog.feed, read only here. Output below /spike/phase6/rec-<Tag>; checkpoints below /spike/phase6.
#   .\scripts\p6b-recovery.ps1 -Tag a -Source a
# UC2+UC4 cases (live mode, micro-batches of 3,000 messages, resumed with the same run id):
#   graceful      stop file between two micro-batches
#   killearly     docker kill as soon as a micro-batch starts, before it has put any file in place
#   kill          docker kill 1.2 s into a micro-batch
#   killpublish   docker kill after a batch's candidates file is in place, before its predictions file
#   killfinal     the same in the last batches, where end_of_input releases the last rows
#   killpred      docker kill after the predictions_avro file of a batch is in place and before that batch commits; segment 2 must then take the
#                 replay-check path on predictions_avro (the line "SINK kept existing .../predictions_avro/..." names it: the writer prints it
#                 only after comparing the two files, map column included). Up to three attempts (killpred, killpred2, killpred3), each with
#                 a run id of its own; none that hits the window in three tries stops the script
#   fail          injected failure between two renames
#   kafka         the Kafka broker is restarted (docker restart) while the job reads; if the job fails it is resumed
#   uc1kill       UC1 (flag on) killed in a micro-batch and resumed; then the UC2+UC4 job runs bounded over the topic it wrote
# A repetition needs a new -Tag. Logs: out/logs/p6r_<Tag>_*. Runs record "<commit>-dirty" while the tree has uncommitted changes.
param([Parameter(Mandatory)][string]$Tag, [string]$Source = 'a',
      [string[]]$Cases = @('graceful', 'killearly', 'kill', 'killpublish', 'killfinal', 'fail', 'kafka', 'uc1kill'))
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$catalog = 'p3.catalog.feed'
$triggers = "p6.$Source.live.triggers"
$wave = "p6.$Source.waveform.chunks"
$dupTopic = "p6.$Tag.rec-uc1.triggers"
$out = "/spike/phase6/rec-$Tag"; $work = '/spike/phase6'
$log = "out\logs\p6r_$Tag"
$batchSize = 3000
$model = '/work/conf/models/eew_magnitude.p6b-placeholder.json'
$replayLog = "p6b_hour_$Source`_log.jsonl"
$refRun = "p6b-rec-ref-$Tag"
$export = "out\export\p6b-rec-$Tag"

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    foreach ($c in @(& docker ps --filter "name=seismic-rec6-$Tag-" --format '{{.Names}}')) { if ($c) { & docker kill $c | Out-Null } }
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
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
    $container = "seismic-rec6-$Tag-$case"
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
    $ckpt = "$work/checkpoints/$job/$run"
    $offsets = @(Hdfs "hdfs dfs -ls $ckpt/offsets" | Where-Object { $_ -match '/offsets/\d+$' }).Count
    $commits = @(Hdfs "hdfs dfs -ls $ckpt/commits" | Where-Object { $_ -match '/commits/\d+$' }).Count
    Say "$case after the interruption: planned batches=$offsets committed=$commits"
    Hdfs "hdfs dfs -ls -R $out | grep $run-b | sort -k8" | Set-Content "$log`_$case`_tables_after_stop.txt" -Encoding ascii
    Hdfs "hdfs dfs -ls -R $work/staging/$run" | Set-Content "$log`_$case`_staging_after_stop.txt" -Encoding ascii
    return $offsets - $commits
}
function Wrapper([string]$run, [string]$topic, [string[]]$more) {
    return @('uc4_magnitude', '--triggers-topic', $topic, '--catalog-topic', $catalog, '--model', $model, '--run-id', $run,
             '--output-root', $out, '--work-root', $work) + $more
}

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Add-Type -AssemblyName System.Windows.Forms
$power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
Say "keep-awake request accepted: $kept; power line: $power"
if ($power -ne 'Online' -or -not $kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
Hdfs "hdfs dfs -test -d $out"
if ($LASTEXITCODE -eq 0) { Say "$out exists: use a new -Tag"; exit 2 }
$total = (End-Offsets $triggers) + (End-Offsets $catalog)
$messages = End-Offsets $wave
Say "input: $triggers and $catalog, offset sum $total, micro-batches of $batchSize; waveform topic $messages messages"
Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
$seisBefore = @(& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list | Where-Object { $_ -like 'seis.*' }).Count
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '5400' `
    -WindowStyle Hidden | Out-Null
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'

# the uninterrupted reference, same mode and batch size
$a = Wrapper $refRun $triggers @('--mode', 'live', '--max-offsets-per-trigger', "$batchSize", '--stop-at-offset-sum', "$total")
$job = Start-Segment 'ref' 1 $a
Wait-Until { $job.HasExited } 900 'the reference run'
Say "reference run exit $($job.ExitCode)"
if ($job.ExitCode -ne 0) { Stop-All 'the reference run failed' }
Wait-Gone "seismic-rec6-$Tag-ref"

$runs = @()
$queue = [System.Collections.ArrayList]@($Cases | Where-Object { $_ -ne 'uc1kill' })
$predAttempts = 0
for ($qi = 0; $qi -lt $queue.Count; $qi++) {
    $case = $queue[$qi]
    $run = "p6b-rec-$case-$Tag"; $runs += $run
    $container = "seismic-rec6-$Tag-$case"
    $a = Wrapper $run $triggers @('--mode', 'live', '--max-offsets-per-trigger', "$batchSize", '--stop-at-offset-sum', "$total", '--announce-trigger')
    $first = $a
    if ($case -eq 'fail') { $first = $a + @('--fail-after-publishes', '5') }
    $job = Start-Segment $case 1 $first
    $log1 = "$log`_$case`_seg1_out.txt"
    $needSecond = $true
    if ($case -eq 'fail') {
        Wait-Until { $job.HasExited } 400 "$case to fail"
        if ($job.ExitCode -eq 0) { Stop-All "$case`: the injected failure did not happen" }
    } else {
        Wait-Until { (Batches $log1) -ge 4 } 300 "$case`: four micro-batches"
        if ($case -eq 'graceful') {
            & docker exec $container touch /tmp/stop | Out-Null
            Say "$case`: stop file created"
        } elseif ($case -eq 'kafka') {
            & docker restart seismic-kafka-1 | Out-Null
            Say "$case`: docker restart of the Kafka broker"
            Wait-Until { (& docker inspect -f '{{.State.Health.Status}}' seismic-kafka-1) -eq 'healthy' } 180 'Kafka to be healthy again' 2000
            Wait-Until { $job.HasExited -or (Consumed $log1) -ge $total } 400 "$case`: the job to fail or to finish after the restart" 1000
            $needSecond = $job.HasExited -and ($job.ExitCode -ne 0)
            Say "$case`: after the restart the job $(if ($job.HasExited) { "exited with $($job.ExitCode)" } else { 'kept running and read everything' }); consumed $(Consumed $log1) of $total"
        } elseif ($case -like 'killpred*') {
            # a predictions file of a batch that has not committed yet: the last committed batch n is read now, older log lines are ignored,
            # and only a line for a batch m > n that appears after this point counts
            $pattern = '^SINK deleted own staging .*/predictions_avro/{0}-b(\d+)\s*$' -f $run
            $lastCommitted = [int](((@(Matching $log1 '^BATCH ') | Select-Object -Last 1).Substring(6) | ConvertFrom-Json).batch)
            $before = @(Matching $log1 $pattern).Count
            $script:newer = @()
            Wait-Until {
                $script:newer = @(@(Matching $log1 $pattern) | Select-Object -Skip $before |
                    Where-Object { [int]($_ -replace '^.*-b0*(\d+)\s*$', '$1') -gt $lastCommitted })
                $script:newer.Count -ge 1
            } 300 "$case`: a batch after $lastCommitted to publish its predictions" 20
            & docker kill $container | Out-Null
            Say "$case`: last committed batch was $lastCommitted; docker kill after: $($script:newer[0])"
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
        Wait-Until { $job.HasExited } 300 "$case segment 1 exit"
    }
    Say "$case segment 1 exit $($job.ExitCode)"
    Wait-Gone $container
    $open = Save-State 'uc4' $run $case
    if ($needSecond -and $open -lt 0) { Stop-All "$case`: negative open batches" }
    if ($needSecond) {
        $job = Start-Segment $case 2 $a
        Wait-Until { $job.HasExited } 600 "$case segment 2 to read both topics"
        Say "$case segment 2 exit $($job.ExitCode)"
        if ($job.ExitCode -ne 0) { Stop-All "$case segment 2 failed" }
        Wait-Gone $container
    } else { Say "$case`: no second segment needed" }
    if ($case -like 'killpred*') {
        $kept = @(Matching "$log`_$case`_seg2_out.txt" '^SINK kept existing .*/predictions_avro/')
        $predAttempts++
        if ($kept.Count -ge 1) {
            Say "$case`: segment 2 took the replay-check path on predictions_avro ($($kept.Count) file(s), compared and equal): $($kept[0])"
        } elseif ($predAttempts -lt 3) {
            Say "$case`: segment 2 found no predictions file of the killed batch (attempt $predAttempts of 3), trying again"
            $null = $queue.Add("killpred$($predAttempts + 1)")
        } else {
            Stop-All "killpred: three attempts, none hit the window between the predictions file and the commit"
        }
    }
}

$ucCheck = @()
if ($Cases -contains 'uc1kill') {
    $case = 'uc1kill'; $run = "p6b-rec-$case-$Tag"; $container = "seismic-rec6-$Tag-$case"
    & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $dupTopic `
        --partitions 1 --replication-factor 1 --config retention.ms=-1 | Out-Null
    if ($LASTEXITCODE -ne 0) { Stop-All "could not create $dupTopic" }
    $a = @('uc1_triggers', '--mode', 'live', '--topic', $wave, '--run-id', $run, '--output-root', $out, '--work-root', $work,
           '--replay-log', "/out/replay/$replayLog", '--triggers-topic', $dupTopic, '--uc4-features', '--model', $model,
           '--max-offsets-per-trigger', '4000', '--stop-at-offset-sum', "$messages", '--live-trigger-seconds', '5', '--announce-trigger')
    $job = Start-Segment $case 1 $a
    $log1 = "$log`_$case`_seg1_out.txt"
    Wait-Until { (Batches $log1) -ge 3 } 300 "$case`: three micro-batches"
    $seen = (Matching $log1 '^TRIGGER_ACTIVE').Count
    Wait-Until { (Matching $log1 '^TRIGGER_ACTIVE').Count -gt $seen } 60 "$case`: the next micro-batch" 50
    Start-Sleep -Milliseconds 1200
    & docker kill $container | Out-Null
    Say "$case`: docker kill 1.2 s into a micro-batch"
    Wait-Until { $job.HasExited } 120 "$case segment 1 exit"
    Wait-Gone $container
    $null = Save-State 'uc1' $run $case
    $job = Start-Segment $case 2 $a
    Wait-Until { $job.HasExited } 600 "$case segment 2 to read the waveform topic"
    Say "$case segment 2 exit $($job.ExitCode)"
    if ($job.ExitCode -ne 0) { Stop-All "$case segment 2 failed" }
    Wait-Gone $container
    & "$PSScriptRoot\replay.ps1" feed_uc2 --topic $dupTopic --end-of-input *> "$log`_$case`_eoi.txt"
    if ($LASTEXITCODE -ne 0) { Stop-All 'end of input failed' }
    $env:SPARK_DRIVER_MEMORY = '768m'
    $wrapperArgs = Wrapper $run $dupTopic @('--mode', 'bounded')
    & "$PSScriptRoot\spark-submit.ps1" @wrapperArgs *> "$log`_$case`_uc4_out.txt"
    $rc = $LASTEXITCODE
    $env:SPARK_DRIVER_MEMORY = $null
    Say "$case UC2+UC4 over the topic UC1 wrote: exit $rc"
    if ($rc -ne 0) { Stop-All 'UC2+UC4 over the uc1kill topic failed' }
    $ucCheck = @($run)
}

New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
$seisAfter = @(& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list | Where-Object { $_ -like 'seis.*' }).Count
Say "seis topics before/after: $seisBefore/$seisAfter"
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
Say "oom events: $($oom.Count)"
& $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
& "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p6b-rec-$Tag"
if ($LASTEXITCODE -ne 0) { Stop-All 'export failed' }
$plain = @($runs | Where-Object { $_ -notlike '*uc1kill*' })
& $py -B scripts\check_p6b.py recovery --export $export --dir "rec-$Tag" --ref $refRun --runs @plain --out "$log`_check.json" | Out-Null
$r1 = $LASTEXITCODE
Say "interrupted runs hold exactly the rows of the uninterrupted run: exit $r1"
$r2 = 0
if ($ucCheck.Count) {
    & $py -B scripts\check_p6b.py recovery --export $export --dir "rec-$Tag" --ref $refRun --runs @ucCheck --ignore-wall `
        --uc1-ref-export out\export\p6b-a --uc1-ref-dir hour-a --uc1-ref-run p6b-live-$Source --out "$log`_check_uc1kill.json" | Out-Null
    $r2 = $LASTEXITCODE
    Say "UC1 killed and resumed (the wall clock columns left out): exit $r2"
}
exit [int](($r1 + $r2 + $oom.Count) -ne 0)
