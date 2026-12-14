# Phase 6b on the whole Dev day 2019-07-06 through the live path: UC1 with the UC4 flag (publishing triggers, features and progress to
# p6.<Tag>.day.triggers) and the UC2+UC4 job (placeholder model), both live (processing-time trigger), reading the scratch topic
# p2.dev.waveform.chunks (1,468,800 messages) and p3.catalog.feed, which are only read. Output /spike/phase6/day-<Tag>, run id p6b-day-<Tag>.
# Then finalize_run, the listings of /seismic and the topics before and after, an export, and scripts/check_p6b_day.py: the membership of every
# candidate against the group UC2 itself builds, the features against the offline table of 6a, the UC1 and UC2 rows against the Phase 4 run
# p4-live-dev-a. /seismic and seis.* are not written. A repetition needs a new -Tag. Logs: out/logs/p6d_<Tag>_*.
#   .\scripts\p6b-day.ps1 -Tag a
param([Parameter(Mandatory)][string]$Tag, [string]$Uc2DriverMemory = '768m', [int]$Uc1LiveTriggerSeconds = 15)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$catalog = 'p3.catalog.feed'; $wave = 'p2.dev.waveform.chunks'
$out = "/spike/phase6/day-$Tag"; $work = '/spike/phase6'
$log = "out\logs\p6d_$Tag"
$messages = 1468800
$run = "p6b-day-$Tag"
$triggers = "p6.$Tag.day.triggers"
$replayLog = 'p2_dev_log.jsonl'
$model = '/work/conf/models/eew_magnitude.p6b-placeholder.json'
$uc1Name = "seismic-uc1-p6d-$Tag"; $uc4Name = "seismic-uc4-p6d-$Tag"
$export = "out\export\p6d-$Tag"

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
if ($power -ne 'Online' -or -not $kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
Foreign 'start'
$existing = Topics
if ($existing -contains $triggers) { Write-Host "$triggers exists: use a new -Tag"; exit 2 }
& "$PSScriptRoot\hdfs-client.ps1" -Script hdfs-exists.sh -Path $out | Out-Null
if ($LASTEXITCODE -eq 0) { Write-Host "$out exists: use a new -Tag"; exit 2 }
if ((End-Offsets $wave) -ne $messages) { Write-Host "$wave does not hold $messages messages"; exit 2 }
List '/seismic' "$log`_seismic_before.txt"
$seis = @($existing | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii
Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
& "$PSScriptRoot\replay.ps1" verify_topic --topic $wave --compare /out/replay/p2_dev_dryrun.jsonl *> "$log`_wave_topic.txt"
Must 'waveform topic check'
Say "$wave equals the producer dry run"
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '3600' `
    -WindowStyle Hidden | Out-Null

New-Topic $triggers
$uc1 = @('uc1_triggers', '--topic', $wave, '--output-root', $out, '--work-root', $work, '--replay-log', "/out/replay/$replayLog",
         '--uc4-features', '--model', $model, '--mode', 'live', '--run-id', $run, '--triggers-topic', $triggers,
         '--stop-at-offset-sum', "$messages", '--live-trigger-seconds', "$Uc1LiveTriggerSeconds")
$uc4 = @('uc4_magnitude', '--catalog-topic', $catalog, '--model', $model, '--output-root', $out, '--work-root', $work,
         '--mode', 'live', '--run-id', $run, '--triggers-topic', $triggers)
$job1 = Start-Job-Container $uc1Name '896m' $uc1 'live_uc1'
$job2 = Start-Job-Container $uc4Name $Uc2DriverMemory $uc4 'live_uc4'
Wait-Until { $job1.HasExited } 1800 'UC1 to consume the day'
Say "live UC1 exit $($job1.ExitCode)"
if ($job1.ExitCode -ne 0) { Stop-All 'live UC1 failed' }
& "$PSScriptRoot\replay.ps1" feed_uc2 --topic $triggers --end-of-input *> "$log`_eoi.txt"
Must 'end of input'
$target = (End-Offsets $triggers) + (End-Offsets $catalog)
Say "trigger topic closed ($(End-Offsets $triggers) messages); the UC2+UC4 job has to reach offset sum $target"
Wait-Until { $job2.HasExited -or (Consumed "$log`_live_uc4_out.txt") -ge $target } 1200 'the UC2+UC4 job to read both topics'
& docker exec $uc4Name touch /tmp/stop | Out-Null
Wait-Until { $job2.HasExited } 180 'UC2+UC4 stop'
Say "live UC2+UC4 exit $($job2.ExitCode), consumed $(Consumed "$log`_live_uc4_out.txt") of $target"
if ($job2.ExitCode -ne 0) { Stop-All 'live UC2+UC4 failed' }
Foreign 'after_live'
if ((Spark "finalize_$run" @('finalize_run', '--run-id', $run, '--output-root', $out, '--work-root', $work)) -ne 0) { Stop-All 'finalize failed' }
List '/seismic' "$log`_seismic_after.txt"
$seis = @(Topics | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
& "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p6d-$Tag"
Must 'export'
& $py -B scripts\check_p6b_day.py --export $export --dir "day-$Tag" --run $run --out "$log`_check.json" | Out-Null
$r1 = $LASTEXITCODE; Say "membership, features, predictions and the UC1/UC2 rows against Phase 4 and the offline table: exit $r1"
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ })
Say "oom events: $($oom.Count)"
& $py -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
Say "power line at the end: $([System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus)"
exit [int](($r1 + $oom.Count) -ne 0)
