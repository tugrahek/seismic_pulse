# Phase 4f, Spark part: UC1 with rules.v2.json (trigger-on threshold 3.5 instead of 4.0) on the Dev hour 2019-07-06 03:00-04:00, read from the
# earliest offset of the source topic of Phase 4d (p3.p4d.<SourceTag>.waveform.chunks), live mode, new run id, new checkpoint, output
# /spike/phase4/hour-f-<Tag>. No trigger topic, no UC2. The v1 rows of Phase 4d and /seismic are only listed (before and after, from a
# client container), and the NameNode is sampled the whole time (cgroup at 5 Hz inside it, JMX every 30 s) next to the stack-wide sampler.
# Needs kafka, namenode and datanode up (no Hive services: the stack would not fit the memory budget). A repetition needs a new -Tag.
#   .\scripts\p4-v2.ps1 -Tag a
# Standby freezes the containers, so the script asks Windows to stay awake and stops on battery power; its timeouts count awake time only.
# Logs: out/logs/p4f_<Tag>_*.
param([Parameter(Mandatory)][string]$Tag, [string]$SourceTag = 'a', [int]$LiveTriggerSeconds = 15)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs' | Out-Null
$log = "out\logs\p4f_$Tag"
$nn = 'seismic-namenode-1'
$source = "p3.p4d.$SourceTag.waveform.chunks"
$run = "p4f-v2-live-$Tag"
$out = "/spike/phase4/hour-f-$Tag"; $work = '/spike/phase4'
$name = "seismic-uc1-p4f-$Tag"
$messages = 61200
$rules1 = 'conf\rules.v1.json'; $rules2 = 'conf\rules.v2.json'

function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Stop-All([string]$why) {
    Say $why
    & docker kill $name 2>$null | Out-Null
    New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
    exit 1
}
function List([string]$path, [string]$file) { & (Join-Path $PSScriptRoot 'hdfs-client.ps1') -Script list-hdfs.sh -Path $path -Out $file }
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

try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
Add-Type -AssemblyName System.Windows.Forms
$power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
Say "keep-awake request accepted: $kept; power line: $power"
if ($power -ne 'Online') { Say 'on battery: stopped'; exit 3 }
Foreign 'start'

$hash1 = (Get-FileHash $rules1 -Algorithm SHA256).Hash
Say "rules.v1.json sha256 before: $hash1"
$sum = 0
foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $source)) { $sum += [long]($line.Split(':')[-1]) }
if ($sum -ne $messages) { Say "$source holds $sum messages, expected $messages"; exit 2 }
Say "$source holds $sum messages"
& "$PSScriptRoot\hdfs-client.ps1" -Script hdfs-exists.sh -Path $out | Out-Null
if ($LASTEXITCODE -eq 0) { Write-Host "$out exists: use a new -Tag"; exit 2 }
& "$PSScriptRoot\hdfs-client.ps1" -Script hdfs-exists.sh -Path "$work/checkpoints/uc1/$run" | Out-Null
if ($LASTEXITCODE -eq 0) { Write-Host "checkpoint of $run exists: use a new -Tag"; exit 2 }
List '/seismic' "$log`_seismic_before.txt"
List $work "$log`_phase4_before.txt"
$seis = @(& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_before.txt" -Encoding ascii

& docker cp 'scripts\namenode-mem.sh' "$nn`:/tmp/namenode-mem.sh"
& docker cp 'scripts\cgroup-memory.sh' "$nn`:/tmp/cgroup-memory.sh"
& docker exec $nn sh -c 'rm -f /tmp/nn_cg.txt'
& docker exec -d $nn sh -c 'sh /tmp/cgroup-memory.sh > /tmp/nn_cg.txt'
Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop", '-MaxSeconds', '3600' `
    -WindowStyle Hidden | Out-Null
NameNode-Sample 'start'

$env:SPARK_RUN_NAME = $name
$p = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_uc1_out.txt" -RedirectStandardError "$log`_uc1_err.txt" `
    -ArgumentList @('-NoProfile', '-File', 'scripts\spark-submit.ps1', 'uc1_triggers', '--topic', $source, '--output-root', $out, '--work-root', $work,
    '--replay-log', "/out/replay/p4d_hour_$SourceTag`_log.jsonl", '--mode', 'live', '--run-id', $run, '--config', '/work/conf/rules.v2.json',
    '--stop-at-offset-sum', "$messages", '--live-trigger-seconds', "$LiveTriggerSeconds")
$env:SPARK_RUN_NAME = $null
$null = $p.Handle
Say "UC1 $run started (rules.v2.json, from the earliest offset of $source)"

$awake = 0.0; $last = Get-Date; $nextSample = 30.0
while (-not $p.HasExited) {
    Start-Sleep -Milliseconds 500
    $now = Get-Date; $step = ($now - $last).TotalSeconds; $last = $now
    if ($step -gt 30) { Say "the machine was suspended for about $([int]$step) s" } else { $awake += $step }
    if ($awake -ge $nextSample) { NameNode-Sample "t+$([int]$awake)s"; $nextSample += 30 }
    if ($awake -gt 900) { Stop-All 'TIMEOUT waiting for UC1' }
}
Say "UC1 exit $($p.ExitCode) after $([int]$awake) s awake"
NameNode-Sample 'end'
& docker exec $nn sh -c 'pkill -f cgroup-memory.sh; true'
& docker cp "$nn`:/tmp/nn_cg.txt" "$log`_namenode_cgroup.txt"
& docker exec $nn cat /sys/fs/cgroup/memory.events | Set-Content "$log`_namenode_memory_events.txt" -Encoding ascii
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
Foreign 'end'
if ($p.ExitCode -ne 0) { Say 'UC1 failed'; exit 1 }

List $work "$log`_phase4_after.txt"
List '/seismic' "$log`_seismic_after.txt"
List "$out/live/triggers_avro" "$log`_v2_triggers_files.txt"
$seis = @(& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list | Where-Object { $_ -like 'seis.*' })
(@("seis topics: $($seis.Count)") + $seis) | Set-Content "$log`_seis_topics_after.txt" -Encoding ascii
$hash1b = (Get-FileHash $rules1 -Algorithm SHA256).Hash
Say "rules.v1.json sha256 after: $hash1b (same: $($hash1 -eq $hash1b))"
& "$root\.venv\Scripts\python.exe" -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
Say 'done'
