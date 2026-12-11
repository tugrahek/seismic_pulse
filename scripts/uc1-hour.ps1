# UC1 on the real Dev hour 2019-07-06 03:00-04:00 (scratch topic p2.hour.waveform.chunks, output /spike/phase2/hour):
#   bounded run (small micro-batches), live run (other micro-batches), and a bounded run that fails between two renames
#   into the tables and is resumed. Then: the three runs must hold the same rows, and the course scorer must not count
#   the live and bounded twins together. Every run id holds -Tag.
#   .\scripts\uc1-hour.ps1 -Tag a
param(
    [Parameter(Mandatory)][string]$Tag,
    [int]$FailAfterPublishes = 3
)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', 'out\replay' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$topic = 'p2.hour.waveform.chunks'
$messages = 61200
$bounded = "p2-uc1-bounded-$Tag"; $live = "p2-uc1-live-$Tag"; $crash = "p2-uc1-crash-$Tag"

function Say([string]$m) { Write-Host ('{0:HH:mm:ss} {1}' -f (Get-Date), $m) }
function Job([string]$log, [string]$mode, [string]$run, [string[]]$more) {
    $a = @('uc1_triggers', '--mode', $mode, '--topic', $topic, '--run-id', $run, '--output-root', '/spike/phase2/hour',
           '--replay-log', '/out/replay/p2_hour_log.jsonl') + $more
    & "$PSScriptRoot\spark-submit.ps1" @a *> "out\logs\$log"
    $script:rc = $LASTEXITCODE
    Say "$run ($mode) exit $script:rc"
}
function Must([string]$what) { if ($script:rc -ne 0) { Say "$what failed"; exit 1 } }

$topics = & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
if ($topics -notcontains $topic) {
    & "$PSScriptRoot\replay.ps1" run_producer waveform $topic --bootstrap kafka:19092 --stations dev `
        --start 2019-07-06T03:00:00Z --end 2019-07-06T04:00:00Z --speed max --data-dir /cache --log /out/replay/p2_hour_log.jsonl `
        *> 'out\logs\p2b_hour_replay.txt'
    $script:rc = $LASTEXITCODE; Say "replay exit $script:rc"; Must 'replay'
}
& "$PSScriptRoot\replay.ps1" verify_topic --topic $topic --compare /out/replay/waveform_dryrun.jsonl *> 'out\logs\p2b_hour_topic.txt'
$script:rc = $LASTEXITCODE; Say "topic equals the Phase 1 dry run: exit $script:rc"; Must 'topic check'

Job "p2b_$bounded.txt" 'bounded' $bounded @('--max-offsets-per-trigger', '7000'); Must $bounded
Job "p2b_$live.txt" 'live' $live @('--max-offsets-per-trigger', '20000', '--stop-at-offset-sum', "$messages"); Must $live

Job "p2b_$crash`_seg1.txt" 'bounded' $crash @('--max-offsets-per-trigger', '20000', '--fail-after-publishes', "$FailAfterPublishes")
if ($script:rc -eq 0) { Say 'the injected failure did not happen'; exit 1 }
$listing = "out\logs\p2b_$crash`_tables_after_failure.txt"
& "$PSScriptRoot\hdfs-client.ps1" -Command "hdfs dfs -ls -R /spike/phase2/hour/bounded | grep $crash; echo ---staging; hdfs dfs -ls -R /spike/phase2/staging | grep $crash" |
    Set-Content $listing -Encoding utf8
Job "p2b_$crash`_seg2.txt" 'bounded' $crash @('--max-offsets-per-trigger', '20000'); Must "$crash resume"

& "$PSScriptRoot\export-hdfs.ps1" -Path /spike/phase2/hour -Name "hour-$Tag"
$script:rc = $LASTEXITCODE; Must 'export'
$export = "out\export\hour-$Tag"
& $py -B src\replay\compare_uc1.py runs --export $export --a $bounded --b $live --out "out\logs\p2b_bounded_vs_live_$Tag.json" | Out-Null
$script:rc = $LASTEXITCODE; Say "bounded vs live: exit $script:rc"; $r1 = $script:rc
& $py -B src\replay\compare_uc1.py runs --export $export --a $bounded --b $crash --out "out\logs\p2b_bounded_vs_crash_$Tag.json" | Out-Null
$script:rc = $LASTEXITCODE; Say "bounded vs crash+resume: exit $script:rc"; $r2 = $script:rc
& $py -B src\replay\check_twins.py --export "$export\hour" --work "out\export\hour-$Tag-twins" --live $live --bounded $bounded `
    --start 2019-07-06T03:00:00Z --end 2019-07-06T04:00:00Z --out "out\logs\p2b_twins_$Tag.json" | Out-Null
$script:rc = $LASTEXITCODE; Say "scorer with both twins equals scorer with one: exit $script:rc"; $r3 = $script:rc
exit [int](($r1 + $r2 + $r3) -ne 0)
