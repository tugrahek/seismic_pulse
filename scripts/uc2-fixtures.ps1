# UC2 fixture cases through Kafka and Spark (bounded, many small micro-batches): the three course catalog fixtures, sent by
# the course catalog producer, and the lifecycle case. The tables must hold the rows of the core run on the same messages
# and the expected rows of each candidate. Topics p3.fix.*, output /spike/phase3/uc2-fix-<Tag>.
#   .\scripts\uc2-fixtures.ps1 -Tag a
# Needs kafka, namenode and datanode up. A repetition needs a new -Tag. Logs: out/logs/p3c_fix_<tag>_*.
param([Parameter(Mandatory)][string]$Tag)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\logs', 'out\p3' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$work = "out\p3\fix-$Tag"
$inWork = "/out/p3/fix-$Tag"
$out = "/spike/phase3/uc2-fix-$Tag"
$log = "out\logs\p3c_fix_$Tag"
function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Say "$what failed (exit $LASTEXITCODE)"; exit 1 } }

if (Test-Path -LiteralPath $work) { Say "$work exists: use a new -Tag"; exit 2 }
& $py -B src\replay\make_uc2_fixtures.py --out $work | Out-Null
Must 'fixtures'
$cases = 'revision-m29', 'revision-moves', 'duplicate', 'lifecycle'
foreach ($case in $cases) {
    $triggers = "p3.fix.$case-$Tag.triggers"; $catalog = "p3.fix.$case-$Tag.catalog"
    if ($case -eq 'lifecycle') {
        & "$PSScriptRoot\replay.ps1" feed_uc2 --topic $catalog --file "$inWork/$case/catalog.jsonl" *> "$log`_$case`_feed.txt"
        Must "$case catalog"
        $batch = '4'
    } else {
        $send = @('run_producer', 'catalog', $catalog, '--bootstrap', 'kafka:19092', '--assets', "$inWork/$case",
                  '--start', '2019-07-08T00:00:00Z', '--end', '2019-07-10T00:00:00Z', '--log', "$inWork/$case/producer_log.jsonl")
        & "$PSScriptRoot\replay.ps1" @send *> "$log`_$case`_feed.txt"
        Must "$case catalog"
        & "$PSScriptRoot\replay.ps1" @send --out "$inWork/$case/catalog.jsonl" *>> "$log`_$case`_feed.txt"
        Must "$case catalog dry run"
        $batch = '500'
    }
    & "$PSScriptRoot\replay.ps1" feed_uc2 --topic $triggers --file "$inWork/$case/triggers.jsonl" *>> "$log`_$case`_feed.txt"
    Must "$case triggers"
    & "$PSScriptRoot\spark-submit.ps1" uc2_candidates --mode bounded --triggers-topic $triggers --catalog-topic $catalog `
        --source-partitions 1 --run-id "p3-fix-$case-$Tag" --output-root $out --work-root /spike/phase3 `
        --max-offsets-per-trigger $batch *> "$log`_$case`_job.txt"
    Say "$case job exit $LASTEXITCODE"
    Must "$case job"
}
& "$PSScriptRoot\export-hdfs.ps1" -Path $out -Name "p3c-fix-$Tag"
Must 'export'
$failed = 0
foreach ($case in $cases) {
    & $py -B src\replay\check_uc2.py --export "out\export\p3c-fix-$Tag" --run "p3-fix-$case-$Tag" --catalog "$work\$case\catalog.jsonl" `
        --triggers "$work\$case\triggers.jsonl" --partitions 1 --expected "$work\$case\expected.json" --out "$log`_$case`_check.json" | Out-Null
    Say "$case rows equal the core and the expected rows: exit $LASTEXITCODE"
    if ($LASTEXITCODE -ne 0) { $failed = 1 }
}
exit $failed
