# The five course ordering fixtures through Kafka and the Spark UC1 job, for L = 1 s and 5 s (ten bounded runs with small
# micro-batches), compared with the expected results. Output goes to /spike/phase2/fix; every run id holds -Tag, so a
# repetition needs a new tag.
#   .\scripts\uc1-fixtures.ps1 -Tag a
param(
    [Parameter(Mandatory)][string]$Tag,
    [int]$MaxOffsets = 50
)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
New-Item -ItemType Directory -Force 'out\logs' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$cases = 'in_order', 'reversed', 'duplicated', 'jittered_5s', 'gapped_6s'

foreach ($case in $cases) {
    & "$PSScriptRoot\replay.ps1" feed_topic --topic "p2.fix.$case.chunks" --file "/assets/fixtures/ordering_$case.jsonl" --flush-after-ms 10000
    if ($LASTEXITCODE -ne 0) { Write-Host "feeding $case failed"; exit 1 }
}
foreach ($case in $cases) {
    foreach ($l in 1, 5) {
        $run = "p2-fix-$Tag-$case-L$l"
        & "$PSScriptRoot\spark-submit.ps1" uc1_triggers --mode bounded --topic "p2.fix.$case.chunks" --lateness-ms "$($l * 1000)" `
            --run-id $run --max-offsets-per-trigger $MaxOffsets --output-root /spike/phase2/fix *> "out\logs\p2b_$run.txt"
        Write-Host ('{0:HH:mm:ss} {1} exit {2}' -f (Get-Date), $run, $LASTEXITCODE)
        if ($LASTEXITCODE -ne 0) { exit 1 }
    }
}
& "$PSScriptRoot\export-hdfs.ps1" -Path /spike/phase2/fix -Name "fix-$Tag"
if ($LASTEXITCODE -ne 0) { exit 1 }
& $py -B src\replay\compare_uc1.py fixtures --export "out\export\fix-$Tag" --tag $Tag --out "out\logs\p2b_fixtures_$Tag.json" | Out-Null
$rc = $LASTEXITCODE
Write-Host "fixture comparison exit $rc; verdict in out\logs\p2b_fixtures_$Tag.json"
exit $rc
