# Reads the history side table of the hour runs through Hive with fetch-only queries (partition filter, no aggregation or
# ordering, so HiveServer2 starts no job) and compares the rows with the exported files. Starts the Hive services; they
# are left running. Logs: out/logs/p3c_hive_*.
#   .\scripts\uc2-hive.ps1 -Tag a
param([Parameter(Mandatory)][string]$Tag)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$py = Join-Path $root '.venv\Scripts\python.exe'
$log = 'out\logs\p3c_hive'
$table = 'spike.uc2_candidate_transitions_avro'
$select = "SELECT candidate_id, state, state_event_ms, catalog_event_id, catalog_version, run_id FROM $table " +
          "WHERE rule_version='v1' AND dt='2019-07-06'"
function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Query([string]$sql, [string]$file) {
    $rows = & "$PSScriptRoot\hive.ps1" -Query $sql
    if ($LASTEXITCODE -ne 0) { Say "query failed (exit $LASTEXITCODE): $sql"; exit 1 }
    $rows | Set-Content $file -Encoding ascii
}

& "$PSScriptRoot\compose.ps1" up -d --wait metastore hiveserver2 *> "$log`_start.txt"
if ($LASTEXITCODE -ne 0) { Say 'Hive did not start'; exit 1 }
(Get-Content sql\uc2_scratch.sql -Raw).Replace('<TAG>', $Tag) | Set-Content "$log`_ddl.sql" -Encoding ascii
& "$PSScriptRoot\hive.ps1" -File "$log`_ddl.sql" | Out-Null
if ($LASTEXITCODE -ne 0) { Say 'DDL failed'; exit 1 }
Query "SET hive.msck.path.validation=skip; MSCK REPAIR TABLE $table" "$log`_msck.txt"
Query "EXPLAIN $select" "$log`_plan.txt"
$jobs = @(Select-String -Path "$log`_plan.txt" -Pattern 'Tez|Map Reduce|Reducer')
Say "query plan: $(@(Select-String -Path "$log`_plan.txt" -Pattern 'Fetch Operator').Count) fetch operator(s), $($jobs.Count) job line(s)"
Query $select "$log`_rows.tsv"
$revised = (Get-Content "$log`_rows.tsv" | Where-Object { $_ -match "`tREVISED`t" } | Select-Object -First 1)
if ($revised) {
    $id = $revised.Split("`t")[0]
    Query "$select AND candidate_id='$id'" "$log`_history.tsv"
    Say "history of candidate $id`: $(@(Get-Content "$log`_history.tsv").Count - 1) rows"
}
& $py -B src\replay\check_uc2_hive.py --export "out\export\p3c-hour-$Tag" --tsv "$log`_rows.tsv" `
    --runs "p3-hour-live-$Tag" "p3-hour-bounded-$Tag" --out "$log`_check.json" | Out-Null
$rc = $LASTEXITCODE
Say "Hive rows equal the files: exit $rc"
& docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' | Set-Content "$log`_memory.txt" -Encoding ascii
exit [int]($rc -ne 0 -or $jobs.Count -ne 0)
