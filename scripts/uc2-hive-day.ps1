# The full-day runs in Hive: creates the history side table (sql/uc2_transitions.sql), registers partitions, counts the
# rows per run (to be compared with the files) and shows two candidates: one revised by the catalog and one matched only
# after it was UNMATCHED. Starts the Hive services and leaves them running. Logs: out/logs/p3e_hive_*.
#   .\scripts\uc2-hive-day.ps1 -RevisedId <candidate_id> -LateId <candidate_id>
param([Parameter(Mandatory)][string]$RevisedId, [Parameter(Mandatory)][string]$LateId)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$log = 'out\logs\p3e_hive'
function Say([string]$m) { $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m; Write-Host $l; Add-Content "$log`_events.txt" $l -Encoding ascii }
function Query([string]$sql, [string]$file) {
    $rows = & "$PSScriptRoot\hive.ps1" -Query $sql
    if ($LASTEXITCODE -ne 0) { Say "query failed (exit $LASTEXITCODE): $sql"; New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null; exit 1 }
    @("hive> $sql") + $rows | Set-Content $file -Encoding ascii
    Say "ok: $sql"
}

Remove-Item "$log`_stats.stop" -ErrorAction SilentlyContinue
Start-Process powershell -ArgumentList '-NoProfile', '-File', 'scripts\sample-stats.ps1', '-Out', "$log`_stats.csv", '-Marker', "$log`_stats.stop" -WindowStyle Hidden | Out-Null
& "$PSScriptRoot\compose.ps1" up -d --wait metastore hiveserver2 *> "$log`_start.txt"
if ($LASTEXITCODE -ne 0) { Say 'Hive did not start'; exit 1 }
& "$PSScriptRoot\hive.ps1" -File sql\uc2_transitions.sql | Out-Null
if ($LASTEXITCODE -ne 0) { Say 'DDL failed'; exit 1 }
$tables = 'candidates_avro', 'candidate_transitions_avro', 'triggers_avro', 'station_health_avro'
foreach ($t in $tables) { Query "SET hive.msck.path.validation=skip; MSCK REPAIR TABLE $t" "$log`_msck_$t.txt" }
foreach ($t in $tables) { Query "SELECT run_id, count(*) AS n FROM $t GROUP BY run_id" "$log`_count_$t.tsv" }
$history = "SELECT run_id, state, from_unixtime(state_event_ms DIV 1000) AS state_time_utc, catalog_event_id, catalog_version " +
           "FROM candidate_transitions_avro WHERE rule_version='v1' AND dt='2019-07-06' AND run_id='p3-live-dev-a' AND candidate_id="
Query "$history'$RevisedId' ORDER BY state_time_utc, catalog_version" "$log`_revised.tsv"
Query "$history'$LateId' ORDER BY state_time_utc, catalog_version" "$log`_late.tsv"
Query "SELECT run_id, candidate_id, state, first_trigger_event_ms, stations, catalog_event_id, catalog_version FROM candidates_avro WHERE rule_version='v1' AND dt='2019-07-06' AND run_id='p3-live-dev-a' AND candidate_id='$LateId'" "$log`_contract_rows.tsv"
New-Item -ItemType File -Force "$log`_stats.stop" | Out-Null
& "$root\.venv\Scripts\python.exe" -B scripts\summarize-stats.py "$log`_stats.csv" | Set-Content "$log`_memory.txt" -Encoding ascii
Say (Get-Content "$log`_memory.txt" -TotalCount 1)
