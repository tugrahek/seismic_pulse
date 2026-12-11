# Creates the tables and views that are missing beside the course contract (sql/uc2_transitions.sql, sql/serving.sql) and
# registers the partitions of every partitioned table with MSCK REPAIR TABLE. Safe to repeat; run it after a job has
# written a new partition (a new day or rule version). HiveServer2 must be up. The contract tables themselves come from
# contract.hql, applied once per cluster.
#   .\scripts\hive-register.ps1
#   .\scripts\hive-register.ps1 -Tables spike.chunk_index_runs_avro
# Validation is Hive's default, so a folder that does not fit the partition columns stops the script. Only scratch tables
# (database spike), whose run folders may be empty, are repaired with validation switched off.
param([string[]]$Tables = @('triggers_avro', 'candidates_avro', 'station_health_avro', 'predictions_avro', 'region_profiles_pq',
        'candidate_transitions_avro', 'triggers_pq', 'candidates_pq', 'station_health_pq'))
$ErrorActionPreference = 'Continue'
$hive = Join-Path $PSScriptRoot 'hive.ps1'
# serving.sql drops and creates these tables again: only ever an external table, whose files stay
foreach ($table in 'triggers_pq', 'candidates_pq', 'station_health_pq') {
    $description = & $hive -Query "DESCRIBE FORMATTED $table"
    if ($LASTEXITCODE -eq 0 -and -not ($description -match 'EXTERNAL_TABLE')) {
        [Console]::Error.WriteLine("hive-register: $table exists and is not an external table: refusing to drop it"); exit 1
    }
}
foreach ($file in 'sql\uc2_transitions.sql', 'sql\serving.sql') {
    & $hive -File $file | Out-Null
    if ($LASTEXITCODE -ne 0) { [Console]::Error.WriteLine("hive-register: $file failed (is contract.hql applied?)"); exit 1 }
}
foreach ($table in $Tables) {
    $sql = "MSCK REPAIR TABLE $table"
    if ($table.StartsWith('spike.')) { $sql = "SET hive.msck.path.validation=skip; $sql" }
    & $hive -Query $sql | Out-Null
    if ($LASTEXITCODE -ne 0) { [Console]::Error.WriteLine("hive-register: failed: $sql"); exit 1 }
    Write-Output "registered $table"
}
