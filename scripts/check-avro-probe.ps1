# Compares what Hive returns for the Avro probe tables (spike.candidates_avro, spike.predictions_avro) with the rows that
# src/jobs/phase1_avro_probe.py wrote. Exit code 0 only if every column of every row matches.
param([string]$RunId = 'p1-avro-probe', [string]$Dt = '2019-07-06')
$ErrorActionPreference = 'Continue'
$hive = Join-Path $PSScriptRoot 'hive.ps1'
& $hive -Query 'MSCK REPAIR TABLE spike.candidates_avro' | Out-Null
& $hive -Query 'MSCK REPAIR TABLE spike.predictions_avro' | Out-Null

function Norm([string]$cell) {
    # arrays and maps come back as JSON text; compare them independent of key order
    if ($cell -match '^[\[{]') {
        $o = $cell | ConvertFrom-Json
        if ($o -is [System.Management.Automation.PSCustomObject]) {
            return (($o.PSObject.Properties | Sort-Object Name | ForEach-Object { '{0}={1}' -f $_.Name, $_.Value }) -join ';')
        }
        return ($o -join ';')
    }
    return $cell
}

$checks = @(
    @{ Name = 'candidates_avro'
       Query = 'SELECT run_id, candidate_id, state, first_trigger_event_ms, stations, catalog_event_id, catalog_version, rule_version, dt FROM spike.candidates_avro WHERE dt = ''' + $Dt + ''' ORDER BY candidate_id'
       Expected = @(
         @($RunId,'c-0001','MATCHED','1562383193040','["CI.CLC..HHZ","CI.TOW2..HHZ","CI.SRT..HHZ","CI.JRC2..HHZ"]','38457511','2','v1',$Dt),
         @($RunId,'c-0002','PRELIMINARY','1562383200000','["CI.SLA..HHZ"]','NULL','NULL','v1',$Dt)) },
    @{ Name = 'predictions_avro'
       Query = 'SELECT run_id, entity_id, features, prediction, baseline, alerted, is_warmup, event_ms, third_chunk_arrival_wall_ms, ready_wall_ms, emitted_wall_ms, model_name, model_version, dt FROM spike.predictions_avro WHERE dt = ''' + $Dt + ''' ORDER BY entity_id'
       Expected = @(
         @($RunId,'35.5_-118.0','{"n_1d":3.0}','0.125','0.0625','NULL','false','1562382000000','NULL','NULL','1700000000400','forecast_m3_7d','v1',$Dt),
         @($RunId,'c-0001','{"log10_pd":-3.25,"tau_c":1.5,"mean_log_dist":1.75}','6.8','NULL','true','false','1562383193040','1700000000100','1700000000200','1700000000300','eew_magnitude','v1',$Dt)) }
)

$bad = 0
foreach ($c in $checks) {
    $out = @(& $hive -Query $c.Query)
    $rows = @($out | Select-Object -Skip 1)   # first line is the header
    Write-Host ("{0}: Hive returned {1} row(s), expected {2}" -f $c.Name, $rows.Count, $c.Expected.Count)
    if ($rows.Count -ne $c.Expected.Count) { $bad++; continue }
    for ($i = 0; $i -lt $rows.Count; $i++) {
        $got = $rows[$i] -split "`t"
        $exp = $c.Expected[$i]
        $diff = @()
        if ($got.Count -ne $exp.Count) { $diff += "column count $($got.Count) vs $($exp.Count)" }
        else { for ($k = 0; $k -lt $exp.Count; $k++) { if ((Norm $got[$k]) -ne (Norm $exp[$k])) { $diff += ("col {0}: got '{1}' expected '{2}'" -f $k, $got[$k], $exp[$k]) } } }
        if ($diff.Count -eq 0) { Write-Host ("  row {0}: all {1} columns match" -f ($i + 1), $exp.Count) }
        else { $bad++; Write-Host ("  row {0}: MISMATCH {1}" -f ($i + 1), ($diff -join ' | ')) }
    }
}
if ($bad -eq 0) { Write-Host 'AVRO PROBE: PASS'; exit 0 } else { Write-Host "AVRO PROBE: FAIL ($bad)"; exit 1 }
