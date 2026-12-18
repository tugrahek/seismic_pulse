# Phase 7h (harness only): the run specs of the Experiment 5 matrix (dot-sourced by scripts/p7h.ps1; tests/test_p7h_harness.py runs it on simulated inputs).
#   UC1:  warm                       one unmeasured bounded run at 2 cores (cold caches, JVM and Kafka page cache), never compared
#         avro:<cores>:<rep>         the live query drained over the filled topic (Avro files, 1 s trigger), cores 1, 2 or 4, repeat 1-9
#         parquet:<cores>:<rep>      the bounded query (Parquet files, Trigger.AvailableNow); +chain adds the bounded UC2+UC4 job on its triggers
#   UC3:  live:<cores>:<rep>         the live backtest over the catalog feed (Avro), bounded:<cores>:<rep> the bounded backtest (Parquet)
function ConvertTo-RunSpec {
    param([Parameter(Mandatory)][string]$Text, [Parameter(Mandatory)][ValidateSet('uc1', 'uc3')][string]$Kind)
    $t = $Text.Trim()
    if ($Kind -eq 'uc1') {
        if ($t -eq 'warm') {
            return [pscustomobject]@{ Name = 'warm'; Format = 'parquet'; Mode = 'bounded'; Cores = 2; Rep = 0; Chain = $false; Warm = $true }
        }
        $m = [regex]::Match($t, '^(avro|parquet):([124]):([1-9])(\+chain)?$')
        if (-not $m.Success) { throw "unknown UC1 run spec: $Text" }
        $format = $m.Groups[1].Value
        $chain = $m.Groups[4].Success
        if ($chain -and $format -eq 'avro') { throw '+chain belongs to a parquet (bounded) run' }
        $mode = if ($format -eq 'avro') { 'live' } else { 'bounded' }
        return [pscustomobject]@{ Name = "$format$($m.Groups[2].Value)r$($m.Groups[3].Value)"; Format = $format; Mode = $mode; Cores = [int]$m.Groups[2].Value
                                  Rep = [int]$m.Groups[3].Value; Chain = $chain; Warm = $false }
    }
    $m = [regex]::Match($t, '^(live|bounded):([124]):([1-9])$')
    if (-not $m.Success) { throw "unknown UC3 run spec: $Text" }
    $mode = $m.Groups[1].Value
    return [pscustomobject]@{ Name = "uc3$mode$($m.Groups[2].Value)r$($m.Groups[3].Value)"; Format = $(if ($mode -eq 'live') { 'avro' } else { 'parquet' }); Mode = $mode
                              Cores = [int]$m.Groups[2].Value; Rep = [int]$m.Groups[3].Value; Chain = $false; Warm = $false }
}
# the specs of a list ('a,b' as one string is split: powershell -File passes a comma list as one argument); duplicate names are refused
function ConvertTo-RunSpecs {
    param([Parameter(Mandatory)][AllowEmptyCollection()][string[]]$Texts, [Parameter(Mandatory)][ValidateSet('uc1', 'uc3')][string]$Kind)
    $specs = @($Texts | ForEach-Object { $_ -split ',' } | Where-Object { $_.Trim() } | ForEach-Object { ConvertTo-RunSpec -Text $_ -Kind $Kind })
    $names = @($specs | ForEach-Object { $_.Name })
    if (@($names | Select-Object -Unique).Count -ne $names.Count) { throw "a run is listed twice: $($names -join ', ')" }
    return $specs
}
