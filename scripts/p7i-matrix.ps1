# Phase 7i (harness only): the cells of the late-data sensitivity matrix (dot-sourced by scripts/p7i.ps1; tests/test_p7i_harness.py runs it on simulated inputs).
#   j<jitter>l<lateness>   the producer's --jitter in seconds (max extra delay per chunk, uniform from 0) and UC1's allowed lateness L in seconds (--lateness-ms), whole seconds:
#                          j0l1 is the baseline (no jitter, the rule file's L of 1 s: no switch is passed for it), j0l5, j5l1, j5l5
function ConvertTo-CellSpec {
    param([Parameter(Mandatory)][string]$Text, [int]$Rep = 1)
    $m = [regex]::Match($Text.Trim(), '^j(\d{1,2})l(\d{1,2})$')
    if (-not $m.Success) { throw "unknown cell spec: $Text" }
    $j = [int]$m.Groups[1].Value; $l = [int]$m.Groups[2].Value
    if ($l -lt 1) { throw "lateness must be at least 1 s: $Text" }
    return [pscustomobject]@{ Name = "j${j}l${l}r$Rep"; Cell = "j${j}l${l}"; Jitter = $j; LatenessS = $l; LatenessMs = 1000 * $l; Rep = $Rep; Baseline = ($j -eq 0 -and $l -eq 1) }
}
function ConvertTo-CellSpecs {
    param([Parameter(Mandatory)][AllowEmptyCollection()][string[]]$Texts, [int]$Rep = 1)
    $specs = @($Texts | ForEach-Object { $_ -split ',' } | Where-Object { $_.Trim() } | ForEach-Object { ConvertTo-CellSpec -Text $_ -Rep $Rep })
    $names = @($specs | ForEach-Object { $_.Name })
    if (@($names | Select-Object -Unique).Count -ne $names.Count) { throw "a cell is listed twice: $($names -join ', ')" }
    return $specs
}
