# Phase 7i, Experiment 4 (harness only): the cases of the fault-tolerance matrix and the small pure helpers that read a job's own log (dot-sourced by scripts/p7x4.ps1;
# tests/test_p7x4_harness.py runs them on simulated inputs).
#   <job><mode>[r<n>]   job: uc1 (the UC1 job with the UC4 flag) or uc4 (the UC2+UC4 job); mode:
#     kill9        docker kill (SIGKILL) a fixed time after a micro-batch started at or after the gate
#     grace        stop file at the gate (graceful stop between two micro-batches)
#     killfile     docker kill as soon as the file of a contract table of a batch that started after the gate is in place (uc1: triggers_avro, uc4: predictions_avro)
#     killcommit   docker kill as soon as the SINK line of a batch that started after the gate is printed (files and topic publish done, commit not yet)
#   r<n> is the repeat number (r2 = second run of the same case); no suffix = r1 is not part of the name.
# The gate is the wall time of the M7.1 origin (03:19:53 UTC) at the replay speed plus an offset: UC1 sees the burst at once, UC2+UC4 about 4 s later (the trigger topic).
function ConvertTo-CaseSpec {
    param([Parameter(Mandatory)][string]$Text)
    $m = [regex]::Match($Text.Trim(), '^(uc1|uc4)(kill9|grace|killfile|killcommit)(?:r([2-9]))?$')
    if (-not $m.Success) { throw "unknown case: $Text" }
    $target = $m.Groups[1].Value; $mode = $m.Groups[2].Value
    if ($target -eq 'uc4' -and $mode -eq 'killcommit') { throw "killcommit is a case of UC1 (the trigger-topic publish): $Text" }
    $rep = if ($m.Groups[3].Success) { [int]$m.Groups[3].Value } else { 1 }
    $offset = 0
    if ($target -eq 'uc4' -and ($mode -eq 'kill9' -or $mode -eq 'grace')) { $offset = 4000 }
    if ($target -eq 'uc1' -and $mode -eq 'grace') { $offset = 1000 }
    $table = ''
    if ($mode -eq 'killfile') { $table = if ($target -eq 'uc1') { 'triggers_avro' } else { 'predictions_avro' } }
    return [pscustomobject]@{ Name = "$target$mode$(if ($rep -gt 1) { "r$rep" })"; Case = "$target$mode"; Target = $target; Mode = $mode; Rep = $rep; GateOffsetMs = $offset; Table = $table
                             Job = $(if ($target -eq 'uc1') { 'uc1' } else { 'uc4' }) }
}
function ConvertTo-CaseSpecs {
    param([Parameter(Mandatory)][AllowEmptyCollection()][string[]]$Texts)
    $specs = @($Texts | ForEach-Object { $_ -split ',' } | Where-Object { $_.Trim() } | ForEach-Object { ConvertTo-CaseSpec -Text $_ })
    $names = @($specs | ForEach-Object { $_.Name })
    if (@($names | Select-Object -Unique).Count -ne $names.Count) { throw "a case is listed twice: $($names -join ', ')" }
    return $specs
}
# the wall-clock moment (epoch ms) of an event time at the replay speed: wall zero + (event - align) / speed
function Get-EventWallMs {
    param([Parameter(Mandatory)][long]$WallZeroMs, [Parameter(Mandatory)][long]$EventMs, [Parameter(Mandatory)][long]$AlignMs, [Parameter(Mandatory)][double]$Speed)
    return [long]($WallZeroMs + [math]::Round(($EventMs - $AlignMs) / $Speed))
}
# the argument of 'docker logs --since' for an epoch time in milliseconds: seconds with three decimals and a decimal point whatever the culture of the host
function Format-DockerSince {
    param([Parameter(Mandatory)][long]$Ms)
    return [string]::Format([Globalization.CultureInfo]::InvariantCulture, '{0:F3}', $Ms / 1000.0)
}
# The anchor of an interruption: the first line of the job's own log, in log order, that marks a micro-batch start at or after the gate. Two kinds of line count:
#   TRIGGER_ACTIVE t=<epoch ms>   the start of a micro-batch (printed on the rising edge of 'a batch is executing'; a job that is saturated, as UC1 is at speed 20, never falls
#                                 idle between two batches and prints none)
#   BATCH {...}                   the record of a finished micro-batch: its start (ts) plus its duration (ms) is its end, and the next batch starts then
# Older lines are ignored; $null when there is none yet. T is the epoch ms of the batch start (or of the end of the batch that has just finished).
function Find-Anchor {
    param([AllowEmptyCollection()][string[]]$Lines, [Parameter(Mandatory)][long]$GateMs)
    for ($i = 0; $i -lt $Lines.Count; $i++) {
        $m = [regex]::Match($Lines[$i], '^TRIGGER_ACTIVE t=(\d+)\s*$')
        if ($m.Success -and [long]$m.Groups[1].Value -ge $GateMs) { return [pscustomobject]@{ Index = $i; T = [long]$m.Groups[1].Value; Kind = 'trigger_active' } }
        if ($Lines[$i] -like 'BATCH {*') {
            try {
                $b = $Lines[$i].Substring(6) | ConvertFrom-Json
                $end = [DateTimeOffset]::Parse([string]$b.ts, [Globalization.CultureInfo]::InvariantCulture).ToUnixTimeMilliseconds() + [long]$b.ms
                if ($end -ge $GateMs) { return [pscustomobject]@{ Index = $i; T = $end; Kind = 'batch_end' } }
            } catch { }
        }
    }
    return $null
}
# the index of the first line after position $After that matches the pattern; -1 when there is none
function Find-LineAfter {
    param([AllowEmptyCollection()][string[]]$Lines, [Parameter(Mandatory)][int]$After, [Parameter(Mandatory)][string]$Pattern)
    for ($i = $After + 1; $i -lt $Lines.Count; $i++) { if ($Lines[$i] -match $Pattern) { return $i } }
    return -1
}
# a micro-batch was executing when the log ended: the last TRIGGER_ACTIVE line lies after the last BATCH record
function Test-BatchInFlight {
    param([AllowEmptyCollection()][string[]]$Lines)
    $b = -1; $a = -1
    for ($i = 0; $i -lt $Lines.Count; $i++) {
        if ($Lines[$i] -like 'BATCH {*') { $b = $i } elseif ($Lines[$i] -like 'TRIGGER_ACTIVE*') { $a = $i }
    }
    return ($a -gt $b)
}
# planned (offsets/) and committed (commits/) batches of a checkpoint from the output of 'hdfs dfs -ls <ckpt>/offsets' and '.../commits'; the number of open batches
function Get-OpenBatches {
    param([AllowEmptyCollection()][string[]]$OffsetsListing, [AllowEmptyCollection()][string[]]$CommitsListing)
    $planned = @($OffsetsListing | Where-Object { $_ -match '/offsets/\d+$' }).Count
    $committed = @($CommitsListing | Where-Object { $_ -match '/commits/\d+$' }).Count
    return [pscustomobject]@{ Planned = $planned; Committed = $committed; Open = $planned - $committed }
}
