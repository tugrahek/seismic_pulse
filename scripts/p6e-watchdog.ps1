# Power watchdog of the latency windows (dot-sourced by p6e.ps1; tests/test_p6e_watchdog.py runs it on simulated inputs).
# A speed-1 window is only valid on mains power and without a suspension: the producers pace on the wall clock, so a sleep freezes the replay
# and the jobs read a burst afterwards. The verdict is a pure function of the time between two polls and the power line:
#   StepSeconds   the time since the previous poll of the waiting loop (one second in the loop: a larger step means the machine was suspended)
#   PowerLine     'Online', anything else (Offline, Unknown), or $null when the power line was not read at this poll (it is read every 30 s)
function Get-WatchdogVerdict {
    param([double]$StepSeconds, $PowerLine, [double]$MaxStepSeconds = 60)
    if ($StepSeconds -gt $MaxStepSeconds) {
        return [pscustomobject]@{ Abort = $true; Reason = "time gap of $([int]$StepSeconds) s between two polls of 1 s (suspension)" }
    }
    if ($null -ne $PowerLine -and $PowerLine -ne 'Online') {
        return [pscustomobject]@{ Abort = $true; Reason = "power line is $PowerLine (battery)" }
    }
    return [pscustomobject]@{ Abort = $false; Reason = '' }
}
function Get-PowerLine {
    Add-Type -AssemblyName System.Windows.Forms
    return [string][System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
}
