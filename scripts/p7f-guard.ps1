# Harness helpers of scripts/p7f.ps1 (dot-sourced; tests/test_p7f_harness.py runs them on simulated inputs). No job or default of the pipeline depends on them.
#   Get-SamplerSeconds   how long the container sampler and the VM sampler may run: the length of the stage plus a margin of 10 minutes. Until 7f the samplers
#                        stopped after a fixed 3,600 s, which started 5 minutes before the replay and so left the last 5 minutes of an hour run unsampled.
#   Get-Uc1GuardVerdict  the memory guard of the UC1 container: abort the session when 'docker stats' reports more than the limit (1,900 MiB of the 2,048 MiB
#                        container limit; the 7f runs peaked at 1,603 and 1,826 MiB).
function Get-SamplerSeconds {
    param([Parameter(Mandatory)][string]$Kind, [int]$Minutes = 30, [int]$LeadSeconds = 300, [int]$MarginSeconds = 600)
    # the length of a stage is the sum of the time-outs of its waits (the longest it can take before the session aborts itself)
    $length = switch ($Kind) {
        'gate'  { $LeadSeconds + $Minutes * 60 + 900 + 600 + 400 + 600 + 240 }
        'day1'  { 2700 + 900 + 400 + 900 + 240 }
        'day2'  { 1800 + 1800 + 2 * 900 }
        'uc3'   { 3600 + 900 + 3600 }
        'serve' { 3600 }
        default { throw "unknown kind $Kind" }
    }
    return [int]($length + $MarginSeconds)
}
function ConvertTo-Mib {
    param([Parameter(Mandatory)][string]$Text)
    $m = [regex]::Match($Text.Trim(), '^([0-9]+(?:\.[0-9]+)?)\s*(GiB|MiB|KiB|B)$')
    if (-not $m.Success) { throw "unknown memory text: $Text" }
    $v = [double]::Parse($m.Groups[1].Value, [Globalization.CultureInfo]::InvariantCulture)
    $factor = switch ($m.Groups[2].Value) { 'GiB' { 1024.0 } 'MiB' { 1.0 } 'KiB' { 1 / 1024.0 } 'B' { 1 / 1048576.0 } }
    return [math]::Round($v * $factor, 1)
}
# $UsageText is the MemUsage column of 'docker stats --no-stream' ('1.563GiB / 2GiB') or '' when the container is not running (no verdict)
function Get-Uc1GuardVerdict {
    param([string]$UsageText, [double]$LimitMiB = 1900)
    if (-not $UsageText) { return [pscustomobject]@{ Abort = $false; Mib = $null; Reason = '' } }
    $mib = ConvertTo-Mib ($UsageText.Split('/')[0])
    if ($mib -gt $LimitMiB) {
        return [pscustomobject]@{ Abort = $true; Mib = $mib; Reason = "UC1 memory guard: the UC1 container uses $mib MiB, more than $([int]$LimitMiB) MiB" }
    }
    return [pscustomobject]@{ Abort = $false; Mib = $mib; Reason = '' }
}
# Reads what was appended to a job log since $Position and looks for a Java memory error; returns the new position (with an overlap of 32 bytes, so that a phrase
# cut by two reads is found). Only the new bytes are read: a day-long UC1 log is hundreds of MB.
function Read-OomScan {
    param([Parameter(Mandatory)][string]$Path, [long]$Position = 0)
    if (-not (Test-Path -LiteralPath $Path)) { return [pscustomobject]@{ Found = $false; Position = $Position } }
    $fs = [IO.File]::Open($Path, 'Open', 'Read', 'ReadWrite')
    try {
        $length = $fs.Length
        if ($length -le $Position) { return [pscustomobject]@{ Found = $false; Position = $Position } }
        $null = $fs.Seek($Position, 'Begin')
        $buf = New-Object byte[] ([int]($length - $Position))
        $n = $fs.Read($buf, 0, $buf.Length)
    } finally { $fs.Dispose() }
    $text = [Text.Encoding]::ASCII.GetString($buf, 0, $n)
    $next = [math]::Max($Position, $Position + $n - 32)
    return [pscustomobject]@{ Found = ($text.Contains('OutOfMemoryError') -or $text.Contains('GC overhead')); Position = $next }
}
# Phase 7h (harness only): the memory guard of any Spark container (the UC3 container beside the UC1 container) and the host CPU line of the session log.
#   Get-ContainerGuardVerdict  the verdict of Get-Uc1GuardVerdict for a container with another name in the reason; Get-Uc3GuardVerdict is the UC3 container (1,900 MiB of
#                              its 2,048 MiB; the UC3 backtests of 7g peaked at 1,842 MiB, which no guard watched)
#   Get-ProcessCpuTop          the top processes of the CPU time between two snapshots (name -> CPU seconds of the processes of that name)
#   Format-HostCpuLine         the line that goes into the session log: the total of the host and its top processes
#   Get-ProcessCpuSnapshot, Get-HostCpuTotal   the two readings of the Windows host (a snapshot of the CPU seconds per process name, the total busy percent)
function Get-ContainerGuardVerdict {
    param([string]$UsageText, [string]$Name = 'UC1', [double]$LimitMiB = 1900)
    if (-not $UsageText) { return [pscustomobject]@{ Abort = $false; Mib = $null; Reason = '' } }
    $mib = ConvertTo-Mib ($UsageText.Split('/')[0])
    if ($mib -gt $LimitMiB) {
        return [pscustomobject]@{ Abort = $true; Mib = $mib; Reason = "$Name memory guard: the $Name container uses $mib MiB, more than $([int]$LimitMiB) MiB" }
    }
    return [pscustomobject]@{ Abort = $false; Mib = $mib; Reason = '' }
}
# 8d3: the free space of C: (the guard is off when MinGB is 0; the 8 GB of the start of a session stay as they were)
function Get-CFreeVerdict {
    param([double]$FreeGB, [double]$MinGB = 0)
    if ($MinGB -gt 0 -and $FreeGB -lt $MinGB) {
        return [pscustomobject]@{ Abort = $true; FreeGB = $FreeGB; Reason = "C: free space guard: $([math]::Round($FreeGB, 2)) GB free on C:, less than $MinGB GB" }
    }
    return [pscustomobject]@{ Abort = $false; FreeGB = $FreeGB; Reason = '' }
}
# 9j: the drop rule of the demo (scripts/demo-run.ps1): a drop of more than DropGB since the start of the run aborts only while less than LowGB is free now;
# with LowGB or more free the drop gives only a note (Note) and the run goes on (the rule dates from a time when C: had less than 10 GB free)
function Get-CDropVerdict {
    param([double]$BeforeGB, [double]$FreeGB, [double]$DropGB = 1.0, [double]$LowGB = 20)
    $drop = $BeforeGB - $FreeGB
    $d = '{0:N2}' -f $drop; $f = '{0:N2}' -f $FreeGB
    if ($drop -gt $DropGB -and $FreeGB -lt $LowGB) {
        return [pscustomobject]@{ Abort = $true; Note = ''; DropGB = $drop; FreeGB = $FreeGB
            Reason = "C: free dropped by $d GB since the start of the run and only $f GB are free (rule: a drop of more than $DropGB GB while less than $LowGB GB is free)" }
    }
    if ($drop -gt $DropGB) {
        return [pscustomobject]@{ Abort = $false; DropGB = $drop; FreeGB = $FreeGB; Reason = ''
            Note = "Note: C: free dropped by $d GB since the start of the run; $f GB are still free ($LowGB GB or more), so the run goes on (shown once)" }
    }
    return [pscustomobject]@{ Abort = $false; Note = ''; DropGB = $drop; FreeGB = $FreeGB; Reason = '' }
}
function Get-Uc3GuardVerdict {
    param([string]$UsageText, [double]$LimitMiB = 1900)
    return Get-ContainerGuardVerdict -UsageText $UsageText -Name 'UC3' -LimitMiB $LimitMiB
}
# $Before and $After: hashtables process name -> CPU seconds (Get-ProcessCpuSnapshot); a name missing in $Before counts from zero (a process that started in the
# window); the percent is of the whole machine ($Cores logical processors for $ElapsedSeconds)
function Get-ProcessCpuTop {
    param([Parameter(Mandatory)][hashtable]$Before, [Parameter(Mandatory)][hashtable]$After, [double]$ElapsedSeconds, [int]$Cores, [int]$Top = 5)
    if ($ElapsedSeconds -le 0 -or $Cores -le 0) { return @() }
    $rows = foreach ($name in $After.Keys) {
        if ($name -eq 'Idle') { continue }
        $was = if ($Before.ContainsKey($name)) { [double]$Before[$name] } else { 0.0 }
        $delta = [math]::Max(0.0, [double]$After[$name] - $was)
        [pscustomobject]@{ Name = $name; Percent = [math]::Round(100 * $delta / ($ElapsedSeconds * $Cores), 1) }
    }
    return @($rows | Sort-Object -Property @{ Expression = 'Percent'; Descending = $true }, Name | Select-Object -First $Top)
}
function Format-HostCpuLine {
    param([Parameter(Mandatory)][double]$TotalPercent, $Top = @())
    $list = @($Top | ForEach-Object { '{0} {1}%' -f $_.Name, $_.Percent.ToString('0.0', [Globalization.CultureInfo]::InvariantCulture) }) -join ', '
    if (-not $list) { $list = 'none' }
    return 'host CPU {0}% (Windows total); top {1} processes: {2}' -f $TotalPercent.ToString('0.0', [Globalization.CultureInfo]::InvariantCulture), @($Top).Count, $list
}
function Get-ProcessCpuSnapshot {
    $h = @{}
    foreach ($p in @(Get-Process -ErrorAction SilentlyContinue)) {
        try { $s = $p.TotalProcessorTime.TotalSeconds } catch { continue }
        $h[$p.ProcessName] = [double]$h[$p.ProcessName] + $s
    }
    return $h
}
function Get-HostCpuTotal {
    $v = (Get-CimInstance -ClassName Win32_PerfFormattedData_PerfOS_Processor -Filter "Name='_Total'" -ErrorAction SilentlyContinue).PercentProcessorTime
    if ($null -eq $v) { return 0.0 }
    return [double]$v
}
# Writes the host CPU line into the session log (Say of the calling script): at the start of a session (-Start: two snapshots 2 s apart) and from Wait-Until every
# 60 s ($script:cpuLogged is the time of the last line).
$script:cpuSnap = $null; $script:cpuAt = $null; $script:cpuLogged = $null
function Log-HostCpu {
    param([switch]$Start)
    if ($Start -or -not $script:cpuSnap) { $script:cpuSnap = Get-ProcessCpuSnapshot; $script:cpuAt = Get-Date; Start-Sleep -Seconds 2 }
    $snap = Get-ProcessCpuSnapshot
    $at = Get-Date
    $top = Get-ProcessCpuTop -Before $script:cpuSnap -After $snap -ElapsedSeconds (($at - $script:cpuAt).TotalSeconds) -Cores ([Environment]::ProcessorCount)
    Say (Format-HostCpuLine -TotalPercent (Get-HostCpuTotal) -Top $top)
    $script:cpuSnap = $snap; $script:cpuAt = $at; $script:cpuLogged = $at
}
# Phase 7i (harness only): the export of a session's output (scripts/export-hdfs.ps1, 1-20 minutes) runs as a child process while the caller's Wait-Until watches it, so
# the power watchdog, both memory guards, the OOM scan and the host CPU log stay active (until 7h the export was a blocking call without them). Needs Wait-Until and
# Stop-All of the calling script and its $log.
function Export-Guarded {
    param([Parameter(Mandatory)][string]$Path, [Parameter(Mandatory)][string]$Name, [int]$TimeoutSec = 2400)
    $stem = "$log`_export_" + ($Name -replace '[^A-Za-z0-9_.-]', '_')
    $p = Start-Process powershell -ArgumentList @('-NoProfile', '-File', (Join-Path $PSScriptRoot 'export-hdfs.ps1'), '-Path', $Path, '-Name', $Name) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$stem`_out.txt" -RedirectStandardError "$stem`_err.txt"
    $null = $p.Handle
    Say "export of $Path to out\export\$Name started"
    Wait-Until { $p.HasExited } $TimeoutSec "the export of $Path"
    if ($p.ExitCode -ne 0) { Stop-All "export of $Path failed (exit $($p.ExitCode))" }
}
