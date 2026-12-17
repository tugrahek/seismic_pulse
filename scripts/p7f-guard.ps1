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
