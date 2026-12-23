# Phase 8i: bounded calls for the demo scripts (dot-sourced by scripts\demo-run.ps1 and scripts\demo-hive.ps1). Every external call of the demo ends by itself:
#   Invoke-Native  -Exe docker -Arguments @(...) -TimeoutSec 60     a native program (docker, python), killed when its time is up
#   Invoke-Bounded -Command <ps1> -Arguments @(...) -TimeoutSec 600   a PowerShell script (demo-start, hdfs-client, hive, replay) in a background job, its output
#                                                                     streamed with -Stream; the job (and its process tree) is stopped when the time is up
# Both return an object with Exit (124 on timeout), TimedOut, Lines (stdout and stderr lines), Seconds and What. The caller turns a timeout into a clear message
# and a non-zero exit code; nothing is retried.

function Format-NativeArg([string]$a) {
    # Windows command-line quoting (CommandLineToArgvW): quote an empty argument or one with blanks or quotes; backslashes before a quote are doubled
    if ($a.Length -gt 0 -and $a -notmatch '[\s"]') { return $a }
    $sb = New-Object Text.StringBuilder
    [void]$sb.Append('"')
    $bs = 0
    foreach ($ch in $a.ToCharArray()) {
        if ($ch -eq '\') { $bs++; continue }
        if ($ch -eq '"') { [void]$sb.Append('\' * (2 * $bs + 1)); [void]$sb.Append('"'); $bs = 0; continue }
        if ($bs) { [void]$sb.Append('\' * $bs); $bs = 0 }
        [void]$sb.Append($ch)
    }
    if ($bs) { [void]$sb.Append('\' * (2 * $bs)) }
    [void]$sb.Append('"')
    return $sb.ToString()
}

function Format-PsCall([string]$Command, [object[]]$Arguments) {
    # the call as PowerShell text: a bare -Name is a parameter name, every other argument a single-quoted literal (so a value is never parsed as code)
    $parts = @('&', ("'" + $Command.Replace("'", "''") + "'"))
    foreach ($a in @($Arguments)) {
        $s = "$a"
        if ($s -match '^-[A-Za-z][A-Za-z0-9]*$') { $parts += $s } else { $parts += ("'" + $s.Replace("'", "''") + "'") }
    }
    return ($parts -join ' ')
}

function Stop-ProcessTree([int]$ProcessId) {
    # only a process this script started, and its children
    & taskkill.exe /PID $ProcessId /T /F *> $null
}

function Invoke-Native {
    param([Parameter(Mandatory)][string]$Exe, [object[]]$Arguments = @(), [Parameter(Mandatory)][int]$TimeoutSec, [string]$What = '')
    $psi = New-Object Diagnostics.ProcessStartInfo
    $cmd = Get-Command $Exe -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    $psi.FileName = $(if ($cmd) { $cmd.Source } else { $Exe })
    $psi.Arguments = (@($Arguments) | ForEach-Object { Format-NativeArg "$_" }) -join ' '
    # stdin is redirected and closed at once: inside a job of Invoke-Bounded the child would otherwise inherit the job's stdin and never end
    # (drill 2 of 8j: demo-hive run by Invoke-Bounded waited 60 s for 'demo_lib names', which takes 0.5 s)
    $psi.UseShellExecute = $false; $psi.RedirectStandardInput = $true; $psi.RedirectStandardOutput = $true; $psi.RedirectStandardError = $true; $psi.CreateNoWindow = $true
    $psi.WorkingDirectory = (Get-Location).ProviderPath
    $t = Get-Date
    $p = [Diagnostics.Process]::Start($psi)
    $p.StandardInput.Close()
    $so = $p.StandardOutput.ReadToEndAsync(); $se = $p.StandardError.ReadToEndAsync()
    $timedOut = -not $p.WaitForExit([int]([math]::Min([int]::MaxValue, 1000.0 * $TimeoutSec)))
    if ($timedOut) { Stop-ProcessTree $p.Id; [void]$p.WaitForExit(5000) } else { $p.WaitForExit() }
    $out = ''; $err = ''
    if ($so.Wait(5000)) { $out = $so.Result }
    if ($se.Wait(5000)) { $err = $se.Result }
    $lines = @(($out -split "`r?`n") | Where-Object { $_ -ne '' })
    $errLines = @(($err -split "`r?`n") | Where-Object { $_ -ne '' })
    $rc = $(if ($timedOut) { 124 } else { $p.ExitCode })
    return [pscustomobject]@{ Exit = $rc; TimedOut = $timedOut; Lines = $lines; Err = $errLines; Seconds = [math]::Round(((Get-Date) - $t).TotalSeconds, 1)
                              What = $(if ($What) { $What } else { "$Exe $($Arguments -join ' ')" }) }
}

function Invoke-Bounded {
    param([Parameter(Mandatory)][string]$Command, [object[]]$Arguments = @(), [Parameter(Mandatory)][int]$TimeoutSec, [string]$What = '', [switch]$Stream)
    $here = (Get-Location).ProviderPath
    $call = Format-PsCall $Command $Arguments
    $job = Start-Job -ArgumentList $here, $call -ScriptBlock {
        param($dir, $call)
        "__PID__=$PID"
        Set-Location $dir
        $global:LASTEXITCODE = 0
        try { & ([scriptblock]::Create($call)) 2>&1 | ForEach-Object { "$_" } } catch { "ERROR: $_"; $global:LASTEXITCODE = 1 }
        "__RC__=$LASTEXITCODE"
    }
    $t = Get-Date; $lines = New-Object Collections.Generic.List[string]; $rc = $null; $timedOut = $false; $jobPid = $null
    while ($true) {
        $done = Wait-Job $job -Timeout 1
        foreach ($o in @(Receive-Job $job -ErrorAction SilentlyContinue)) {
            $s = "$o"
            if ($s -match '^__RC__=(-?\d*)$') { $rc = $(if ($Matches[1]) { [int]$Matches[1] } else { 0 }) }
            elseif ($s -match '^__PID__=(\d+)$') { $jobPid = [int]$Matches[1] }
            else { $lines.Add($s); if ($Stream) { Write-Host $s } }
        }
        if ($done) { break }
        if (((Get-Date) - $t).TotalSeconds -gt $TimeoutSec) {
            $timedOut = $true
            # the job runs in its own powershell process: stop its children (docker CLI, compose), then the job itself
            if ($jobPid) {
                try { foreach ($c in @(Get-CimInstance Win32_Process -Filter "ParentProcessId=$jobPid" -ErrorAction Stop)) { Stop-ProcessTree ([int]$c.ProcessId) } } catch { }
            }
            Stop-Job $job -ErrorAction SilentlyContinue
            break
        }
    }
    Remove-Job $job -Force -ErrorAction SilentlyContinue
    if ($timedOut) { $rc = 124 } elseif ($null -eq $rc) { $rc = 1 }
    return [pscustomobject]@{ Exit = $rc; TimedOut = $timedOut; Lines = $lines.ToArray(); Err = @(); Seconds = [math]::Round(((Get-Date) - $t).TotalSeconds, 1)
                              What = $(if ($What) { $What } else { "$Command $($Arguments -join ' ')" }) }
}
