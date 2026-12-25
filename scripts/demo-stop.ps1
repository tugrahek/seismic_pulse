# Phase 8g: stops the demo cluster. Refuses while a job container runs (UC1, UC2+UC4, UC3, a producer, a finalize job) unless -Force is given, then 'compose stop' (never down,
# never -v, nothing removed), then reports for every service the exit code, whether it was OOM-killed, and when it ended (seconds after the start of the stop).
# This also measures the open item "Kafka exit code 137 on compose stop": the time of the stop and the exit code are reported, nothing is changed (compose uses its default grace
# period; 143 = ended on SIGTERM, 137 = 128 + SIGKILL: the line says whether it came before the 10 s grace period ended, and OOMKilled tells whether the OOM killer did it).
#   .\scripts\demo-stop.ps1            exit 0 when compose stop succeeded and no service was OOM-killed; 2 when it refused; 1 otherwise
#   .\scripts\demo-stop.ps1 -Force     stop although a job container runs (compose stop stops it too; its data is then not evidence)
# Log: out\demo\stop_<stamp>_log.txt and out\demo\stop_<stamp>.json (not committed).
param([switch]$Force, [string]$JsonFile = '')
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
[Environment]::CurrentDirectory = $root   # Set-Location does not move the .NET process folder; relative [IO.File] paths
                                          # (Read-OomScan, ReadLines) resolve against it (rehearsal 2026-12-25, try 1)
$py = Join-Path $root '.venv\Scripts\python.exe'
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\demo' | Out-Null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$logFile = "out\demo\stop_$stamp`_log.txt"
if (-not $JsonFile) { $JsonFile = "out\demo\stop_$stamp.json" }
function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l
    for ($i = 0; $i -lt 25; $i++) { try { Add-Content $logFile $l -Encoding ascii -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 } }
}
$services = 'seismic-hiveserver2-1', 'seismic-metastore-1', 'seismic-kafka-1', 'seismic-datanode-1', 'seismic-namenode-1'
& docker info *> $null
if ($LASTEXITCODE -ne 0) { Say 'the Docker engine does not answer: nothing to stop'; exit 0 }
$running = @((& docker ps --format '{{.Names}}') | Where-Object { $_ })
$jobs = @($running | Where-Object { $_ -match '^seismic-' -and $services -notcontains $_ -and $_ -ne 'seismic-hiveclient' -and $_ -ne 'seismic-hdfsclient' })
$producers = @()
foreach ($id in @(& docker ps -q --filter 'ancestor=seismic-replay:1')) { $producers += $id }
if (($jobs.Count -or $producers.Count) -and -not $Force) {
    Say "REFUSED: a job is still running (containers: $($jobs -join ', '); replay containers: $($producers.Count)). Wait for it to end, or run again with -Force."
    exit 2
}
if ($jobs.Count -or $producers.Count) { Say "-Force: stopping although jobs run ($($jobs -join ', '); replay containers $($producers.Count))" }
$t0 = Get-Date
Say "compose stop of the cluster ($($running.Count) containers running)"
& "$PSScriptRoot\compose.ps1" stop *> $null
$rc = $LASTEXITCODE
$inv = [Globalization.CultureInfo]::InvariantCulture
$secs = [math]::Round(((Get-Date) - $t0).TotalSeconds, 1)
Say "compose stop exit $rc after $($secs.ToString('0.0', $inv)) s"
$rows = @()
$oom = 0
foreach ($n in $services) {
    $j = (& docker inspect $n --format '{{.State.ExitCode}}|{{.State.OOMKilled}}|{{.State.FinishedAt}}|{{.State.Running}}|{{.RestartCount}}' 2>$null)
    if (-not $j) { Say "$n : container missing"; $rows += [ordered]@{ service = $n; missing = $true }; continue }
    $p = $j.Split('|')
    $finText = $p[2] -replace '(\.\d{6})\d*Z', '$1Z'
    $fin = [DateTime]::Parse($finText, [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::AdjustToUniversal -bor [Globalization.DateTimeStyles]::AssumeUniversal)
    $after = [math]::Round(($fin - $t0.ToUniversalTime()).TotalSeconds, 1)
    $note = switch ($p[0]) { '0' { 'clean exit' } '143' { 'ended on SIGTERM' } '137' { '128 + 9: SIGKILL' + $(if ($after -lt 10) { ', before the 10 s stop grace period ended, so not the stop timeout' } else { ', after the 10 s stop grace period' }) } default { 'other' } }
    if ($p[1] -eq 'true') { $oom++ }
    Say ("{0}: exit code {1} ({2}), OOMKilled {3}, ended {4} s after the start of the stop, running {5}, restart count {6}" -f $n, $p[0], $note, $p[1], $after.ToString('0.0', $inv), $p[3], $p[4])
    $rows += [ordered]@{ service = $n; exit_code = [int]$p[0]; oom_killed = ($p[1] -eq 'true'); ended_after_s = $after; running = ($p[3] -eq 'true'); restart_count = [int]$p[4] }
}
$stillRunning = @((& docker ps --format '{{.Names}}') | Where-Object { $_ -match '^seismic-' })
if ($stillRunning.Count) { Say "still running after the stop: $($stillRunning -join ', ')" }
$out = [ordered]@{ compose_stop_exit = $rc; compose_stop_seconds = $secs; forced = [bool]$Force; services = $rows; still_running = $stillRunning }
[IO.File]::WriteAllText((Join-Path $root $JsonFile), (($out | ConvertTo-Json -Depth 5)), (New-Object Text.UTF8Encoding($false)))
Say "report: $JsonFile; log: $logFile"
if ($rc -ne 0 -or $oom -gt 0 -or $stillRunning.Count) { exit 1 }
exit 0
