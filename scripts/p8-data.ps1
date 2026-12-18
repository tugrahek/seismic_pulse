# Phase 8b (a copy of scripts/p7g-data.ps1, which stays unchanged). Two changes:
#   1. station-days the course manifest marks 'missing' are reported as gaps (and subtracted from the expected row count) instead of failing the row count;
#   2. -Manifest is honoured everywhere: the ObsPy validation writes the manifest you name (the original wrote data\p7g_manifest.json whatever -Manifest
#      said, and so overwrote the manifest of 7g in 8b), and the temporary file list sits beside it.
# Miniseed channel-day files of more days for the 40 stations of 7e, from the public SCEDC bucket into data\waveforms,
# with a byte limit, then an ObsPy validation and a SHA-256 manifest (data\p8_manifest.json by default, not committed).
#   .\scripts\p8-data.ps1 -Dates 2019-07-08,2019-07-09 -LimitBytes 7000000000       # 1.5 GB limit by default
#   .\scripts\p8-data.ps1 -Dates 2019-07-08 -ValidateOnly -Manifest data\x.json      # only the manifest and the validation
# The 40 stations are the seed ids whose 2019-07-04 file is already on disk (the 7e set). The limit is checked on the Content-Length
# of all files BEFORE the first byte is downloaded (already complete files count, they are skipped).
param(
    [string[]]$Dates = @('2019-07-05', '2019-07-07'),
    [int64]$LimitBytes = 1500000000,
    [string]$Reference = '2019-07-04',
    [string]$Dest = (Join-Path (Split-Path -Parent $PSScriptRoot) 'data\waveforms'),
    [string]$Manifest = (Join-Path (Split-Path -Parent $PSScriptRoot) 'data\p8_manifest.json'),
    [int]$Parallel = 8,
    [switch]$ValidateOnly
)
$ErrorActionPreference = 'Stop'
$Dates = @($Dates | ForEach-Object { $_ -split ',' } | Where-Object { $_ })   # powershell -File passes 'a,b' as one string
$root = Split-Path -Parent $PSScriptRoot
$assets = Join-Path $root 'course-assets-v1\data'
$s3 = 'https://scedc-pds.s3.us-west-2.amazonaws.com'
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}

$all = @(Import-Csv (Join-Path $assets 'manifest.csv'))
$refRows = @($all | Where-Object { $_.date -eq $Reference -and $_.status -ne 'missing' -and (Test-Path (Join-Path $Dest (Split-Path -Leaf $_.s3_key))) })
$seeds = @($refRows | ForEach-Object { $_.seed_id })
Write-Host "stations (files of $Reference on disk): $($seeds.Count)"
if ($seeds.Count -ne 40) { Write-Error "expected 40 stations, found $($seeds.Count)"; exit 1 }
$rows = @($all | Where-Object { $seeds -contains $_.seed_id -and $Dates -contains $_.date -and $_.status -ne 'missing' })
$missingRows = @($all | Where-Object { $seeds -contains $_.seed_id -and $Dates -contains $_.date -and $_.status -eq 'missing' })
foreach ($m in $missingRows) { Write-Host "source-missing station-day (a gap, not downloaded): $($m.seed_id) $($m.date)" }
$expectedRows = $seeds.Count * $Dates.Count - $missingRows.Count
if ($rows.Count -ne $expectedRows) { Write-Error "manifest rows $($rows.Count), expected $expectedRows (missing station-days)"; exit 1 }

# sizes first
$plan = @()
foreach ($r in $rows) {
    $name = Split-Path -Leaf $r.s3_key
    $url = "$s3/$($r.s3_key)"
    $len = 0
    foreach ($h in (& curl.exe -s -I -m 30 --retry 2 --retry-delay 5 $url)) { if ($h -match '^(?i)content-length:\s*(\d+)') { $len = [int64]$Matches[1] } }
    if ($len -le 0) { Write-Error "no Content-Length for $name"; exit 1 }
    $path = Join-Path $Dest $name
    $have = (Test-Path $path) -and ((Get-Item $path).Length -eq $len)
    $plan += [pscustomobject]@{ name = $name; url = $url; len = $len; path = $path; have = $have; seed = $r.seed_id }
}
$totalBytes = [int64](($plan | Measure-Object -Property len -Sum).Sum)
$needBytes = [int64](($plan | Where-Object { -not $_.have } | Measure-Object -Property len -Sum).Sum)
Write-Host ("files {0}, total {1:N1} MB, to download {2:N1} MB, limit {3:N1} MB" -f $plan.Count, ($totalBytes / 1MB), ($needBytes / 1MB), ($LimitBytes / 1MB))
if ($totalBytes -gt $LimitBytes) { Write-Error "total $totalBytes bytes exceeds the limit $LimitBytes; nothing downloaded"; exit 1 }

if (-not $ValidateOnly) {
    New-Item -ItemType Directory -Force $Dest | Out-Null
    # one connection of the bucket gives about 0.1-2 MB/s: $Parallel curl processes at a time (resumable, as before)
    $failed = 0
    $queue = New-Object System.Collections.Queue
    foreach ($p in $plan) { if ($p.have) { Write-Host "skip  $($p.name)" } else { $queue.Enqueue($p) } }
    $running = @()
    while ($queue.Count -gt 0 -or $running.Count -gt 0) {
        while ($queue.Count -gt 0 -and $running.Count -lt $Parallel) {
            $p = $queue.Dequeue()
            $proc = Start-Process curl.exe -PassThru -WindowStyle Hidden -ArgumentList '-f', '-L', '-s', '-S', '-C', '-', '--retry', '2', '--retry-delay', '5', '--retry-all-errors', '--connect-timeout', '20', '-o', "`"$($p.path).part`"", $p.url
            $null = $proc.Handle
            $running += [pscustomobject]@{ item = $p; proc = $proc }
        }
        Start-Sleep -Seconds 2
        $still = @()
        foreach ($r in $running) {
            if (-not $r.proc.HasExited) { $still += $r; continue }
            $p = $r.item; $part = "$($p.path).part"
            if ($r.proc.ExitCode -ne 0 -or -not (Test-Path $part) -or (Get-Item $part).Length -ne $p.len) {
                Write-Host "FAIL  $($p.name) (curl exit $($r.proc.ExitCode); partial kept for resume)"; $failed++; continue
            }
            Move-Item -Force $part $p.path
            Write-Host ("done  {0} ({1:N1} MB)" -f $p.name, ($p.len / 1MB))
        }
        $running = $still
    }
    if ($failed -gt 0) { Write-Error "$failed downloads failed"; exit 1 }
}

# validation in the replay image (ObsPy runs only in Linux containers): the manifest lists the new files. The manifest and the file list live in the folder of
# -Manifest (mounted as /data), under the name given there.
$Manifest = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Manifest)
$manDir = Split-Path -Parent $Manifest
$manName = Split-Path -Leaf $Manifest
New-Item -ItemType Directory -Force $manDir | Out-Null
$listName = 'p8_files.txt'
$list = Join-Path $manDir $listName
($plan | ForEach-Object { "$($_.name)`t$($_.seed)`t$($_.url)`t$($_.len)" }) | Set-Content -Encoding ascii $list
& docker run --rm --memory 512m `
    -v "${Dest}:/cache:ro" `
    -v "${manDir}:/data" `
    -v "$root\scripts\p7g_validate.py:/v/validate.py:ro" `
    seismic-replay:1 python /v/validate.py /cache /data/$listName /data/$manName
$rc = $LASTEXITCODE
Remove-Item -Force $list -ErrorAction SilentlyContinue
exit $rc
