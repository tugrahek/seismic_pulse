# Resumable prefetch of miniSEED channel-day files from the public SCEDC bucket into a local folder.
# The reference waveform producer reads them from there (--cache), so a dropped connection never restarts a whole file
# inside the producer. Existing complete files are skipped; partial files resume (curl -C -).
# Examples:
#   .\scripts\fetch-waveforms.ps1                                   # dev tier, 2019-07-06 (about 98 MB)
#   .\scripts\fetch-waveforms.ps1 -Dates 2019-07-04,2019-07-06 -Stations CLC,TOW2
param(
    [string[]]$Dates = @('2019-07-06'),
    [string[]]$Stations = @('dev'),
    [string]$Dest = (Join-Path (Split-Path -Parent $PSScriptRoot) 'data\waveforms')
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$assets = Join-Path $root 'course-assets-v1\data'
$s3 = 'https://scedc-pds.s3.us-west-2.amazonaws.com'

$catalog = Import-Csv (Join-Path $assets 'stations.csv')
if ($Stations -contains 'dev') { $sel = $catalog | Where-Object { $_.dev_tier -eq 'yes' } }
elseif ($Stations -contains 'all') { $sel = $catalog }
else { $sel = $catalog | Where-Object { $Stations -contains $_.station } }
$seeds = @($sel | ForEach-Object { $_.seed_id })
$rows = @(Import-Csv (Join-Path $assets 'manifest.csv') | Where-Object { $seeds -contains $_.seed_id -and $Dates -contains $_.date -and $_.status -ne 'missing' })
if ($rows.Count -eq 0) { Write-Error 'no manifest rows selected'; exit 1 }

New-Item -ItemType Directory -Force $Dest | Out-Null
$failed = 0; $total = 0
foreach ($r in $rows) {
    $name = Split-Path -Leaf $r.s3_key
    $path = Join-Path $Dest $name
    $url = "$s3/$($r.s3_key)"
    $len = 0
    $head = & curl.exe -s -I -m 30 --retry 2 --retry-delay 5 $url
    foreach ($h in $head) { if ($h -match '^(?i)content-length:\s*(\d+)') { $len = [int64]$Matches[1] } }
    if ($len -le 0) { Write-Host "FAIL  $name (no Content-Length)"; $failed++; continue }
    if ((Test-Path $path) -and ((Get-Item $path).Length -eq $len)) { Write-Host "skip  $name ($len bytes, complete)"; $total += $len; continue }
    $part = "$path.part"
    & curl.exe -f -L -s -S -C - --retry 2 --retry-delay 5 --retry-all-errors --connect-timeout 20 -o $part $url
    if ($LASTEXITCODE -ne 0 -or -not (Test-Path $part) -or (Get-Item $part).Length -ne $len) {
        Write-Host "FAIL  $name (curl exit $LASTEXITCODE, size mismatch; partial kept for resume)"; $failed++; continue
    }
    Move-Item -Force $part $path
    Write-Host ("done  {0} ({1:N1} MB)" -f $name, ($len / 1MB)); $total += $len
}
Write-Host ("files: {0}  failed: {1}  total: {2:N1} MB  dest: {3}" -f $rows.Count, $failed, ($total / 1MB), $Dest)
if ($failed -gt 0) { exit 1 }
