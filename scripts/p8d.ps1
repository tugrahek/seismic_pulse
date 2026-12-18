# Phase 8d: a block of whole days of the 14-day experiment, into /seismic. A thin driver over scripts/p7g.ps1 (which keeps its sessions: one cluster session per
# call, prerequisites, guards, /seismic listing, compose stop at the end). For every day, in order: the live session, then the bounded session, run ids
# p8-<MMDD>-live / p8-<MMDD>-bounded, topics p6.p7g-<Tag>-<MMDD>.* (scratch). A new -Tag for every block.
#   .\scripts\p8d.ps1 -Days 2019-07-08,2019-07-09,2019-07-10 -Tag e -ExpectedHead <hash> -DryRun       # prints the plan only: no cluster, no docker, no git
#   .\scripts\p8d.ps1 -Days 2019-07-08,2019-07-09,2019-07-10 -Tag e -ExpectedHead <hash> -PrevListingFile out\p7g\d-serve_seismic_after.txt
# What it adds to p7g.ps1: the expected waveform message count of every day (scripts/p8_expected.py: chunks of the files of the day, source-missing
# station-days as gaps, plus the 12 x 86,400 heartbeats), checked by the live session against the end offset of the waveform topic right after the producer
# (never the 4,276,481 of 07-04); the light /seismic listing in every session and the full one (with checksums) only before the first and after the last
# session of the block; the block time rule (no day starts after 150 min of block time, the block is at most 180 min); a stop at the first failure:
# the day's run ids are marked aborted (their files stay in /seismic), no later day is started, nothing is retried or tuned.
# C: free space guard (8d3): no session is started with less than -MinFreeGB (9) GB free on C:, and every session gets -MinFreeGB, so p7g.ps1 checks it every 30 s in every
# wait and aborts the session cleanly (Stop-All: producers and jobs killed, listing, compose stop) below it; C: free is logged at the start and the end of every session.
# Events of the block: out\p8d\<Tag>_block.txt (the console of this script is the file to poll; the session logs are out\p7g\<Tag>-<kind>-<MMDD>_*).
param([Parameter(Mandatory)][string]$Days, [Parameter(Mandatory)][string]$Tag, [Parameter(Mandatory)][string]$ExpectedHead,
      [string]$Expected = 'data\p8_expected.json', [string]$Manifest = 'data\p8_manifest.json', [string]$PrevListingFile = '',
      [string]$RunPrefix = 'p8-', [double]$MinFreeGB = 9, [switch]$DryRun)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$py = Join-Path $root '.venv\Scripts\python.exe'
$startLimitMin = 150      # a day is not started when the block has run for 2.5 h (scripts/p8_plan.py START_LIMIT_MIN)
$blockLimitMin = 180      # a block is at most 3 h (BLOCK_LIMIT_MIN)
$dayList = @($Days -split ',' | Where-Object { $_ })       # powershell -File passes 'a,b' as one string
New-Item -ItemType Directory -Force 'out\p8d' | Out-Null
$blockLog = "out\p8d\$Tag`_block.txt"
function Free-C { return [math]::Round((Get-PSDrive C).Free / 1GB, 2) }
function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l
    if (-not $DryRun) { for ($i = 0; $i -lt 25; $i++) { try { Add-Content $blockLog $l -Encoding ascii -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 } } }
}

# ---- the plan (pure: scripts/p8_plan.py), printed in every mode
$planText = & $py -B scripts\p8_plan.py plan --days $Days --tag $Tag --expected $Expected --manifest $Manifest --prefix $RunPrefix
if ($LASTEXITCODE -ne 0) { Write-Host "plan failed (exit $LASTEXITCODE): $($planText -join ' ')"; exit 2 }
$planJson = ((& $py -B scripts\p8_plan.py plan --days $Days --tag $Tag --expected $Expected --manifest $Manifest --prefix $RunPrefix --json) -join '')
$plan = ConvertFrom-Json -InputObject $planJson      # an array; assigned, not piped (5.1 would hand it on as one object)
$plan = @($plan)
if ($plan.Count -ne $dayList.Count) { Write-Host 'plan and days differ'; exit 2 }
if ($DryRun) {
    Write-Host '== DRY RUN: the plan only. Nothing is started and nothing is written.'
    Write-Host "C: free space guard: no session below $MinFreeGB GB free on C:, abort inside a session below it"
    $planText | ForEach-Object { Write-Host $_ }
    for ($i = 0; $i -lt $plan.Count; $i++) {
        $p = $plan[$i]; $first = ($i -eq 0); $last = ($i -eq $plan.Count - 1)
        foreach ($kind in 'live', 'bounded') {
            $a = @('-Kind', $kind, '-Day', $p.day, '-Tag', $Tag, '-RunPrefix', $RunPrefix, '-ExpectedHead', $ExpectedHead, '-LightListing', '-MinFreeGB', "$MinFreeGB")
            if ($kind -eq 'live') { $a += '-ExpectedMessages', "$($p.expected_messages)" }
            if ($kind -eq 'live' -and $first) { $a += '-FullBefore'; if ($PrevListingFile) { $a += '-PrevListingFile', $PrevListingFile } }
            if ($kind -eq 'bounded' -and $last) { $a += '-FullAfter' }
            Write-Host ("  scripts\p7g.ps1 " + ($a -join ' '))
        }
    }
    exit 0
}

# ---- the block
if ($ExpectedHead.Length -lt 7) { Write-Host 'ExpectedHead must be a commit hash'; exit 2 }
if (@(Get-ChildItem -Path "out\p7g\$Tag-*" -ErrorAction SilentlyContinue).Count -gt 0 -or (Test-Path -LiteralPath $blockLog)) { Write-Host "tag $Tag was used before: use a new -Tag"; exit 2 }
& git fetch origin 2>$null | Out-Null
$head = (& git rev-parse --short HEAD).Trim()
if (-not $head.StartsWith($ExpectedHead) -or (& git rev-parse origin/main) -ne (& git rev-parse HEAD)) { Write-Host "HEAD is not $ExpectedHead == origin/main: stopped"; exit 3 }
if ($PrevListingFile -and -not (Test-Path -LiteralPath $PrevListingFile)) { Write-Host "-PrevListingFile $PrevListingFile does not exist"; exit 2 }
$blockStart = Get-Date
Say "C: free $(Free-C) GB, guard $MinFreeGB GB"
Say "block $Tag start: days $($dayList -join ', '), HEAD $head, run ids $RunPrefix<MMDD>-live/-bounded, previous listing: $(if ($PrevListingFile) { $PrevListingFile } else { 'none' })"
$planText | ForEach-Object { Say $_ }
$script:failed = $null
function Stop-Block([string]$day, [string]$why) {
    Say "BLOCK STOPPED at $day`: $why"
    Say "run ids $RunPrefix$($day.Substring(5).Replace('-', ''))-live and -bounded are marked ABORTED (what they wrote stays in /seismic, it is not evidence); no later day is started, nothing is repeated"
    $script:failed = $day
}
function Run-Session([string]$kind, $p, [bool]$first, [bool]$last) {
    $a = @('-NoProfile', '-File', 'scripts\p7g.ps1', '-Kind', $kind, '-Day', $p.day, '-Tag', $Tag, '-RunPrefix', $RunPrefix, '-ExpectedHead', $ExpectedHead, '-LightListing', '-MinFreeGB', "$MinFreeGB")
    if ($kind -eq 'live') { $a += '-ExpectedMessages', "$($p.expected_messages)" }
    if ($kind -eq 'live' -and $first) { $a += '-FullBefore'; if ($PrevListingFile) { $a += '-PrevListingFile', $PrevListingFile } }
    if ($kind -eq 'bounded' -and $last) { $a += '-FullAfter' }
    $cFree = Free-C
    if ($cFree -lt $MinFreeGB) {
        Say "session $kind-$($p.mmdd) is NOT started: C: free $cFree GB is below the guard of $MinFreeGB GB"
        Stop-Block $p.day "C: free guard before session $kind-$($p.mmdd) ($cFree GB < $MinFreeGB GB)"
        return $false
    }
    $t = Get-Date
    Say "session $kind-$($p.mmdd) starts, C: free $cFree GB (p7g.ps1 $($a -join ' '))"
    & powershell @a | Out-Host
    $rc = $LASTEXITCODE
    Say ("session $kind-$($p.mmdd) ended: exit $rc, {0:N1} min; block time {1:N1} min; C: free {2} GB (at the start {3} GB)" -f ((Get-Date) - $t).TotalMinutes, ((Get-Date) - $blockStart).TotalMinutes, (Free-C), $cFree)
    if ($rc -ne 0) { Stop-Block $p.day "session $kind-$($p.mmdd) exit $rc"; return $false }
    if (-not (Test-Path -LiteralPath "out\p7g\$Tag-$kind-$($p.mmdd)_done.txt")) { Stop-Block $p.day "no done marker of session $kind-$($p.mmdd)"; return $false }
    # the experiment_runs row of the run is in /seismic (listing after the session)
    $run = if ($kind -eq 'live') { $p.live_run } else { $p.bounded_run }
    # counted in the listing section only: a full listing (first and last session of a block) names every path again in its checksum section (B1, 07-10)
    $rowCount = [int](& $py -B scripts\p8_plan.py row-count --listing "out\p7g\$Tag-$kind-$($p.mmdd)_seismic_after.txt" --needle "bounded/experiment_runs/part-$run.parquet")
    if ($rowCount -ne 1) { Stop-Block $p.day "the experiment_runs row of $run is not in /seismic ($rowCount entries)"; return $false }
    Say "experiment_runs row of $run present in /seismic"
    return $true
}
for ($i = 0; $i -lt $plan.Count; $i++) {
    $p = $plan[$i]
    $elapsed = ((Get-Date) - $blockStart).TotalMinutes
    if ($elapsed -ge $startLimitMin) { Say ("block time {0:N1} min >= {1}: day {2} is not started (block time rule)" -f $elapsed, $startLimitMin, $p.day); $script:failed = $p.day; break }
    Say "day $($p.day): expected $($p.expected_messages) waveform messages, topics $($p.wave_topic), run ids $($p.live_run) / $($p.bounded_run)"
    if (-not (Run-Session 'live' $p ($i -eq 0) $false)) { break }
    if (-not (Run-Session 'bounded' $p $false ($i -eq $plan.Count - 1))) { break }
    Say "day $($p.day) done"
}
if ($script:failed) { Say ("block $Tag NOT complete: stopped at $($script:failed) after {0:N1} min" -f ((Get-Date) - $blockStart).TotalMinutes); exit 1 }
# ---- the full listing at the start against the full listing at the end of the block: nothing removed, nothing changed (size, time, checksum), only p8- files new
$first = $plan[0].mmdd; $last = $plan[$plan.Count - 1].mmdd
$line = & $py -B scripts\p7g_listing_diff.py --before "out\p7g\$Tag-live-$first`_seismic_before.txt" --after "out\p7g\$Tag-bounded-$last`_seismic_after.txt" --new-prefix $RunPrefix --out "out\p8d\$Tag`_block_diff.json" --checksums always
$rc = $LASTEXITCODE
Say "block listing diff, full (checksums) at the start against full at the end, exit ${rc}: $line"
$elapsed = ((Get-Date) - $blockStart).TotalMinutes
if ($rc -ne 0) { Say 'BLOCK listing diff: something existing was removed or changed, or a foreign file appeared'; exit 1 }
if ($elapsed -gt $blockLimitMin) { Say ("block time {0:N1} min exceeds the {1} min limit" -f $elapsed, $blockLimitMin); exit 1 }
Say ("block $Tag complete: {0} days, {1:N1} min" -f $plan.Count, $elapsed)
exit 0
