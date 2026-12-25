# Phase 8j: failure drills on the demo replay. A harness around the unchanged demo scripts (demo-run.ps1, demo-hive.ps1, demo-start.ps1); it never
# changes a guard of demo-run. Scratch only: every demo run writes its topics p6.demo-<tag>.* and its output below /spike/demo/<tag>; nothing in /seismic,
# no seis.* topic. Logs and results: out\p8j\<drill>_<stamp>_* (not committed). The cluster stays up; stop it with scripts\demo-stop.ps1.
#   .\scripts\p8j-drill.ps1 -Drill kafka -TolerateRestart seismic-kafka-1
#       a demo run; after the first TRIGGER_ON of the M7.1 reaches the follower, 'docker restart seismic-kafka-1' (once). Recorded: the time until Kafka is
#       healthy again, the first output after it, which process ended with which message. Then the 5 tables against accepted run B (-ReferenceTag),
#       duplicate rows, and the messages and duplicates of the three demo topics (and of run B's topics for comparison).
#       demo-run marks every restart of a service as a guard (exit 1). That result is accepted only with -TolerateRestart NAME (off by default): exactly
#       the guard 'a service restarted' fired, NAME restarted exactly once (this harness issued that one restart), no other service restarted, and every
#       other check of demo-run passed (scripts/p8j_lib.py verdict-restart).
#   .\scripts\p8j-drill.ps1 -Drill abort
#       demo-run with -Uc1LimitMiB <AbortUc1LimitMiB> (1000: above UC1 while the jobs start, below UC1 once data flows, runs A and B of 8i), so that
#       its own UC1 guard fires while both jobs run; then the containers and host processes of that run are listed; then demo-run again with its
#       defaults, without any cleanup, compared with run B (scripts/demo_lib.py compare, the fields excluded in 8i).
#   .\scripts\p8j-drill.ps1 -Drill hive -ServeTag <completed run> -SecondTag <run not served yet>
#       demo-hive for ServeTag, one good query (the evidence query) and the row counts; then 'docker kill seismic-hiveserver2-1'; the same query;
#       demo-hive for ServeTag again; demo-hive for SecondTag; if HiveServer2 is still not healthy the documented recovery (demo-start.ps1); the same
#       query until it answers; the result and the counts against the first ones; the HDFS listing of ServeTag before and after.
# Every wait and every external call has a limit (scripts\demo_bounded.ps1); a limit that is reached is recorded as "TIMEOUT after N s: <what>", the
# process this harness started is ended with its children, and the drill result says so. Exit code 0 only when the drill's acceptance passed.
param([Parameter(Mandatory)][ValidateSet('kafka', 'abort', 'hive')][string]$Drill, [string]$TolerateRestart = '', [string]$ReferenceTag = '20261222-232433',
      [double]$AbortUc1LimitMiB = 1000, [string]$ServeTag = '', [string]$SecondTag = '', [int]$DemoRunTimeoutSec = 3000, [int]$DemoHiveTimeoutSec = 2700,
      [int]$QueryTimeoutSec = 600, [int]$TriggerWaitSec = 2400, [int]$HealthyWaitSec = 300, [int]$RecoverWaitSec = 900)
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
. (Join-Path $PSScriptRoot 'demo_bounded.ps1')
New-Item -ItemType Directory -Force 'out\p8j' | Out-Null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$base = "out\p8j\$Drill`_$stamp"
$logFile = "$base`_log.txt"
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$R = [ordered]@{ drill = $Drill; stamp = $stamp; tolerate_restart = $TolerateRestart; reference_tag = $ReferenceTag; expected = @(); observed = [ordered]@{}; times = [ordered]@{}; accepted = $false }
$inv = [Globalization.CultureInfo]::InvariantCulture

function Say([string]$m) {
    $l = '{0:HH:mm:ss.fff} {1}' -f (Get-Date), $m
    Write-Host $l
    for ($i = 0; $i -lt 25; $i++) { try { Add-Content $logFile $l -Encoding utf8 -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 } }
}
function Save { [IO.File]::WriteAllText((Join-Path $root "$base`_result.json"), ($R | ConvertTo-Json -Depth 10), (New-Object Text.UTF8Encoding($false))) }
function Stamp([string]$key) { $t = Get-Date; $R.times[$key] = $t.ToString('yyyy-MM-ddTHH:mm:ss.fff'); return $t }
function Expect([string[]]$lines) { foreach ($l in $lines) { $R.expected += $l; Say "EXPECTED: $l" } }
function Secs($a, $b) { if ($null -eq $a -or $null -eq $b) { return $null } return [math]::Round(($b - $a).TotalSeconds, 1) }
function Nat([int]$sec, [string]$what, [object[]]$arguments, [string]$exe = 'docker') {
    $res = Invoke-Native -Exe $exe -Arguments $arguments -TimeoutSec $sec -What $what
    if ($res.TimedOut) { Say "TIMEOUT after $sec s: $what" }
    return $res
}
function Write-Text([string]$rel, $lines) { [IO.File]::WriteAllText((Join-Path $root $rel), (@($lines) -join "`n"), (New-Object Text.UTF8Encoding($false))) }
function Read-Shared([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    try { $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite'); $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd(); $fs.Dispose() } catch { return @() }
    return @($t -split "`r?`n")
}
function Service-Sample {
    # one line {"t", "state": {name: "<StartedAt> <Running>"}, "health": {name: status}} (docker inspect, at most 30 s)
    $res = Nat 30 'inspect the services' (@('inspect', '--format', '{{.Name}}|{{.State.StartedAt}}|{{.State.Running}}|{{if .State.Health}}{{.State.Health.Status}}{{end}}') + $services)
    $st = [ordered]@{}; $he = [ordered]@{}
    foreach ($l in @($res.Lines)) { $p = "$l".Split('|'); if ($p.Count -ge 4) { $n = $p[0].TrimStart('/'); $st[$n] = "$($p[1]) $($p[2])"; $he[$n] = $p[3] } }
    $o = [ordered]@{ t = (Get-Date).ToString('yyyy-MM-ddTHH:mm:ss.fff'); state = $st; health = $he }
    Add-Content "$base`_services.jsonl" ($o | ConvertTo-Json -Compress -Depth 4) -Encoding ascii
    return $o
}
function Demo-Tags { return @(Get-ChildItem -Path 'out\demo' -Filter 'demo_*_events.txt' -ErrorAction SilentlyContinue | ForEach-Object { if ($_.Name -match '^demo_(\d{8}-\d{6})_events\.txt$') { $Matches[1] } }) }
function Start-DemoRun([string]$label, [string[]]$more) {
    $p = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$base`_$label`_out.txt" -RedirectStandardError "$base`_$label`_err.txt" `
        -ArgumentList (@('-NoProfile', '-File', 'scripts\demo-run.ps1') + $more)
    $null = $p.Handle
    Say "demo-run started ($label, process $($p.Id), arguments: $($more -join ' '))"
    return $p
}
function Wait-NewTag($proc, [string[]]$known, [int]$sec) {
    $t = Get-Date
    while (((Get-Date) - $t).TotalSeconds -lt $sec) {
        $new = @(Demo-Tags | Where-Object { $known -notcontains $_ })
        if ($new.Count) { return ($new | Sort-Object | Select-Object -Last 1) }
        if ($proc.HasExited) { return $null }
        Start-Sleep -Seconds 1
    }
    Say "TIMEOUT after $sec s: the tag of the demo run"
    return $null
}
function Wait-Exit($proc, [int]$sec, [string]$what) {
    if ($proc.WaitForExit($sec * 1000)) { return $proc.ExitCode }
    Say "TIMEOUT after $sec s: $what; the process and its children are ended"
    Stop-ProcessTree $proc.Id
    return 124
}
function Summary-Of([string]$tag) { try { return Get-Content "out\demo\demo_$tag`_summary.json" -Raw | ConvertFrom-Json } catch { return $null } }
function Events-Lines([string]$tag, [string]$pattern) { return @(Read-Shared "out\demo\demo_$tag`_events.txt" | Where-Object { $_ -match $pattern }) }
function Log-Errors([string]$tag) {
    # the first lines of the job and producer logs that name an error (what ended, with which message)
    $o = [ordered]@{}
    foreach ($f in 'uc1_err', 'uc1_out', 'uc4_err', 'uc4_out', 'producer_wave_err', 'producer_wave_out', 'producer_cat_err', 'producer_cat_out') {
        $lines = @(Read-Shared "out\demo\demo_$tag`_$f.txt" | Where-Object { $_ -match '(?i)exception|error|failed|timed? ?out|disconnect|terminat' -and $_ -notmatch 'ERROR StatusLogger' })
        $o[$f] = [ordered]@{ count = $lines.Count; first = @($lines | Select-Object -First 4 | ForEach-Object { if ($_.Length -gt 300) { $_.Substring(0, 300) } else { $_ } }) }
    }
    return $o
}
function Leftovers([string]$tag, [string]$label) {
    $c = Nat 30 'docker ps -a' @('ps', '-a', '--no-trunc', '--format', '{{.Names}}|{{.Image}}|{{.Command}}')
    Write-Text "$base`_$label`_containers.txt" $c.Lines
    $procs = @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue | Where-Object { $_.CommandLine -and $_.CommandLine -like "*$tag*" } | ForEach-Object { "$($_.ProcessId)|$($_.CommandLine)" })
    Write-Text "$base`_$label`_processes.txt" $procs
    $l = Nat 60 'p8j_lib leftovers' @('-B', 'scripts\p8j_lib.py', 'leftovers', '--tag', $tag, '--containers', "$base`_$label`_containers.txt", '--processes', "$base`_$label`_processes.txt") $py
    try { return (($l.Lines -join '') | ConvertFrom-Json) } catch { return $null }
}
function Topic-Scan([string[]]$topics, [string]$label) {
    $f = "$(Split-Path -Leaf $base)_$label`_topics.json"
    $res = Nat 600 'scan the demo topics' (@('run', '--rm', '--name', "seismic-p8jscan-$stamp", '--network', 'seismic_default', '--memory', '256m', '-v', "$root\scripts:/s:ro", '-v', "$root\out\p8j:/o",
            'seismic-replay:1', 'python', '/s/p8j_topics.py', '--out', "/o/$f", '--max-seconds', '240') + $topics)
    if ($res.TimedOut) { $null = Nat 30 'remove the scan container' @('rm', '-f', "seismic-p8jscan-$stamp") }
    try { return Get-Content "out\p8j\$f" -Raw | ConvertFrom-Json } catch { return $null }
}
function Topics-Of([string]$tag) { return @("p6.demo-$tag.waveform.chunks", "p6.demo-$tag.catalog.feed", "p6.demo-$tag.triggers") }

Say "p8j drill '$Drill' (harness $stamp); log $logFile"
$foreign = @((Nat 60 'docker ps' @('ps', '--format', '{{.Names}} {{.Image}}')).Lines | Where-Object { $_ -and $_ -notmatch '^seismic-' })
Say "foreign containers running (listed, never touched): $($foreign.Count) [$($foreign -join '; ')]"
$R.foreign_containers = $foreign

# ================================================================================================ drill 1: Kafka restart during the live part
if ($Drill -eq 'kafka') {
    Expect @(
        'demo-run starts as in 8i; after the first M7.1 TRIGGER_ON reaches the follower, seismic-kafka-1 is restarted once (docker restart, about 4 s to stop as at every compose stop, then the log recovery of 22 to 35 s seen in 8g: healthy after about 30 to 60 s)',
        'the producers (confluent-kafka, idempotent, message timeout 300 s) buffer and resend: no message lost, no duplicate in the waveform and catalog topics',
        'UC1 and the UC2+UC4 job (Spark Kafka source and sink) retry inside their client timeouts and continue without ending; no manual restart is needed',
        'demo-run marks the restart as the guard ''a service restarted'' and exits 1; with -TolerateRestart seismic-kafka-1 that is the only accepted reason',
        'the Kafka follower of the live view probably ends during the outage (its offset request falls back to get_watermark_offsets, which raises when no broker answers): the view then shows no further trigger lines; demo-run does not depend on it after the warm-up',
        'after everything is consumed the 4 tables equal run B (fields excluded as in 8i); station_health equal apart from arrival fields (mean_delay_ms, possibly duplicates and chunks_too_late); no duplicate row',
        'the trigger topic may hold duplicate messages if a Spark task of UC1 was retried (at-least-once sink); whether such duplicates reach a table is checked by the duplicate-row count')
    if ($TolerateRestart -and $TolerateRestart -ne 'seismic-kafka-1') { Say "REFUSED: -TolerateRestart may only name the service this drill restarts (seismic-kafka-1)"; exit 2 }
    $known = Demo-Tags
    $null = Service-Sample
    $t0 = Stamp 'demo_run_start'
    $proc = Start-DemoRun 'demorun' @()
    $tag = Wait-NewTag $proc $known 1900
    if (-not $tag) { Say 'no demo tag appeared: the drill cannot go on'; $R.observed.demo_run_exit = (Wait-Exit $proc 60 'demo-run'); Save; exit 1 }
    $R.tag = $tag; Say "demo tag $tag"
    $follow = "out\demo\demo_$tag`_follow.jsonl"
    $tTrig = $null; $issued = 0; $tRestart0 = $null; $tRestart1 = $null; $tHealthy = $null; $startedBefore = $null; $lastSample = Get-Date '2000-01-01'
    $deadline = (Get-Date).AddSeconds($TriggerWaitSec)
    while (-not $proc.HasExited -and (Get-Date) -lt $deadline) {
        if (((Get-Date) - $lastSample).TotalSeconds -ge 2) { $s = Service-Sample; $lastSample = Get-Date; if (-not $startedBefore) { $startedBefore = $s.state['seismic-kafka-1'] } }
        if (-not $tTrig) {
            $o = Nat 30 'p8j_lib first-m71' @('-B', 'scripts\p8j_lib.py', 'first-m71', '--follow', $follow) $py
            if ($o.Exit -eq 0 -and ($o.Lines -join '').Trim()) {
                $tTrig = Stamp 'first_m71_trigger_seen'
                $R.observed.first_m71_trigger_follower_ms = [long](($o.Lines -join '').Trim())
                Say 'first M7.1 TRIGGER_ON received by the follower: restarting seismic-kafka-1 (docker restart, once)'
                $startedBefore = (Service-Sample).state['seismic-kafka-1']
                $tRestart0 = Stamp 'restart_command_start'
                $rr = Nat 120 'docker restart seismic-kafka-1' @('restart', 'seismic-kafka-1')
                $tRestart1 = Stamp 'restart_command_end'
                $issued = 1
                $R.observed.restart_command = [ordered]@{ exit = $rr.Exit; timed_out = $rr.TimedOut; seconds = (Secs $tRestart0 $tRestart1); output = @($rr.Lines) }
                Say "docker restart returned exit $($rr.Exit) after $(Secs $tRestart0 $tRestart1) s"
                $hd = (Get-Date).AddSeconds($HealthyWaitSec)
                while ((Get-Date) -lt $hd) {
                    $s = Service-Sample; $lastSample = Get-Date
                    if ($s.health['seismic-kafka-1'] -eq 'healthy' -and $s.state['seismic-kafka-1'] -ne $startedBefore) { $tHealthy = Stamp 'kafka_healthy_again'; break }
                    Start-Sleep -Milliseconds 1000
                }
                if ($tHealthy) { Say "seismic-kafka-1 healthy again $(Secs $tRestart0 $tHealthy) s after the restart command" } else { Say "TIMEOUT after $HealthyWaitSec s: seismic-kafka-1 not healthy again (the demo run goes on under its own limits)" }
            }
        }
        Start-Sleep -Milliseconds 700
    }
    if (-not $tTrig) { Say "no M7.1 trigger reached the follower (demo-run exited: $($proc.HasExited)); no restart was issued" }
    while (-not $proc.HasExited) { if ((Get-Date) -gt $t0.AddSeconds($DemoRunTimeoutSec)) { break }; $null = Service-Sample; Start-Sleep -Seconds 2 }
    $rc = Wait-Exit $proc 5 'demo-run'
    $tEnd = Stamp 'demo_run_end'
    $R.observed.demo_run_exit = $rc
    Say "demo-run exited with $rc after $(Secs $t0 $tEnd) s"
    $sum = Summary-Of $tag
    $R.observed.demo_run = [ordered]@{ completed = $sum.completed; aborted = $sum.aborted; abort_reason = $sum.abort_reason; guards_fired = $sum.guards_fired; uc1_exit = $sum.uc1_exit; uc4_exit = $sum.uc4_exit
        messages_waveform = $sum.messages_waveform; messages_catalog = $sum.messages_catalog; comparison_8g = $sum.comparison_8g; warmup_before_m71 = $sum.warmup_before_m71; oom_events = $sum.oom_events
        seis_topics_after = $sum.seis_topics_after; memory_peaks_mib = $sum.memory_peaks_mib; times = $sum.times; service_state_lines = @(Events-Lines $tag 'SERVICE STATE|STOPPED|TIMEOUT|RESULT') }
    if ($tHealthy) {
        $ms = [DateTimeOffset]::new($tHealthy).ToUnixTimeMilliseconds()
        $a = Nat 30 'p8j_lib after' @('-B', 'scripts\p8j_lib.py', 'after', '--follow', $follow, '--t-ms', "$ms") $py
        try { $R.observed.first_output_after_healthy = ($a.Lines -join '') | ConvertFrom-Json } catch { }
        $ms0 = [DateTimeOffset]::new($tRestart0).ToUnixTimeMilliseconds()
        $a0 = Nat 30 'p8j_lib after' @('-B', 'scripts\p8j_lib.py', 'after', '--follow', $follow, '--t-ms', "$ms0") $py
        try { $R.observed.first_output_after_restart_command = ($a0.Lines -join '') | ConvertFrom-Json } catch { }
    }
    $R.observed.kafka = [ordered]@{ restart_issued = $issued; restart_to_healthy_s = (Secs $tRestart0 $tHealthy); started_before = $startedBefore }
    $R.observed.log_errors = Log-Errors $tag
    $rs = Nat 30 'p8j_lib restarts' @('-B', 'scripts\p8j_lib.py', 'restarts', '--samples', "$base`_services.jsonl") $py
    try { $R.observed.restarts_seen = ($rs.Lines -join '') | ConvertFrom-Json } catch { }
    $vr = Nat 30 'p8j_lib verdict-restart' @('-B', 'scripts\p8j_lib.py', 'verdict-restart', '--summary', "out\demo\demo_$tag`_summary.json", '--samples', "$base`_services.jsonl", '--tolerate', $TolerateRestart, '--issued', "$issued") $py
    try { $R.observed.verdict_restart = ($vr.Lines -join '') | ConvertFrom-Json } catch { }
    $cmp = Nat 300 'p8j_lib compare' @('-B', 'scripts\p8j_lib.py', 'compare', '--ref', "out\demo\demo_$ReferenceTag`_final_dump.txt", '--drill', "out\demo\demo_$tag`_final_dump.txt", '--out', "$base`_compare.json") $py
    try { $R.observed.compare_with_reference = ($cmp.Lines -join '') | ConvertFrom-Json } catch { }
    Say "rows against run ${ReferenceTag}: $($cmp.Lines -join '')"
    $scan = Topic-Scan ((Topics-Of $tag) + (Topics-Of $ReferenceTag)) 'scan'
    $R.observed.topics = $scan
    if ($scan) { foreach ($p in $scan.PSObject.Properties) { Say ("topic {0}: {1} messages, {2} distinct, {3} duplicates, complete {4}" -f $p.Name, $p.Value.messages, $p.Value.distinct, $p.Value.duplicates, $p.Value.complete) } }
    $R.observed.leftovers = Leftovers $tag 'after'
    $R.accepted = [bool]($R.observed.verdict_restart.accepted -and $R.observed.compare_with_reference.ok -and $R.observed.leftovers.none_left)
}

# ================================================================================================ drill 3: the demo is aborted in the middle
if ($Drill -eq 'abort') {
    Expect @(
        "demo-run with -Uc1LimitMiB $AbortUc1LimitMiB starts as in 8i; UC1 crosses $AbortUc1LimitMiB MiB after both jobs run (8i: about 470 MiB at JOBS READY, 1,000 MiB near the wall zero)",
        'the guard fires while waiting for the producers: STOPPED, the demo run <tag> is aborted: UC1 memory guard: <n> MiB, more than 1000 MiB, while waiting for the producers; exit code 1',
        'Stop-All kills the producers, UC1, UC2+UC4 and the follower of this run and ends its host processes; no container or process of the tag is left; NameNode, DataNode and Kafka keep running and do not restart',
        'demo-run again with its defaults and no cleanup: demo-start is safe to run twice (READY within about 40 s), a new tag, completed, exit 0; its 5 tables equal run B apart from the fields excluded in 8i')
    $known = Demo-Tags
    $s0 = Service-Sample
    $t0 = Stamp 'abort_run_start'
    $proc = Start-DemoRun 'abortrun' @('-Uc1LimitMiB', "$AbortUc1LimitMiB")
    $tag = Wait-NewTag $proc $known 1900
    $R.abort_tag = $tag
    $rc = Wait-Exit $proc $DemoRunTimeoutSec 'demo-run (abort)'
    $t1 = Stamp 'abort_run_end'
    Say "demo-run (UC1 limit $AbortUc1LimitMiB MiB) exited with $rc after $(Secs $t0 $t1) s; tag $tag"
    $sum = if ($tag) { Summary-Of $tag } else { $null }
    $R.observed.abort_run = [ordered]@{ exit = $rc; aborted = $sum.aborted; abort_reason = $sum.abort_reason; guards_fired = $sum.guards_fired; stopped_containers = $sum.stopped_containers
        forced_host_processes = $sum.forced_host_processes; containers_left = $sum.containers_left; times = $sum.times; lines = @(if ($tag) { Events-Lines $tag 'STOPPED|stopped this run|TIMEOUT|JOBS READY|GO:' }) }
    Start-Sleep -Seconds 15
    if ($tag) { $R.observed.leftovers_after_abort = Leftovers $tag 'abort' }
    $s1 = Service-Sample
    $R.observed.services_before = $s0.state; $R.observed.services_after_abort = $s1.state
    $R.observed.services_unchanged = (($s0.state | ConvertTo-Json -Compress) -eq ($s1.state | ConvertTo-Json -Compress))
    Say "after the abort: leftovers $($R.observed.leftovers_after_abort | ConvertTo-Json -Compress); services unchanged and running: $($R.observed.services_unchanged)"
    $known = Demo-Tags
    $t2 = Stamp 'rerun_start'
    $proc2 = Start-DemoRun 'rerun' @()
    $tag2 = Wait-NewTag $proc2 $known 1900
    $R.rerun_tag = $tag2
    $rc2 = Wait-Exit $proc2 $DemoRunTimeoutSec 'demo-run (again)'
    $t3 = Stamp 'rerun_end'
    Say "demo-run again exited with $rc2 after $(Secs $t2 $t3) s; tag $tag2"
    $sum2 = if ($tag2) { Summary-Of $tag2 } else { $null }
    $R.observed.rerun = [ordered]@{ exit = $rc2; completed = $sum2.completed; guards_fired = $sum2.guards_fired; start_to_ready_s = $sum2.start_to_ready_s; comparison_8g = $sum2.comparison_8g
        warmup_before_m71 = $sum2.warmup_before_m71; memory_peaks_mib = $sum2.memory_peaks_mib; times = $sum2.times }
    if ($tag2) {
        $cmp = Nat 300 'demo_lib compare' @('-B', 'scripts\demo_lib.py', 'compare', '--a', "out\demo\demo_$ReferenceTag`_final_dump.txt", '--b', "out\demo\demo_$tag2`_final_dump.txt", '--out', "$base`_compare.json") $py
        $R.observed.compare_with_reference = [ordered]@{ exit = $cmp.Exit; result = ($cmp.Lines -join '') }
        Say "rows against run ${ReferenceTag}: $($cmp.Lines -join '')"
        $R.observed.leftovers_after_rerun = Leftovers $tag2 'rerun'
    }
    $R.accepted = [bool]($rc -eq 1 -and $sum.aborted -and "$($sum.abort_reason)" -like 'UC1 memory guard*' -and $R.observed.leftovers_after_abort.none_left -and $R.observed.services_unchanged -and
                         $rc2 -eq 0 -and $sum2.completed -and $cmp.Exit -eq 0)
}

# ================================================================================================ drill 2: Hive unavailable
if ($Drill -eq 'hive') {
    if (-not $ServeTag -or -not $SecondTag) { Say 'REFUSED: -ServeTag (a completed run) and -SecondTag (a run whose Hive part has not run) are needed'; exit 2 }
    Expect @(
        "demo-hive -Tag $ServeTag starts the metastore and HiveServer2 (about 65 s) and completes with exit 0; the evidence query and the counts answer",
        'docker kill seismic-hiveserver2-1: the container stops at once and stays stopped (no restart policy in the compose files)',
        'the same query through scripts\hive.ps1 fails within seconds with a non-zero exit code; hive.ps1 drops stderr, so the operator sees no error text (a weakness to report if so)',
        "demo-hive -Tag $ServeTag again is refused at once with exit 2 ('ran before'): a served tag cannot be served again (the runbook fallback names demo-hive -Tag <earlier run>)",
        "demo-hive -Tag $SecondTag does NOT fail: its demo-start finds HiveServer2 stopped, starts it (compose start) and waits for healthy, then completes with exit 0",
        'so the recovery is demo-start (documented: safe to run twice), run by demo-hive itself; the same query then answers with the same result, the row counts are equal, the HDFS files are unchanged')
    $q = "out\demo\demo_$ServeTag`_evidence.sql"; $qc = "out\demo\demo_$ServeTag`_counts.sql"
    function Query([string]$file, [string]$fmt, [string]$label) {
        $t = Get-Date
        $res = Invoke-Bounded -Command "$PSScriptRoot\hive.ps1" -Arguments @('-File', $file, '-Format', $fmt) -TimeoutSec $QueryTimeoutSec -What "hive.ps1 $label"
        $o = [ordered]@{ exit = $res.Exit; timed_out = $res.TimedOut; seconds = (Secs $t (Get-Date)); lines = @($res.Lines | Where-Object { "$_".Trim() }) }
        if ($res.TimedOut) { Say "TIMEOUT after $QueryTimeoutSec s: hive.ps1 $label"; $null = Nat 30 'remove the hive client' @('rm', '-f', 'seismic-hiveclient') }
        Say ("query {0}: exit {1}, {2} s, {3} line(s){4}" -f $label, $o.exit, $o.seconds, $o.lines.Count, $(if ($o.lines.Count) { ': ' + (($o.lines | Select-Object -First 3) -join ' / ') } else { '' }))
        return $o
    }
    function Hdfs-Listing([string]$label) {
        $res = Invoke-Bounded -Command "$PSScriptRoot\hdfs-client.ps1" -Arguments @('-Command', "hdfs dfs -ls -R /spike/demo/$ServeTag/out") -TimeoutSec 300 -What "HDFS listing $label"
        Write-Text "$base`_hdfs_$label.txt" $res.Lines
        # files only: size and path (the modification time is in the listing too and must not change either)
        return @($res.Lines | Where-Object { "$_" -match '^-' } | ForEach-Object { $f = "$_" -split '\s+'; "$($f[4]) $($f[5]) $($f[6]) $($f[7])" } | Sort-Object)
    }
    # step 1: demo-hive for the completed run, the good results
    $t0 = Stamp 'serve_start'
    $r1 = Invoke-Bounded -Command "$PSScriptRoot\demo-hive.ps1" -Arguments @('-Tag', $ServeTag) -TimeoutSec $DemoHiveTimeoutSec -What "demo-hive -Tag $ServeTag"
    $t1 = Stamp 'serve_end'
    Write-Text "$base`_serve_out.txt" $r1.Lines
    $R.observed.serve = [ordered]@{ exit = $r1.Exit; timed_out = $r1.TimedOut; seconds = (Secs $t0 $t1); result_line = @($r1.Lines | Where-Object { "$_" -match 'RESULT|STOPPED|REFUSED' }) }
    Say "demo-hive -Tag $ServeTag exit $($r1.Exit) after $(Secs $t0 $t1) s"
    if ($r1.Exit -ne 0) { Say 'the serving layer did not start: the drill cannot go on'; Save; exit 1 }
    $before = Query $q 'table' 'evidence (before)'
    $countsBefore = Query $qc 'tsv2' 'counts (before)'
    $lsBefore = Hdfs-Listing 'before'
    # step 2: kill HiveServer2, the same query, demo-hive again
    $tk = Stamp 'kill'
    $k = Nat 60 'docker kill seismic-hiveserver2-1' @('kill', 'seismic-hiveserver2-1')
    $R.observed.kill = [ordered]@{ exit = $k.Exit; output = @($k.Lines) }
    $st = Nat 30 'inspect HiveServer2' @('inspect', '--format', '{{.State.Status}} {{.State.ExitCode}} {{.State.StartedAt}}', 'seismic-hiveserver2-1')
    $R.observed.hiveserver2_after_kill = ($st.Lines -join ' ')
    Say "HiveServer2 killed (exit $($k.Exit)); state: $($R.observed.hiveserver2_after_kill)"
    $R.observed.query_while_down = Query $q 'table' 'evidence (HiveServer2 killed)'
    $t2 = Get-Date
    $r2 = Invoke-Bounded -Command "$PSScriptRoot\demo-hive.ps1" -Arguments @('-Tag', $ServeTag) -TimeoutSec $DemoHiveTimeoutSec -What "demo-hive -Tag $ServeTag (again)"
    $R.observed.serve_again_same_tag = [ordered]@{ exit = $r2.Exit; timed_out = $r2.TimedOut; seconds = (Secs $t2 (Get-Date)); lines = @($r2.Lines | Select-Object -Last 3) }
    Say "demo-hive -Tag $ServeTag again: exit $($r2.Exit): $(@($r2.Lines | Select-Object -Last 1))"
    $st = Nat 30 'inspect HiveServer2' @('inspect', '--format', '{{.State.Status}}', 'seismic-hiveserver2-1')
    Say "HiveServer2 state now: $($st.Lines -join ' ')"
    # step 3: demo-hive for a run not served yet, while HiveServer2 is down
    $t3 = Stamp 'second_serve_start'
    $r3 = Invoke-Bounded -Command "$PSScriptRoot\demo-hive.ps1" -Arguments @('-Tag', $SecondTag) -TimeoutSec $DemoHiveTimeoutSec -What "demo-hive -Tag $SecondTag"
    $t4 = Stamp 'second_serve_end'
    Write-Text "$base`_second_serve_out.txt" $r3.Lines
    $R.observed.serve_second_tag = [ordered]@{ exit = $r3.Exit; timed_out = $r3.TimedOut; seconds = (Secs $t3 $t4); lines = @($r3.Lines | Where-Object { "$_" -match 'RESULT|STOPPED|REFUSED|READY|hive ' } | Select-Object -First 12) }
    Say "demo-hive -Tag $SecondTag (HiveServer2 killed before it): exit $($r3.Exit) after $(Secs $t3 $t4) s"
    # step 4: if HiveServer2 is still not healthy, the documented recovery: demo-start (safe to run twice)
    $h = Nat 30 'inspect HiveServer2' @('inspect', '--format', '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}', 'seismic-hiveserver2-1')
    $R.observed.hiveserver2_before_recovery = ($h.Lines -join ' ')
    if (($h.Lines -join ' ') -notmatch 'running healthy') {
        $t5 = Stamp 'recovery_start'
        $rr = Invoke-Bounded -Command "$PSScriptRoot\demo-start.ps1" -Arguments @() -TimeoutSec 1800 -What 'demo-start (recovery)'
        $R.observed.recovery = [ordered]@{ command = '.\scripts\demo-start.ps1'; exit = $rr.Exit; seconds = (Secs $t5 (Get-Date)); last = @($rr.Lines | Select-Object -Last 2) }
        Say "recovery with demo-start: exit $($rr.Exit) after $($R.observed.recovery.seconds) s"
    } else { $R.observed.recovery = [ordered]@{ command = "none needed: demo-hive -Tag $SecondTag started HiveServer2 (its demo-start)" } }
    # step 5: the same query until it answers
    $tq = Get-Date; $after = $null
    while (((Get-Date) - $tq).TotalSeconds -lt $RecoverWaitSec) {
        $after = Query $q 'table' 'evidence (after recovery)'
        if ($after.exit -eq 0 -and $after.lines.Count) { break }
        Start-Sleep -Seconds 10
    }
    $tA = Stamp 'query_answers_again'
    $countsAfter = Query $qc 'tsv2' 'counts (after recovery)'
    $lsAfter = Hdfs-Listing 'after'
    $R.observed.kill_to_answer_s = (Secs $tk $tA)
    $R.observed.second_serve_start_to_answer_s = (Secs $t3 $tA)
    $R.observed.same_query_result = (($before.lines -join "`n") -eq ($after.lines -join "`n")) -and $before.lines.Count -gt 0
    # per table name, independent of the row order (the counts query has no ORDER BY; 8j drill 2 first compared the text in order)
    Write-Text "$base`_counts_before.txt" $countsBefore.lines; Write-Text "$base`_counts_after.txt" $countsAfter.lines
    $cc = Nat 60 'p8j_lib compare-counts' @('-B', 'scripts\p8j_lib.py', 'compare-counts', '--before', "$base`_counts_before.txt", '--after', "$base`_counts_after.txt") $py
    try { $R.observed.counts_comparison = ($cc.Lines -join '') | ConvertFrom-Json } catch { }
    $R.observed.same_counts = ($cc.Exit -eq 0)
    $R.observed.hdfs_unchanged = (($lsBefore -join "`n") -eq ($lsAfter -join "`n")) -and $lsBefore.Count -gt 0
    $R.observed.hdfs_files = $lsBefore.Count
    $R.observed.before = $before; $R.observed.after = $after; $R.observed.counts_before = $countsBefore; $R.observed.counts_after = $countsAfter
    Say ("same query result: {0}; same counts: {1}; HDFS files of {2} unchanged: {3} ({4} entries); kill to the answer {5} s" -f $R.observed.same_query_result, $R.observed.same_counts, $ServeTag, $R.observed.hdfs_unchanged, $lsBefore.Count, $R.observed.kill_to_answer_s)
    $R.accepted = [bool]($R.observed.same_query_result -and $R.observed.same_counts -and $R.observed.hdfs_unchanged -and $r3.Exit -eq 0 -and
                         $R.observed.query_while_down.exit -ne 0 -and -not $R.observed.query_while_down.timed_out)
}

Save
Say ("DRILL {0}: {1}; result {2}" -f $Drill, $(if ($R.accepted) { 'ACCEPTED by its checks' } else { 'NOT accepted, see the result' }), "$base`_result.json")
exit $(if ($R.accepted) { 0 } else { 1 })
