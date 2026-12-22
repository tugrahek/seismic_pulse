# Phase 7g: Experiment 1 (live against bounded, 4 days of 40 stations) and Experiment 6 (one experiment_runs row per run), into /seismic. One stage per call, one session
# per call (prerequisites, guards, /seismic listing before and after, compose stop at the end). Run ids p7-exp1-<MMDD>-live / -bounded for a day and
# p7-exp1-uc3-live / -bounded for UC3 (the whole catalog feed once); topics p6.p7g-<Tag>-<MMDD>.* (scratch); checkpoints and staging below /spike/phase7.
#   -Kind live    the live session of one day (-Day, 40 stations) at --speed max: both producers, UC1 and the UC2+UC4 job live at the same time (run id
#                 ...-live, into /seismic/live and /seismic/side), then finalize_run of the live run. It ends by writing the offsets of its topics
#   -Kind bounded the bounded session of the same day, a session of its own after the live session has finished (7g revision: the bounded UC1 behind a live run in one
#                 session reached 1,907 MiB, alone in a fresh container 1,758): the same topics bounded (UC1, then UC2+UC4, run id ...-bounded, into
#                 /seismic/bounded), finalize_run. It stops at the start unless the live session of the day is done and its topics are as it left them
#   -Kind uc3     UC3 over the whole catalog feed p5.catalog-d1.feed (read only, 797,911 messages): live backtest, finalize_run, bounded backtest, finalize_run
#   -Kind serve   no Spark job. The export of /seismic once (unless -SkipExport), the /seismic listing diff over the whole experiment (append only: only p7-exp1-*
#                 files may be new, every older file has the same size, time and HDFS checksum), HiveServer2 and the metastore started now, partitions registered
#                 in batches (hive.msck.repair.batch.size, -MsckBatch) and judged by the count (scripts/p7g_hive.py), Hive counts per run id against the export,
#                 their raw cgroup files, reconcile.py per day and for UC3, the course scorer per run id
#   -Kind smoke   all three on a scratch root (p7-smk-* run ids, /spike/phase7/p7g-smoke-<Tag>/seismic, scratch Hive tables), a short window (-SmokeFrom,
#                 -SmokeMinutes) and UC3 stopped after 20,000 offsets without a bounded run; /seismic is only listed
# 8d (14-day completion, blocks of whole days driven by scripts/p8d.ps1; every default below is unchanged when none of the new switches is given):
#   -ExpectedMessages N given    the live session stops unless the waveform topic holds exactly N messages after the producer (N derived per day from the files)
#   -LightListing                the /seismic listings before and after the session carry no checksums (list-seismic-light.sh); -FullBefore / -FullAfter keep
#                                the full listing (with checksums) for the first session of a block and for the last one; the diffs then compare the checksum only
#                                where both listings have it (--checksums auto)
#   -PrevListingFile F           the listing the first session of a new tag has to find again (the last full listing of the block before)
#   -MinFreeGB N                 the free space of C: below which the session is not started and, checked every 30 s in every wait, is aborted (Stop-All); 0 (default) keeps the
#                                7g behaviour (only the 8 GB at the start); scripts/p8d.ps1 passes 9
#   -TopicTag G -LiveRunPrefix P  (bounded only) the rerun of the bounded session of a day whose bounded run was aborted: the waveform and catalog topics, their replay logs and
#                                the done marker and topics file of the live session are those of tag G, the bounded run id is <-RunPrefix><MMDD>-bounded (p8b-) and the
#                                experiment_runs row of the live run is looked for as <P><MMDD>-live; checkpoints, staging and the bounded triggers topic are fresh (this tag)
#   -Tiebreak                    (live only) 8d5: the waveform producer is the course producer with the tiebreak of src/replay/waveform_tiebreak.py (run_producer.py --tiebreak): for the day
#                                with duplicate chunks in its source files (2019-07-15); every other day runs the course producer unchanged
#   -PrefixMap 'a..b=p7-exp1b-,c=p7-exp1c-,d..e=p8-' (serve)   the run id prefix of every day, -Uc3Prefix the one of UC3; Hive counts and the whole-experiment diff then cover all of them
# 8e (serve of the 14 days; every default below is unchanged when none of the new switches is given):
#   -ExportTimeoutSec N          (serve) the time-out of the export of /seismic (default 2,400 s, the 7g value; 7g needed 1,115 s for 12,876 files, the 14 days are 20,631); the VM sampler of the
#                                session is lengthened by the same difference
#   -SkipScorer                  (serve) the stage ends after Hive and reconcile: the course scorer is not run in the session (the cluster is stopped when it is scored, scripts/p8e_score.py)
#   -ExportName N                (serve) the folder of the export (out\export\N, subsets out\export\N-sub) instead of the default p7g-exp1 / p7g-<RunPrefix>; the session stops at the start
#                                if that folder or its -sub exists (and -SkipExport is not given); an old export is never deleted
# Guards of 7f (scripts/p7f-guard.ps1): power watchdog and keep-awake, UC1 memory guard (1,900 MiB), OOM scan of every job log, samplers for the length of the
# stage, VM sampler, -ExpectedHead (the commit the session must run on; required), rules hash before and after, no service restart.
# A failure stops the session (Stop-All): the producers and jobs are killed, the /seismic listing is taken, the cluster is stopped (compose stop) and what was
# written stays, marked aborted in the events file. Nothing is repeated and nothing is tuned.
#   .\scripts\p7g.ps1 -Kind live -Day 2019-07-04 -Tag b -RunPrefix p7-exp1b- -ExpectedHead <hash>
param([Parameter(Mandatory)][ValidateSet('live', 'bounded', 'uc3', 'serve', 'smoke', 'diag')][string]$Kind,
      [Parameter(Mandatory)][string]$ExpectedHead,
      [string]$Tag = 'a', [string]$Day = '2019-07-04', [string[]]$Days = @('2019-07-04', '2019-07-05', '2019-07-06', '2019-07-07'),
      [string]$SmokeFrom = '2019-07-06T03:17:00Z', [int]$SmokeMinutes = 5, [int]$LeadSeconds = 300, [int]$MsckBatch = 100, [switch]$SkipExport,
      [string]$RunPrefix = '', [string]$Label = 'd1', [int]$BoundedMaxOffsets = 0,
      [string]$ReuseTag = '', [long]$ExpectedMessages = 4276481, [string]$OtherPrefix = '', [string[]]$OtherPrefixDays = @(), [string]$BaselineListing = '',
      [switch]$LightListing, [switch]$FullBefore, [switch]$FullAfter, [string]$PrevListingFile = '', [string[]]$PrefixMap = @(), [string]$Uc3Prefix = '', [string]$TopicTag = '', [string]$LiveRunPrefix = '',
      [int]$ExportTimeoutSec = 2400, [switch]$SkipScorer, [string]$ExportName = '', [switch]$Tiebreak, [double]$MinFreeGB = 0)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
New-Item -ItemType Directory -Force 'out\p7g' | Out-Null
$py = Join-Path $root '.venv\Scripts\python.exe'
$hdfs = Join-Path $PSScriptRoot 'hdfs-client.ps1'
$rulesHash = '83a631c1e2ae6823a228f4bf08264567c45968c11eba6e773eabe88b00586eb3'
$Days = @($Days | ForEach-Object { $_ -split ',' } | Where-Object { $_ })
$otherDays = @($OtherPrefixDays | ForEach-Object { $_ -split ',' } | Where-Object { $_ })     # powershell -File passes 'a,b' as one string
$smoke = ($Kind -eq 'smoke')
$expectedGiven = $PSBoundParameters.ContainsKey('ExpectedMessages')                # 8d: an explicit count is checked against the topic, the default is only the diag's
$pmap = @($PrefixMap | ForEach-Object { $_ -split ',' } | Where-Object { $_ })       # not assigned to the parameter itself (case-insensitive names, test_p7g_harness)
$lightBefore = $LightListing -and -not $FullBefore; $lightAfter = $LightListing -and -not $FullAfter
$sumMode = if ($LightListing) { 'auto' } else { 'always' }
$prefix = if ($smoke) { 'p7-smk-' } else { 'p7-exp1-' }                          # run ids of this session
if ($RunPrefix) { $prefix = $RunPrefix }                                          # the rerun after the abort of day 1 uses p7-exp1b-
$tp = if ($smoke) { "smk$Tag" } else { $Tag }                                    # topics and logs of the replay
$outRoot = if ($smoke) { "/spike/phase7/p7g-smoke-$Tag/seismic" } else { '/seismic' }
$workBase = "/spike/phase7/p7g-$tp"
$model = '/work/conf/models/eew_magnitude.v1.json'
$sessionName = if ($Kind -in 'live', 'bounded') { "$Kind-" + $Day.Substring(5).Replace('-', '') } elseif ($Kind -eq 'diag') { "diag-$Label" } else { $Kind }
$log = "out\p7g\$Tag-$sessionName"
$prevListing = "out\p7g\$Tag-prev_seismic_after.txt"
$exp = if ($smoke) { "p7g-smk-$Tag" } else { 'p7g-exp1' }
if ($RunPrefix -and -not $smoke) { $exp = 'p7g-' + $RunPrefix.TrimEnd('-') }
if ($ExportName) { $exp = $ExportName }                                         # 8e: a new export folder for the serve of the 14 days (the 7g exports stay)
$services = 'seismic-namenode-1', 'seismic-datanode-1', 'seismic-kafka-1'
$gcOpts = '-Xlog:gc:stdout:uptime -XX:NativeMemoryTracking=summary'
$script:vmMarker = $null; $script:vmProc = $null; $script:job = $null; $script:jobName = $null; $script:sampler = $null; $script:marker = $null
$script:exitCode = 0; $script:uc3Name = $null
$script:cGuardGB = $MinFreeGB; $script:cGuardMin = $null      # 8d3: the C: free space guard of every wait (0 = off)

. (Join-Path $PSScriptRoot 'p6e-watchdog.ps1')
. (Join-Path $PSScriptRoot 'p7f-guard.ps1')
# the events file may be held open by a reader for a moment: a write is tried 25 times, 200 ms apart
function Say([string]$m) {
    $l = '{0:HH:mm:ss} {1}' -f (Get-Date), $m
    Write-Host $l
    for ($i = 0; $i -lt 25; $i++) {
        try { Add-Content "$log`_events.txt" $l -Encoding ascii -ErrorAction Stop; return } catch { Start-Sleep -Milliseconds 200 }
    }
}
function My-Producers {
    $mine = @()
    foreach ($id in @(& docker ps -q --filter 'ancestor=seismic-replay:1')) {
        $cmd = (& docker inspect $id --format '{{.Config.Cmd}}') -join ' '
        if ($cmd -like '*p6.p7g-*') { $mine += $id }
    }
    return $mine
}
function Stop-All([string]$why) {
    Say "STOPPED, session $sessionName (kind $Kind, tag $Tag) is aborted: $why"
    foreach ($id in @(My-Producers)) { & docker kill $id 2>$null | Out-Null; Say "producer container $id killed" }
    foreach ($id in @(& docker ps -q --filter 'name=-p7g-')) { & docker kill $id 2>$null | Out-Null; Say "job container $id killed" }
    if ($script:marker) { New-Item -ItemType File -Force $script:marker | Out-Null }
    if ($script:vmMarker) { New-Item -ItemType File -Force $script:vmMarker | Out-Null }
    # what was written before the stop, for the report (the cluster is still up)
    & $hdfs -Script list-seismic.sh -Out "$log`_abort_seismic_listing.txt" 2>$null
    foreach ($t in @(Topics | Where-Object { $_ -like 'p6.p7g-*' -or $_ -like 'seis.*' })) { Add-Content "$log`_abort_topics.txt" "$t $(End-Offsets $t)" -Encoding ascii }
    & "$PSScriptRoot\compose.ps1" stop *> "$log`_compose_stop.txt"
    Say 'cluster stopped (compose stop); the partial data of this session is aborted, not evidence'
    exit 1
}
function Must([string]$what) { if ($LASTEXITCODE -ne 0) { Stop-All "$what failed (exit $LASTEXITCODE)" } }
# a Java heap or GC-overhead error in the log of any job stops the session; only the new bytes of each log are read
$script:oomPos = @{}
function Find-Oom([string]$what) {
    foreach ($f in @(Get-ChildItem -Path "$log`_*_out.txt", "$log`_*_err.txt" -ErrorAction SilentlyContinue)) {
        $pos = if ($script:oomPos.ContainsKey($f.FullName)) { [long]$script:oomPos[$f.FullName] } else { [long]0 }
        $r = Read-OomScan -Path $f.FullName -Position $pos
        $script:oomPos[$f.FullName] = $r.Position
        if ($r.Found) { Stop-All "OutOfMemoryError or GC overhead in $($f.Name), while waiting for $what" }
    }
}
# the UC1 memory guard: more than 1,900 MiB in the UC1 container stops the session (Get-Uc1GuardVerdict in p7f-guard.ps1)
function Test-Uc1Guard([string]$what) {
    if (-not $script:jobName) { return }
    $usage = (& docker stats --no-stream --format '{{.MemUsage}}' $script:jobName 2>$null | Select-Object -First 1)
    $v = Get-Uc1GuardVerdict -UsageText ([string]$usage)
    if ($v.Abort) { Stop-All "$($v.Reason), while waiting for $what" }
}
# the same for the UC3 container (7h: 1,900 MiB; the UC3 backtests of 7g peaked at 1,842 MiB)
function Test-Uc3Guard([string]$what) {
    if (-not $script:uc3Name) { return }
    $usage = (& docker stats --no-stream --format '{{.MemUsage}}' $script:uc3Name 2>$null | Select-Object -First 1)
    $v = Get-Uc3GuardVerdict -UsageText ([string]$usage)
    if ($v.Abort) { Stop-All "$($v.Reason), while waiting for $what" }
}
# 8d3: C: free space; below the limit of -MinFreeGB the session is aborted (checked every 30 s inside Wait-Until)
function Test-CFreeGuard([string]$what) {
    if ($script:cGuardGB -le 0) { return }
    $v = Get-CFreeVerdict -FreeGB ((Get-PSDrive C).Free / 1GB) -MinGB $script:cGuardGB
    if ($script:cGuardMin -eq $null -or $v.FreeGB -lt $script:cGuardMin) { $script:cGuardMin = $v.FreeGB }
    if ($v.Abort) { Stop-All "$($v.Reason), while waiting for $what" }
}
function Wait-Until([scriptblock]$cond, [int]$timeoutSec, [string]$what) {
    $awake = 0.0; $last = Get-Date; $lastPower = $last; $lastOom = $last; $lastGuard = $last; $lastDisk = $last
    while ($awake -lt $timeoutSec) {
        if (& $cond) { return }
        Start-Sleep -Milliseconds 1000
        $now = Get-Date; $step = ($now - $last).TotalSeconds
        $line = $null
        if (($now - $lastPower).TotalSeconds -ge 30) { $line = Get-PowerLine; $lastPower = $now }
        $verdict = Get-WatchdogVerdict -StepSeconds $step -PowerLine $line
        if (($now - $lastOom).TotalSeconds -ge 30) { $lastOom = $now; Find-Oom $what }
        if (($now - $lastGuard).TotalSeconds -ge 15) { $lastGuard = $now; Test-Uc1Guard $what; Test-Uc3Guard $what }
        if (($now - $lastDisk).TotalSeconds -ge 30) { $lastDisk = $now; Test-CFreeGuard $what }
        if ($null -eq $script:cpuLogged -or ($now - $script:cpuLogged).TotalSeconds -ge 60) { Log-HostCpu }      # 7h: the host CPU in the session log every 60 s
        if ($verdict.Abort) { Stop-All "power watchdog: $($verdict.Reason), while waiting for $what" }
        $awake += $step; $last = $now
    }
    Stop-All "TIMEOUT waiting for $what"
}
function ReadLines([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    $fs = [IO.File]::Open($path, 'Open', 'Read', 'ReadWrite')
    try { $sr = New-Object IO.StreamReader($fs); $t = $sr.ReadToEnd() } finally { $fs.Dispose() }
    return @($t -split "`r?`n")
}
function Batches([string]$path) { return @(ReadLines $path | Where-Object { $_ -like 'BATCH {*' }).Count }
function Consumed([string]$path) {
    $lines = @(ReadLines $path | Where-Object { $_ -like 'BATCH {*' })
    for ($i = $lines.Count - 1; $i -ge 0; $i--) {
        try { $e = ($lines[$i].Substring(6) | ConvertFrom-Json).end | ConvertFrom-Json } catch { continue }
        $sum = 0
        foreach ($topic in $e.PSObject.Properties) { foreach ($p in $topic.Value.PSObject.Properties) { $sum += [long]$p.Value } }
        return $sum
    }
    return 0
}
function Topics { & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list }
function New-Topic([string]$topic) {
    if ((Topics) -contains $topic) { Stop-All "$topic exists: use a new -Tag" }
    & docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic $topic --partitions 1 --replication-factor 1 --config retention.ms=-1 | Out-Null
    Must "create $topic"
}
function End-Offsets([string]$topic) {
    $sum = 0
    foreach ($line in (& docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic $topic)) { $sum += [long]($line.Split(':')[-1]) }
    return $sum
}
function Close-Topic([string]$topic, [string]$label) {
    & "$PSScriptRoot\replay.ps1" feed_uc2 --topic $topic --end-of-input *> "$log`_$label`_eoi.txt"
    Must "end of input on $topic"
}
function Service-State { return @($services | ForEach-Object { "$_ " + (& docker inspect $_ --format '{{.RestartCount}} {{.State.StartedAt}} {{.State.Running}} {{.State.OOMKilled}}') }) }
function Check-Rules([string]$when) {
    $h = (Get-FileHash -LiteralPath 'conf\rules.v1.json' -Algorithm SHA256).Hash.ToLower()
    Say "rules.v1.json SHA-256 $when`: $h"
    if ($h -ne $rulesHash) { Stop-All 'conf/rules.v1.json differs' }
}
function Stage-Seconds([string]$what, [datetime]$since) { Say ("stage {0}: {1} s" -f $what, [math]::Round(((Get-Date) - $since).TotalSeconds)) }
function Start-Sampler([string]$label, [string]$detail, [int]$seconds) {
    $script:marker = "$log`_$label.stop"
    Remove-Item $script:marker -ErrorAction SilentlyContinue
    $a = @('-B', 'scripts\p7c_sample.py', '--out', "$log`_$label`_samples.jsonl", '--marker', $script:marker, '--max-seconds', "$seconds")
    if ($detail) { $a += '--detail', $detail }
    $script:sampler = Start-Process $py -ArgumentList $a -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_$label`_sampler_out.txt" -RedirectStandardError "$log`_$label`_sampler_err.txt"
}
function Stop-Sampler {
    New-Item -ItemType File -Force $script:marker | Out-Null
    Wait-Until { $script:sampler.HasExited } 60 'the sampler to end'
}
# memory and pressure of the Docker VM and the CPU of the host every 5 s (scripts/p7f_vmsample.py; a throwaway container named p7f-vmmon)
function Start-VmMon([int]$seconds) {
    $script:vmMarker = "$log`_vm.stop"
    Remove-Item $script:vmMarker -ErrorAction SilentlyContinue
    $script:vmProc = Start-Process $py -ArgumentList @('-B', 'scripts\p7f_vmsample.py', '--out', "$log`_vm_samples.jsonl", '--marker', $script:vmMarker, '--max-seconds', "$seconds") -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_vm_out.txt" -RedirectStandardError "$log`_vm_err.txt"
    $null = $script:vmProc.Handle
    Say 'VM sampler started (p7f-vmmon)'
}
function Stop-VmMon {
    if ($script:vmMarker) { New-Item -ItemType File -Force $script:vmMarker | Out-Null }
    if ($script:vmProc) { Wait-Until { $script:vmProc.HasExited } 60 'the VM sampler to end' }
}
# a job in its own container; no switch of the configuration is passed: the defaults of the code apply (that is what is measured)
function Start-Spark([string]$container, [string]$driverMemory, [string[]]$arguments, [string]$label, [string]$javaOpts) {
    $env:SPARK_RUN_NAME = $container; $env:SPARK_DRIVER_MEMORY = $driverMemory; $env:SPARK_EXTRA_JAVA_OPTIONS = $javaOpts
    $p = Start-Process powershell -ArgumentList (@('-NoProfile', '-File', 'scripts\spark-submit.ps1') + $arguments) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$log`_$label`_out.txt" -RedirectStandardError "$log`_$label`_err.txt"
    $null = $p.Handle
    $env:SPARK_RUN_NAME = $null; $env:SPARK_DRIVER_MEMORY = $null; $env:SPARK_EXTRA_JAVA_OPTIONS = $null
    Say "$label started (container $container)"
    return $p
}
function Start-Uc1([string]$container, [string]$label, [string[]]$arguments) {
    $script:jobName = $container
    $script:job = Start-Spark $container '' (@('uc1_triggers') + $arguments) $label $gcOpts   # '' = the default of spark-submit.ps1 (640m for UC1)
    return $script:job
}
function Spark-Job([string]$label, [string]$container, [string[]]$arguments, [int]$timeoutSec) {
    $t = Get-Date
    $p = Start-Spark $container '1024m' $arguments $label ''
    if ($container -like 'seismic-uc3-*') { $script:uc3Name = $container }
    Wait-Until { $p.HasExited } $timeoutSec "$label to finish"
    $script:uc3Name = $null
    Say "$label exit $($p.ExitCode)"
    Stage-Seconds $label $t
    if ($p.ExitCode -ne 0) { Stop-All "$label failed" }
}
function Start-Hive {
    & "$PSScriptRoot\compose.ps1" start metastore hiveserver2 *> "$log`_hive_start.txt"; Must 'compose start of the Hive services'
    Wait-Until { (& docker inspect seismic-hiveserver2-1 --format '{{.State.Health.Status}}' 2>$null) -eq 'healthy' } 600 'HiveServer2 to be healthy'
    Say 'Hive services are healthy'
}
function Cgroup([string]$container, [string]$label) {
    $o = foreach ($f in 'memory.current', 'memory.peak', 'memory.max', 'memory.events') { "== $f"; & docker exec $container cat "/sys/fs/cgroup/$f" }
    $o | Set-Content "$log`_cgroup_$label.txt" -Encoding ascii
}
function Seismic-Listing([string]$file, [switch]$Light) {
    $script = if ($Light) { 'list-seismic-light.sh' } else { 'list-seismic.sh' }
    $t = Get-Date
    & $hdfs -Script $script -Out $file; Must "listing of /seismic ($file)"
    if ($LightListing) { Say ("listing {0} ({1}): {2} s" -f $file, $(if ($Light) { 'light, no checksums' } else { 'full, with checksums' }), [math]::Round(((Get-Date) - $t).TotalSeconds)) }
}
# the diff of two listings of /seismic (scripts/p7g_listing_diff.py): nothing removed or changed, new files only of the given prefix
function Listing-Diff([string]$before, [string]$after, [string]$newPrefix, [string]$outFile) {
    $line = & $py -B scripts\p7g_listing_diff.py --before $before --after $after --new-prefix $newPrefix --out $outFile --checksums $sumMode
    $rc = $LASTEXITCODE
    Say "/seismic listing diff ($before -> $after, new prefix $newPrefix) exit ${rc}: $line"
    return @{ rc = $rc; json = ($line | ConvertFrom-Json) }
}
# ---------------------------------------------------------------------------------------------- one day: the live part, the bounded part, or both (smoke)
# -stage live / bounded: one part, the session of that kind; both: the smoke, which runs the two parts in one session.
function Stage-Stats([string]$label) {
    $o = & $py -B scripts\p7g_session_stats.py --samples "$log`_$label`_samples.jsonl" --uc1-out "$log`_$label`_out.txt"
    Say "session figures $label`: $o"
}
function Run-Day([string]$d, [string]$start, [string]$end, [string]$minTotal, [string]$stage = 'both') {
    $mmdd = $d.Substring(5).Replace('-', '')
    $script:wave = "p6.p7g-$tp-$mmdd.waveform.chunks"; $script:catalog = "p6.p7g-$tp-$mmdd.catalog.feed"
    $script:waveLog = "p7g_${tp}_${mmdd}_wave_log.jsonl"; $script:catLog = "p7g_${tp}_${mmdd}_cat_log.jsonl"
    if ($TopicTag) {      # 8d4: the rerun of a bounded session reads the topics (and the replay logs) of the tag of the live session
        $script:wave = "p6.p7g-$TopicTag-$mmdd.waveform.chunks"; $script:catalog = "p6.p7g-$TopicTag-$mmdd.catalog.feed"
        $script:waveLog = "p7g_${TopicTag}_${mmdd}_wave_log.jsonl"; $script:catLog = "p7g_${TopicTag}_${mmdd}_cat_log.jsonl"
    }
    $script:work = "$workBase/$mmdd"
    $liveRun = "$prefix$mmdd-live"; $boundedRun = "$prefix$mmdd-bounded"
    if ($LiveRunPrefix) { $liveRun = "$LiveRunPrefix$mmdd-live" }          # 8d4: the live run of the rerun of a bounded session has the prefix of the block before
    $catStart = ([DateTime]::Parse($start).ToUniversalTime().AddHours(-2)).ToString('yyyy-MM-ddTHH:mm:ssZ')
    $trigLive = "p6.p7g-$tp-$mmdd.live.triggers"; $trigBounded = "p6.p7g-$tp-$mmdd.bounded.triggers"
    $uc1Live = "seismic-uc1-p7g-$mmdd-live"; $uc4Live = "seismic-uc4-p7g-$mmdd-live"
    $uc1Bounded = "seismic-uc1-p7g-$mmdd-bounded"; $uc4Bounded = "seismic-uc4-p7g-$mmdd-bounded"
    $liveTag = if ($TopicTag) { $TopicTag } else { $Tag }
    $liveDone = "out\p7g\$liveTag-live-$mmdd`_done.txt"; $liveTopics = "out\p7g\$liveTag-live-$mmdd`_topics.txt"
    function Uc1Args([string]$run, [string]$mode, [string]$triggers) {
        $a = @('--topic', $script:wave, '--output-root', $outRoot, '--work-root', $script:work, '--replay-log', "/out/replay/$($script:waveLog)", '--uc4-features', '--model', $model,
               '--mode', $mode, '--run-id', $run, '--triggers-topic', $triggers, '--progress-log')
        if ($mode -eq 'live') { $a += '--live-trigger-seconds', '1' }
        return $a
    }
    function Uc4Args([string]$run, [string]$mode, [string]$triggers) {
        $a = @('uc4_magnitude', '--catalog-topic', $script:catalog, '--model', $model, '--output-root', $outRoot, '--work-root', $script:work, '--mode', $mode,
               '--run-id', $run, '--triggers-topic', $triggers)
        if ($mode -eq 'live') { $a += '--live-trigger-seconds', '1' }
        return $a
    }
    $listing = Get-Content "$log`_seismic_before.txt"
    $t0 = Get-Date
    if ($stage -in 'live', 'both') {
        foreach ($f in $script:waveLog, $script:catLog) { if (Test-Path -LiteralPath "out\replay\$f") { Stop-All "out\replay\$f exists: use a new -Tag" } }
        if (@($listing | Where-Object { $_ -like "*part-$prefix$mmdd-*" }).Count) { Stop-All "files of $prefix$mmdd-* exist in /seismic already: stopped, nothing is overwritten" }
        New-Topic $trigLive
        # ---- live
        $wallZero = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds())
        if ($env:REPLAY_MEMORY) { Stop-All 'REPLAY_MEMORY is set: the producers run with the default of replay.ps1' }
        if ($Tiebreak) {      # 8d5: a day with duplicate chunks in its source files: the same producer and arguments, with the tiebreak of src/replay/waveform_tiebreak.py
            $pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_wave_out.txt" -RedirectStandardError "$log`_producer_wave_err.txt" `
                -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $script:wave, '--bootstrap', 'kafka:19092', '--stations', 'all', '--start', $start, '--end', $end,
                '--speed', 'max', '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$($script:waveLog)", '--tiebreak'
        } else {
        $pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_wave_out.txt" -RedirectStandardError "$log`_producer_wave_err.txt" `
            -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $script:wave, '--bootstrap', 'kafka:19092', '--stations', 'all', '--start', $start, '--end', $end,
            '--speed', 'max', '--wall-zero', "$wallZero", '--data-dir', '/cache', '--log', "/out/replay/$($script:waveLog)"
        }
        $pc = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_cat_out.txt" -RedirectStandardError "$log`_producer_cat_err.txt" `
            -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'catalog', $script:catalog, '--bootstrap', 'kafka:19092', '--start', $catStart, '--end', $end,
            '--align-at', $start, '--pace-until', $end, '--speed', 'max', '--wall-zero', "$wallZero", '--log', "/out/replay/$($script:catLog)"
        $null = $pw.Handle; $null = $pc.Handle
        Say "day $d live: producers started (speed max, 40 stations, $start to $end) into $($script:wave) and $($script:catalog)"
        Wait-Until { ((Topics) -contains $script:wave) -and ((Topics) -contains $script:catalog) } 180 'the producers to create their topics'
        Start-Sampler "$mmdd`_live" $uc1Live (Get-SamplerSeconds 'day1')
        $job1 = Start-Uc1 $uc1Live "$mmdd`_live" (Uc1Args $liveRun 'live' $trigLive)
        $job2 = Start-Spark $uc4Live '768m' (Uc4Args $liveRun 'live' $trigLive) "$mmdd`_live_uc4" ''
        Wait-Until { $pw.HasExited -and $pc.HasExited } 2700 'the producers to finish the day'
        $total = End-Offsets $script:wave
        Say "producers exit (waveform $($pw.ExitCode), catalog $($pc.ExitCode)); $($script:wave) holds $total messages, $($script:catalog) $(End-Offsets $script:catalog)"
        Stage-Seconds "$d producers" $t0
        if ($pw.ExitCode -ne 0 -or $pc.ExitCode -ne 0) { Stop-All 'a producer failed' }
        if ($total -lt [long]$minTotal) { Stop-All "$($script:wave) holds $total messages, fewer than $minTotal" }
        if ($expectedGiven) {
            if ($total -ne $ExpectedMessages) { Stop-All "$($script:wave) holds $total messages, not the $ExpectedMessages derived from the files of the day" }
            Say "waveform topic holds $total messages = the $ExpectedMessages derived from the files of the day (chunks + heartbeats, gaps subtracted)"
        }
        Wait-Until { $job1.HasExited -or (Consumed "$log`_$mmdd`_live_out.txt") -ge $total } 900 'UC1 to consume the topic'
        Stage-Seconds "$d UC1 caught up" $t0
        if (-not $job1.HasExited) { & docker exec $uc1Live touch /tmp/stop | Out-Null }
        Wait-Until { $job1.HasExited } 400 'UC1 to stop'
        Say "UC1 exit $($job1.ExitCode), consumed $(Consumed "$log`_$mmdd`_live_out.txt") of $total, $(Batches "$log`_$mmdd`_live_out.txt") batch records"
        if ($job1.ExitCode -ne 0) { Stop-All 'UC1 failed' }
        Close-Topic $trigLive "$mmdd`_live"
        $target = (End-Offsets $trigLive) + (End-Offsets $script:catalog)
        Say "trigger topic closed ($(End-Offsets $trigLive) messages); the UC2+UC4 job has to reach offset sum $target"
        Wait-Until { $job2.HasExited -or (Consumed "$log`_$mmdd`_live_uc4_out.txt") -ge $target } 900 'the UC2+UC4 job to read both topics'
        & docker exec $uc4Live touch /tmp/stop | Out-Null
        Wait-Until { $job2.HasExited } 240 'the UC2+UC4 job to stop'
        Say "UC2+UC4 exit $($job2.ExitCode), consumed $(Consumed "$log`_$mmdd`_live_uc4_out.txt") of $target"
        Stage-Seconds "$d live chain (producers, UC1, UC2+UC4)" $t0
        Stop-Sampler
        Stage-Stats "$mmdd`_live"
        if ($job2.ExitCode -ne 0) { Stop-All 'the UC2+UC4 job failed' }
        Spark-Job "$mmdd`_finalize_live" "seismic-p7g-fin-$mmdd-live" @('finalize_run', '--run-id', $liveRun, '--output-root', $outRoot, '--work-root', $script:work) 900
        # what the bounded session of this day has to find again
        @("wave $total", "catalog $(End-Offsets $script:catalog)") | Set-Content $liveTopics -Encoding ascii
    }
    if ($stage -eq 'bounded') {
        # the bounded session starts only after the live session of the day has ended without an abort, on the topics it left
        if (-not (Test-Path -LiteralPath $liveDone)) { Stop-All "the live session of $d has not finished ($liveDone is missing)" }
        if (-not (Test-Path -LiteralPath $liveTopics)) { Stop-All "$liveTopics is missing" }
        if (-not (@($listing | Where-Object { $_ -like "*bounded/experiment_runs/part-$liveRun.parquet*" }).Count)) { Stop-All "the experiment_runs row of $liveRun is not in /seismic" }
        if (@($listing | Where-Object { $_ -like "*part-$boundedRun-*" }).Count) { Stop-All "files of $boundedRun exist in /seismic already: stopped, nothing is overwritten" }
        $left = @(Get-Content $liveTopics)
        $total = End-Offsets $script:wave
        if ($left[0] -ne "wave $total" -or $left[1] -ne "catalog $(End-Offsets $script:catalog)") { Stop-All "the topics of $d are not as the live session left them ($($left -join ', '); wave now $total)" }
        Say "topics of $d as the live session left them ($($left -join ', '))"
    }
    if ($stage -in 'bounded', 'both') {
        # ---- bounded, the same topics
        New-Topic $trigBounded
        $t1 = Get-Date
        Start-Sampler "$mmdd`_bounded" $uc1Bounded (Get-SamplerSeconds 'day2')
        $job = Start-Uc1 $uc1Bounded "$mmdd`_bounded" (Uc1Args $boundedRun 'bounded' $trigBounded)
        Wait-Until { $job.HasExited } 1800 'UC1 bounded'
        Say "UC1 bounded exit $($job.ExitCode), consumed $(Consumed "$log`_$mmdd`_bounded_out.txt") of $total, $(Batches "$log`_$mmdd`_bounded_out.txt") batch records"
        Stage-Seconds "$d UC1 bounded" $t1
        if ($job.ExitCode -ne 0) { Stop-All 'UC1 bounded failed' }
        Close-Topic $trigBounded "$mmdd`_bounded"
        $t2 = Get-Date
        $job4 = Start-Spark $uc4Bounded '768m' (Uc4Args $boundedRun 'bounded' $trigBounded) "$mmdd`_bounded_uc4" ''
        Wait-Until { $job4.HasExited } 1800 'UC2+UC4 bounded'
        Say "UC2+UC4 bounded exit $($job4.ExitCode)"
        Stage-Seconds "$d UC2+UC4 bounded" $t2
        Stop-Sampler
        Stage-Stats "$mmdd`_bounded"
        if ($job4.ExitCode -ne 0) { Stop-All 'UC2+UC4 bounded failed' }
        Spark-Job "$mmdd`_finalize_bounded" "seismic-p7g-fin-$mmdd-bounded" @('finalize_run', '--run-id', $boundedRun, '--output-root', $outRoot, '--work-root', $script:work) 900
    }
    $script:jobName = $null
    Stage-Seconds "$d $stage part (producers, jobs, finalize)" $t0
}
# ---------------------------------------------------------------------------------------------- diagnostic: bounded UC1 alone (7g revision, step 1)
# One waveform producer (the day, 40 stations, --speed max) into a scratch topic, then bounded UC1 ALONE in a fresh container (no live run before it), output
# root below /spike, with the container sampler (memory.stat, per-process RSS), the GC log, NMT and the smaps of the JVM at three batch counts. -Label d1 is
# the setting of the aborted run; -Label d2 with -BoundedMaxOffsets N passes the bounded-only switch --bounded-max-offsets-per-trigger. Afterwards the output is
# exported and compared with the bounded UC1 tables of Run C (7f) for the same day. Nothing is written to /seismic.
function Nmt([string]$when) {
    $cur = & docker exec $script:jobName cat /sys/fs/cgroup/memory.current 2>$null
    if (-not $cur -or [long]$cur -gt 1800MB) { Say "native memory summary at $when skipped (memory.current=$cur)"; return }
    $t = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
    $o = & docker exec $script:jobName jcmd -J-Xmx24m -J-XX:TieredStopAtLevel=1 0 VM.native_memory summary 2>&1
    @("== $when $t") + $o | Add-Content "$log`_nmt.txt" -Encoding ascii
    & docker exec $script:jobName sh -c 'for d in /proc/[0-9]*; do read -r c < $d/comm; [ $c = java ] && cat $d/smaps; done' 2>$null | Set-Content "$log`_smaps_$when.txt" -Encoding ascii
    Say "native memory summary and smaps taken at $when (memory.current $([math]::Round([long]$cur / 1MB)) MiB)"
}
function Run-Diag {
    $mmdd = $Day.Substring(5).Replace('-', '')
    $srcTp = if ($ReuseTag) { $ReuseTag } else { $tp }                       # -ReuseTag: the complete waveform topic of an earlier tag is read, not produced again
    $script:wave = "p6.p7g-$srcTp-$mmdd.waveform.chunks"; $script:waveLog = "p7g_${srcTp}_${mmdd}_wave_log.jsonl"
    $w = & $dayWindow $Day
    $diagRoot = "/spike/phase7/p7g-$tp/diag-$Label"
    $run = "p7g-diag-$Label"; $container = "seismic-uc1-p7g-diag-$Label"; $trig = "p6.p7g-$tp-$mmdd.$Label.triggers"
    if ($ReuseTag) {
        if (-not (Test-Path -LiteralPath "out\replay\$($script:waveLog)")) { Stop-All "out\replay\$($script:waveLog) is missing: the topic to reuse has no producer log" }
    } elseif (Test-Path -LiteralPath "out\replay\$($script:waveLog)") { Stop-All "out\replay\$($script:waveLog) exists: use a new -Tag" }
    if ($env:REPLAY_MEMORY) { Stop-All 'REPLAY_MEMORY is set: the producer runs with the default of replay.ps1' }
    New-Topic $trig
    $t0 = Get-Date
    if ($ReuseTag) {
        $total = End-Offsets $script:wave
        Say "diag $Label ($Day): the topic $($script:wave) of tag $ReuseTag is reused, it holds $total messages"
    } else {
    $pw = Start-Process powershell -PassThru -WindowStyle Hidden -RedirectStandardOutput "$log`_producer_wave_out.txt" -RedirectStandardError "$log`_producer_wave_err.txt" `
        -ArgumentList '-NoProfile', '-File', 'scripts\replay.ps1', 'run_producer', 'waveform', $script:wave, '--bootstrap', 'kafka:19092', '--stations', 'all', '--start', $w[0], '--end', $w[1],
        '--speed', 'max', '--wall-zero', "$([long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()))", '--data-dir', '/cache', '--log', "/out/replay/$($script:waveLog)"
    $null = $pw.Handle
    Say "diag $Label ($Day): the waveform producer started (speed max, 40 stations) into $($script:wave)"
    Wait-Until { $pw.HasExited } 2700 'the producer to finish the day'
    $total = End-Offsets $script:wave
    Say "producer exit $($pw.ExitCode); $($script:wave) holds $total messages"
    Stage-Seconds 'producer' $t0
    if ($pw.ExitCode -ne 0) { Stop-All 'the producer failed' }
    }
    if ($total -ne $ExpectedMessages) { Stop-All "$($script:wave) holds $total messages, not $ExpectedMessages" }
    $a = @('--topic', $script:wave, '--output-root', "$diagRoot/seismic", '--work-root', "$diagRoot/work", '--replay-log', "/out/replay/$($script:waveLog)", '--uc4-features', '--model', $model,
           '--mode', 'bounded', '--run-id', $run, '--triggers-topic', $trig, '--progress-log')
    if ($BoundedMaxOffsets -gt 0) { $a += '--bounded-max-offsets-per-trigger', "$BoundedMaxOffsets" }
    Say "bounded UC1 alone: $run, container $container, output root $diagRoot/seismic, bounded max offsets per trigger: $(if ($BoundedMaxOffsets -gt 0) { $BoundedMaxOffsets } else { 'the rule file default (50,000)' })"
    Start-Sampler 'uc1' $container (Get-SamplerSeconds 'day2')
    $t1 = Get-Date
    $job = Start-Uc1 $container 'uc1' $a
    $outFile = "$log`_uc1_out.txt"
    foreach ($n in 20, 45, 70) {
        Wait-Until { $job.HasExited -or (Batches $outFile) -ge $n } 1800 "UC1 bounded to reach batch $n"
        if (-not $job.HasExited) { Nmt "batch$n" }
    }
    Wait-Until { $job.HasExited } 1800 'UC1 bounded'
    Say "UC1 bounded exit $($job.ExitCode), consumed $(Consumed $outFile) of $total, $(Batches $outFile) batch records"
    Stage-Seconds 'UC1 bounded alone' $t1
    Stop-Sampler
    Stage-Stats 'uc1'
    if ($job.ExitCode -ne 0) { Stop-All 'UC1 bounded failed' }
    $script:jobName = $null
    Export-Guarded -Path "$diagRoot/seismic" -Name "p7g-diag-$tp-$Label"
    if ($Day -eq '2019-07-04') {
        $c = & $py -B scripts\p7g_compare_bounded.py --a-export "out\export\p7g-diag-$tp-$Label\seismic" --a-run $run --b-export 'out\export\p7f-c-a-chain\tables' --b-run 'p6-p7f-c-bounded-a' --out "out\p7g\$Tag-diag-$Label`_rows_vs_runc.json"
        Say "bounded rows against Run C bounded (exit ${LASTEXITCODE}): $c"
    } else {
        # no run of this day exists in scratch to compare with: the row counts of the UC1 tables are reported (the live and bounded runs of the day are reconciled later)
        $c = & $py -B scripts\p7g_compare_bounded.py --a-export "out\export\p7g-diag-$tp-$Label\seismic" --a-run $run --out "out\p7g\$Tag-diag-$Label`_rows.json"
        Say "bounded rows of $Day (counts only, exit ${LASTEXITCODE}): $c"
    }
    if ($LASTEXITCODE -ne 0) { $script:exitCode = 1 }
}
# ---------------------------------------------------------------------------------------------- UC3 once
function Run-Uc3 {
    $full = 'p5.catalog-d1.feed'; $total = End-Offsets $full
    if ($total -ne 797911) { Stop-All "$full holds $total messages, not 797911" }
    $listing = Get-Content "$log`_seismic_before.txt"
    if (@($listing | Where-Object { $_ -like "*part-${prefix}uc3-*" }).Count) { Stop-All "files of ${prefix}uc3-* exist in /seismic already: stopped, nothing is overwritten" }
    $cfg = '/work/conf/uc3.v1.json'; $mp = '/work/conf/models/forecast_m3_7d.v1.json'
    $liveRun = "${prefix}uc3-live"; $boundedRun = "${prefix}uc3-bounded"; $w = "$workBase/uc3"
    function Uc3Args([string]$run, [string]$mode) {
        return @('uc3_forecast', '--mode', $mode, '--topic', $full, '--window', 'backtest', '--config', $cfg, '--run-id', $run, '--model', $mp,
                 '--output-root', $outRoot, '--work-root', $w, '--max-offsets-per-trigger', '20000')
    }
    $t0 = Get-Date
    Start-Sampler 'uc3' '' (Get-SamplerSeconds 'uc3')
    # the smoke stops UC3 after 20,000 offsets and runs no bounded backtest (the full backtest is 633 s live and 381 s bounded)
    $stopAt = if ($smoke) { 20000 } else { $total }
    Spark-Job 'uc3_live' 'seismic-uc3-p7g-live' ((Uc3Args $liveRun 'live') + @('--stop-at-offset-sum', "$stopAt")) 3600
    Spark-Job 'uc3_finalize_live' 'seismic-p7g-fin-uc3-live' @('finalize_run', '--run-id', $liveRun, '--output-root', $outRoot, '--work-root', $w) 900
    if (-not $smoke) {
        Spark-Job 'uc3_bounded' 'seismic-uc3-p7g-bounded' (Uc3Args $boundedRun 'bounded') 3600
        Spark-Job 'uc3_finalize_bounded' 'seismic-p7g-fin-uc3-bounded' @('finalize_run', '--run-id', $boundedRun, '--output-root', $outRoot, '--work-root', $w) 900
    }
    Stop-Sampler
    Stage-Seconds 'UC3 (live, finalize, bounded, finalize)' $t0
}
# ---------------------------------------------------------------------------------------------- Hive, reconcile, scorer
function Run-Serve([string[]]$dayList, [string]$baseline) {
    $t = Get-Date
    $seismicExport = "out\export\$exp\seismic"
    $subRoot = "out\export\$exp-sub"
    if ($SkipExport) {
        if (-not (Test-Path -LiteralPath $seismicExport)) { Stop-All "-SkipExport: $seismicExport does not exist" }
        Say 'export of an earlier pass used (-SkipExport)'
    } else {
        Export-Guarded -Path $outRoot -Name $exp -TimeoutSec $ExportTimeoutSec      # export-hdfs.ps1 under the wait guards (7i); 8e: the time-out is a switch (default 2,400 s)
        Stage-Seconds 'export of /seismic (once)' $t; $t = Get-Date
    }
    # the run ids of the experiment by group (a day, UC3)
    $groups = [ordered]@{}
    $dayPrefix = @{}
    if ($pmap.Count) { foreach ($l in @(& $py -B scripts\p8_plan.py prefix-map --map ($pmap -join ','))) { $kv = "$l".Split(' '); $dayPrefix[$kv[0]] = $kv[1] } }
    foreach ($d in $dayList) {
        $m = $d.Substring(5).Replace('-', '')
        $dp = if ($OtherPrefix -and ($otherDays -contains $d)) { $OtherPrefix } else { $prefix }       # 7g: days 07-04 to 07-06 are p7-exp1b-*, 07-07 is p7-exp1c-*
        if ($dayPrefix.Count) { if (-not $dayPrefix.ContainsKey($m)) { Stop-All "$d is not in -PrefixMap" }; $dp = $dayPrefix[$m] }     # 8d: one prefix per day
        $groups[$m] = @("$dp$m-live", "$dp$m-bounded")
        if ($dayPrefix.ContainsKey("$m`:bounded")) { $groups[$m] = @("$dp$m-live", "$($dayPrefix["$m`:bounded"])$m-bounded") }          # 8d4: p8b-0714-bounded replaces the aborted p8-0714-bounded
    }
    $groups['uc3'] = @(if ($smoke) { "${prefix}uc3-live" } else { "${prefix}uc3-live"; "${prefix}uc3-bounded" })    # @(): a single run id stays an array
    if ($Uc3Prefix) { $groups['uc3'] = @("${Uc3Prefix}uc3-live", "${Uc3Prefix}uc3-bounded") }          # 8d: UC3 is p7-exp1c-uc3-*, not <prefix>uc3-*
    $allIds = @($groups.Values | ForEach-Object { $_ })
    if ($pmap.Count) {
        # 8e: only the run ids of the allowlist (scripts/p8_serve.py) are exported, counted, reconciled and scored; an aborted or unknown run id of the experiment stops the stage
        $req = & $py -B scripts\p8_serve.py require --ids ($allIds -join ',') --map ($pmap -join ',') --uc3 $Uc3Prefix
        if ($LASTEXITCODE -ne 0) { Stop-All "a run id of the serve stage is not in the allowlist: $req" }
        $scan = & $py -B scripts\p8_serve.py scan-export --export $seismicExport --map ($pmap -join ',') --uc3 $Uc3Prefix
        $scanRc = $LASTEXITCODE
        Say "run ids of the export (files): $scan"
        if ($scanRc -ne 0) { Stop-All 'the export holds a run id of this experiment that is neither evidence nor aborted: stopped' }
    }
    foreach ($g in $groups.Keys) {
        $o = & $py -B scripts\p7g_subset.py --export $seismicExport --run-id @($groups[$g]) --out "$subRoot\$g\seismic"
        if ($LASTEXITCODE -ne 0) { Stop-All "no files of $($groups[$g] -join ', ') in the export" }
        Say "subset $g ($($groups[$g] -join ', ')): files and bytes $o"
    }
    Stage-Seconds 'subsets of the export' $t; $t = Get-Date
    # ---- Hive, started after the live work
    Start-Hive
    Start-Sampler 'serve' '' (Get-SamplerSeconds 'serve')
    $hiveClient = Join-Path $PSScriptRoot 'hive.ps1'
    function Query([string]$qtag, [string]$sql, [switch]$NoStop) {
        $rows = & $hiveClient -Query $sql
        $rc = $LASTEXITCODE
        @("hive> $sql") + $rows | Set-Content "$log`_q_$qtag.tsv" -Encoding ascii
        if ($rc -ne 0) {
            @(& docker logs seismic-hiveserver2-1 --since 10m 2>&1 | Where-Object { "$_" -match 'FAILED' } | Select-Object -Last 3) | Set-Content "$log`_hive_failure_$qtag.txt" -Encoding ascii
            if (-not $NoStop) { Stop-All "query $qtag failed (exit $rc): $sql" }
            Say "query ${qtag}: FAILED (exit $rc), judged by the partition count, not repeated"
        } else { Say "ok: $qtag" }
        return $rc
    }
    # table: Hive name (the contract tables of /seismic; scratch tables of the smoke), partition depth, folder in the export, table of the export, run ids
    $liveIds = @($groups.Keys | Where-Object { $_ -ne 'uc3' } | ForEach-Object { $groups[$_][0] })
    $boundedIds = @($groups.Keys | Where-Object { $_ -ne 'uc3' } | ForEach-Object { $groups[$_][1] })
    $spec = @(
        @{ k = 'triggers'; like = 'triggers_avro'; sub = 'live/triggers_avro'; depth = 2; et = 'triggers_avro'; ids = $liveIds },
        @{ k = 'candidates'; like = 'candidates_avro'; sub = 'live/candidates_avro'; depth = 2; et = 'candidates_avro'; ids = $liveIds },
        @{ k = 'health'; like = 'station_health_avro'; sub = 'live/station_health_avro'; depth = 1; et = 'station_health_avro'; ids = $liveIds },
        @{ k = 'predictions'; like = 'predictions_avro'; sub = 'live/predictions_avro'; depth = 3; et = 'predictions_avro'; ids = @($liveIds + $groups['uc3'][0]) },
        @{ k = 'triggers_pq'; like = 'triggers_pq'; sub = 'bounded/triggers_avro'; depth = 2; et = 'triggers_avro'; ids = $boundedIds },
        @{ k = 'candidates_pq'; like = 'candidates_pq'; sub = 'bounded/candidates_avro'; depth = 2; et = 'candidates_avro'; ids = $boundedIds },
        @{ k = 'health_pq'; like = 'station_health_pq'; sub = 'bounded/station_health_avro'; depth = 1; et = 'station_health_avro'; ids = $boundedIds },
        @{ k = 'transitions'; like = 'candidate_transitions_avro'; sub = 'side/candidate_transitions_avro'; depth = 2; et = 'candidate_transitions_avro'; ids = @($liveIds + $boundedIds) },
        @{ k = 'runs'; like = 'experiment_runs'; sub = 'bounded/experiment_runs'; depth = 0; et = 'experiment_runs'; ids = $allIds })
    $nm = ("$tp").ToLower()
    $hiveFailed = 0
    foreach ($s in $spec) {
        $ht = if ($smoke) { "spike.p7g_$nm`_$($s.k)" } else { "default.$($s.like)" }
        if ($smoke) { [void](Query "create_$($s.k)" "CREATE EXTERNAL TABLE IF NOT EXISTS $ht LIKE default.$($s.like) LOCATION '$outRoot/$($s.sub)'") }
        if ($s.depth -gt 0) {
            [void](Query "partitions_before_$($s.k)" "SHOW PARTITIONS $ht")
            $expected = [int](& $py -B scripts\p7g_hive.py expected --export "$seismicExport\$($s.sub.Replace('/', '\'))" --depth $s.depth)
            $stmt = if ($smoke) { & $py -B scripts\p7g_hive.py statements --table $ht --batch $MsckBatch --skip-validation } else { & $py -B scripts\p7g_hive.py statements --table $ht --batch $MsckBatch }
            $rc = Query "msck_$($s.k)" $stmt -NoStop
            [void](Query "partitions_after_$($s.k)" "SHOW PARTITIONS $ht")
            $actual = [int](& $py -B scripts\p7g_hive.py count --tsv "$log`_q_partitions_after_$($s.k).tsv")
            $v = & $py -B scripts\p7g_hive.py verdict --msck-ok $(if ($rc -eq 0) { 1 } else { 0 }) --expected $expected --actual $actual
            $vrc = $LASTEXITCODE
            Add-Content "$log`_partitions.jsonl" "$($s.k) $ht $v" -Encoding ascii
            Say "partitions $($s.k): expected $expected, registered $actual (batch $MsckBatch): $v"
            if ($vrc -ne 0) { Stop-All "partition count of $ht does not equal the export: $v" }
        }
        $ids = @($s.ids) -join ','
        if ($pmap.Count) {
            # 8d: one GROUP BY run_id query per table over the run ids of all prefixes of the experiment
            $likeAny = (& $py -B scripts\p8_plan.py like --map ($pmap -join ',') --uc3 $Uc3Prefix)
            [void](Query "count_$($s.k)" "SELECT run_id, count(*) FROM $ht WHERE $likeAny GROUP BY run_id")
        } else {
            [void](Query "count_$($s.k)" "SELECT run_id, count(*) FROM $ht WHERE run_id LIKE '$($prefix.Substring(0, 7))%' GROUP BY run_id")
        }
        $c = & $py -B scripts\p7g_hive.py counts --hive "$log`_q_count_$($s.k).tsv" --subsets $subRoot --table $s.et --run-ids $ids
        $crc = $LASTEXITCODE
        Add-Content "$log`_counts.jsonl" "$($s.k) $ht $c" -Encoding ascii
        Say "hive counts $($s.k) against the export (exit $crc): $c"
        if ($crc -ne 0) { $hiveFailed++ }
        if ($pmap.Count) {
            $cls = & $py -B scripts\p8_serve.py classify --hive "$log`_q_count_$($s.k).tsv" --map ($pmap -join ',') --uc3 $Uc3Prefix
            $clsRc = $LASTEXITCODE
            Say "run ids in Hive $($s.k) (rows; aborted ids are ignored, not counted): $cls"
            if ($clsRc -ne 0) { Stop-All "Hive holds a run id of this experiment that is neither evidence nor aborted ($ht): stopped" }
        }
    }
    if ($smoke) {
        # the batched registration of a large partition set (730 daily partitions, the UC3 output of Run C of 7f): 5d and Run C raised a RetryException here
        $bigExport = 'out\export\p7f-c-a-uc3\uc3tables\live\predictions_avro'
        if (Test-Path -LiteralPath $bigExport) {
            $ht = "spike.p7g_$nm`_uc3big"
            [void](Query 'create_uc3big' "CREATE EXTERNAL TABLE IF NOT EXISTS $ht LIKE default.predictions_avro LOCATION '/spike/phase7/p7f-c-a/uc3tables/live/predictions_avro'")
            [void](Query 'partitions_before_uc3big' "SHOW PARTITIONS $ht")
            $expected = [int](& $py -B scripts\p7g_hive.py expected --export $bigExport --depth 3)
            $rc = Query 'msck_uc3big' (& $py -B scripts\p7g_hive.py statements --table $ht --batch $MsckBatch --skip-validation) -NoStop
            [void](Query 'partitions_after_uc3big' "SHOW PARTITIONS $ht")
            $actual = [int](& $py -B scripts\p7g_hive.py count --tsv "$log`_q_partitions_after_uc3big.tsv")
            $v = & $py -B scripts\p7g_hive.py verdict --msck-ok $(if ($rc -eq 0) { 1 } else { 0 }) --expected $expected --actual $actual
            $vrc = $LASTEXITCODE
            Say "partitions uc3big: expected $expected, registered $actual (batch $MsckBatch, MSCK exit $rc): $v"
            if ($vrc -ne 0) { Stop-All "partition count of $ht does not equal the export: $v" }
        } else { Say 'uc3big: the export of Run C is not on disk, skipped' }
    } else {
        # the contract tables hold the earlier runs: the partitions of the earlier runs are registered, the count covers all of /seismic
        [void](Query 'tables' 'SHOW TABLES')
    }
    Cgroup 'seismic-hiveserver2-1' 'hs2'; Cgroup 'seismic-metastore-1' 'metastore'
    Stop-Sampler
    Stage-Seconds 'hive registration and counts' $t; $t = Get-Date
    if ($hiveFailed -gt 0) { Say "HIVE COUNTS DIFFER from the export in $hiveFailed tables"; $script:exitCode = 1 }
    # ---- reconcile (per day and UC3) and the scorer (per run id), on the subsets
    $reconcileFailed = 0
    foreach ($g in $groups.Keys) {
        $ids = $groups[$g]
        if ($g -eq 'uc3') {
            if ($ids.Count -lt 2) { continue }
            $o = & $py -B src\replay\reconcile.py --export "$subRoot\$g\seismic" --live-run-id $ids[0] --bounded-run-id $ids[1] --uc3 --out "out\p7g\$Tag-reconcile_$g.json" 2> "$log`_reconcile_$g`_err.txt"
        } else {
            $o = & $py -B src\replay\reconcile.py --export "$subRoot\$g\seismic" --live-run-id $ids[0] --bounded-run-id $ids[1] --uc4 --out "out\p7g\$Tag-reconcile_$g.json" 2> "$log`_reconcile_$g`_err.txt"
        }
        $rrc = $LASTEXITCODE
        Say "reconcile $g exit $rrc"
        if ($rrc -ne 0) { $reconcileFailed++ }
        Stage-Seconds "reconcile $g" $t; $t = Get-Date
    }
    if ($SkipScorer) { Say 'the course scorer is not run in this session (-SkipScorer): scored on the host with the cluster stopped (scripts/p8e_score.py)' }
    foreach ($g in @($groups.Keys | Where-Object { -not $SkipScorer })) {
        foreach ($r in $groups[$g]) {
            if ($g -eq 'uc3') { $ucs = '3'; $win = @() }
            else {
                $d0 = ($dayList | Where-Object { $_.Substring(5).Replace('-', '') -eq $g })
                $ds = "${d0}T00:00:00Z"; $de = ([DateTime]::Parse($ds).ToUniversalTime().AddDays(1)).ToString('yyyy-MM-ddTHH:mm:ssZ')
                $ucs = '1,2,4'; $win = @('--start', $ds, '--end', $de)
            }
            $json = & $py -B course-assets-v1\scorer\scorer.py --export "$subRoot\$g\seismic" --assets course-assets-v1\data --run-id $r --uc $ucs @win 2> "$log`_scorer_$r`_err.txt"
            Say "scorer $r (--uc $ucs) exit $LASTEXITCODE"
            [IO.File]::WriteAllText((Join-Path $root "out\p7g\$Tag-scorer_$r.json"), (($json -join "`n") + "`n"), (New-Object Text.UTF8Encoding($false)))
            Stage-Seconds "scorer $r" $t; $t = Get-Date
        }
    }
    if ($smoke -and -not $SkipScorer) {
        # the scorer on the whole export gives the same result as on the subset of the run (the subsets are what the experiment is scored on)
        $r = $groups[@($groups.Keys)[0]][0]
        $d0 = $dayList[0]; $ds = "${d0}T00:00:00Z"; $de = ([DateTime]::Parse($ds).ToUniversalTime().AddDays(1)).ToString('yyyy-MM-ddTHH:mm:ssZ')
        $json = & $py -B course-assets-v1\scorer\scorer.py --export $seismicExport --assets course-assets-v1\data --run-id $r --uc 1,2,4 --start $ds --end $de 2> "$log`_scorer_full_err.txt"
        $a = (($json -join "`n") + "`n"); $b = [IO.File]::ReadAllText((Join-Path $root "out\p7g\$Tag-scorer_$r.json"))
        Say "scorer on the whole export equals the scorer on the subset: $($a -eq $b)"
        if ($a -ne $b) { $script:exitCode = 1 }
    }
    if ($reconcileFailed -gt 0) { Say "RECONCILE REPORTED DIFFERENCES in $reconcileFailed groups"; $script:exitCode = 1 }
}
# ---------------------------------------------------------------------------------------------- start of a session
try {
    Add-Type -Namespace Native -Name Power -ErrorAction Stop -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);'
    $kept = [Native.Power]::SetThreadExecutionState([uint32]'0x80000003') -ne 0
} catch { $kept = $false }
$power = Get-PowerLine
$head = (& git rev-parse --short HEAD).Trim()
$free = [math]::Round((Get-PSDrive C).Free / 1GB, 1)
$sleepLid = (& powercfg /query SCHEME_CURRENT SUB_SLEEP STANDBYIDLE | Select-String 'Current AC Power Setting').Line.Trim() + ' | ' + (& powercfg /qh SCHEME_CURRENT SUB_BUTTONS LIDACTION | Select-String 'Current AC Power Setting').Line.Trim()
Say "session $sessionName kind $Kind tag $Tag (defaults of the code, no switch; day=$Day; days=$($Days -join ','); smoke window $SmokeFrom + $SmokeMinutes min; msck batch $MsckBatch; output root $outRoot); keep-awake: $kept; power: $power; HEAD $head; origin/main $((& git rev-parse --short origin/main).Trim()); C: free $free GB"
Say "powercfg AC: $sleepLid"
if ($Tiebreak) { Say 'waveform producer: course producer with the TIEBREAK (run_producer.py --tiebreak, src/replay/waveform_tiebreak.py)' }
if ($TopicTag) { Say "rerun of the bounded session: topics, replay logs and live marker of tag $TopicTag, live run id prefix $LiveRunPrefix, bounded run id prefix $prefix (fresh triggers topic, checkpoints and staging of tag $Tag)" }
Say "tree: $((& git status --porcelain) -join '; ')"
if ($power -ne 'Online' -or -not $kept) { Say 'on battery or keep-awake refused: stopped'; exit 3 }
if (-not $head.StartsWith($ExpectedHead) -or (& git rev-parse origin/main) -ne (& git rev-parse HEAD)) { Say "HEAD is not $ExpectedHead == origin/main: stopped"; exit 3 }
if ($free -lt 8) { Say 'less than 8 GB free on C: stopped'; exit 3 }
if ($MinFreeGB -gt 0 -and $free -lt $MinFreeGB) { Say "less than $MinFreeGB GB free on C: ($free GB): stopped before anything was started"; exit 3 }
if (($TopicTag -or $LiveRunPrefix) -and $Kind -ne 'bounded') { Say '-TopicTag and -LiveRunPrefix are for the bounded session only: stopped'; exit 2 }
if ($TopicTag -and $TopicTag -eq $Tag) { Say '-TopicTag must be the tag of the live session, not this one: stopped'; exit 2 }
if ($Tiebreak -and $Kind -ne 'live') { Say '-Tiebreak is for the live session (the one with the waveform producer): stopped'; exit 2 }
if (Test-Path -LiteralPath "$log`_events.txt") { if (@(Get-Content "$log`_events.txt").Count -gt 4) { Say "session $sessionName tag $Tag ran before: use a new -Tag"; exit 2 } }
if ($ExportName -and $Kind -eq 'serve' -and -not $SkipExport) {
    foreach ($f in "out\export\$ExportName", "out\export\$ExportName-sub") { if (Test-Path -LiteralPath $f) { Say "$f exists: use a new -ExportName (an old export is never deleted)"; exit 2 } }
}
Check-Rules 'before'
$foreign = @(& docker ps -a --format '{{.Names}} {{.Image}} {{.State}}' | Where-Object { $_ -notmatch '^seismic-' })
Say "foreign containers (listed, not touched): $($foreign.Count) [$($foreign -join '; ')]"
& "$PSScriptRoot\compose.ps1" start namenode datanode kafka *> "$log`_compose_start.txt"; Must 'compose start'
Wait-Until { @($services | Where-Object { (& docker inspect $_ --format '{{.State.Health.Status}}') -ne 'healthy' }).Count -eq 0 } 240 'the services to be healthy'
$before = Service-State
$since = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$seisBefore = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
Seismic-Listing "$log`_seismic_before.txt" -Light:$lightBefore
$prevRead = if ($PrevListingFile) { $PrevListingFile } else { $prevListing }      # 8d: the first session of a new tag reads the last listing of the block before
if ($PrevListingFile -and -not (Test-Path -LiteralPath $PrevListingFile)) { Stop-All "-PrevListingFile $PrevListingFile does not exist" }
if (Test-Path -LiteralPath $prevRead) {
    # what the last session of this experiment left must still be there, unchanged
    $r = Listing-Diff $prevRead "$log`_seismic_before.txt" $prefix "$log`_prev_diff.json"
    if ($r.rc -ne 0) { Stop-All '/seismic changed between the sessions' }
}
if ($smoke) { & $hdfs -Script hdfs-exists.sh -Path $outRoot | Out-Null; if ($LASTEXITCODE -eq 0) { Stop-All "$outRoot exists: use a new -Tag" } }
Say 'services healthy; /seismic listed'
$sessionSeconds = switch ($Kind) {
    'live'  { Get-SamplerSeconds 'day1' }
    'bounded' { Get-SamplerSeconds 'day2' }
    'uc3'   { Get-SamplerSeconds 'uc3' }
    'serve' { (Get-SamplerSeconds 'serve') + 3600 + [math]::Max(0, $ExportTimeoutSec - 2400) }      # 8e: a longer export lengthens the VM sampler by the same time
    'diag'  { (Get-SamplerSeconds 'day1') + (Get-SamplerSeconds 'day2') }
    'smoke' { (Get-SamplerSeconds 'day1') + (Get-SamplerSeconds 'day2') + (Get-SamplerSeconds 'uc3') + (Get-SamplerSeconds 'serve') + 3600 }
}
Start-VmMon $sessionSeconds
Log-HostCpu -Start      # 7h: the host CPU at the start of the session
$sessionStart = Get-Date

# ---------------------------------------------------------------------------------------------- the session
$dayWindow = { param($d) @("${d}T00:00:00Z", ([DateTime]::Parse("${d}T00:00:00Z").ToUniversalTime().AddDays(1)).ToString('yyyy-MM-ddTHH:mm:ssZ')) }
$newPrefix = $prefix
if ($Kind -in 'live', 'bounded') {
    $w = & $dayWindow $Day
    Run-Day $Day $w[0] $w[1] '1000000' $Kind
    $newPrefix = "$prefix$($Day.Substring(5).Replace('-', ''))-"
}
if ($Kind -eq 'uc3') { Run-Uc3; $newPrefix = "${prefix}uc3-" }
if ($Kind -eq 'diag') { Run-Diag }
if ($Kind -eq 'smoke') {
    $sd = $SmokeFrom.Substring(0, 10)
    $smokeEnd = ([DateTime]::Parse($SmokeFrom).ToUniversalTime().AddMinutes($SmokeMinutes)).ToString('yyyy-MM-ddTHH:mm:ssZ')
    Run-Day $sd $SmokeFrom $smokeEnd '1000'
    Run-Uc3
    Run-Serve @($sd) "$log`_seismic_before.txt"
}
if ($Kind -eq 'serve') {
    $baseline = "out\p7g\$Tag-live-$($Days[0].Substring(5).Replace('-', ''))_seismic_before.txt"
    if ($BaselineListing) { $baseline = $BaselineListing }
    if (-not (Test-Path -LiteralPath $baseline)) { Stop-All "the listing before the first day ($baseline) is missing" }
    Run-Serve $Days $baseline
}

# ---------------------------------------------------------------------------------------------- end of a session
Stop-VmMon
$after = Service-State
$until = (& docker info --format '{{.SystemTime}}').Substring(0, 19) + 'Z'
$oom = @(& docker events --since $since --until $until --filter event=oom 2>$null | Where-Object { $_ }).Count
Say "oom events: $oom"
if (Compare-Object $before $after) { Say "SERVICE STATE CHANGED: $($before -join ' | ') -> $($after -join ' | ')"; Stop-All 'a service restarted' }
if ($oom -ne 0) { Stop-All 'an OOM event occurred' }
Say 'no service restart'
Seismic-Listing "$log`_seismic_after.txt" -Light:$lightAfter
$r = Listing-Diff "$log`_seismic_before.txt" "$log`_seismic_after.txt" $newPrefix "$log`_session_diff.json"
if ($r.rc -ne 0) { Stop-All '/seismic listing diff: something existing was removed or changed, or a file of no run of this session appeared' }
if ($Kind -eq 'diag' -and $r.json.new_files -ne 0) { Stop-All 'the diagnostic stage changed /seismic' }
if ($Kind -in 'live', 'bounded', 'uc3' -and $r.json.new_files -lt 1) { Stop-All 'the session added no file to /seismic' }
if ($Kind -eq 'serve' -and $r.json.new_files -ne 0) { Stop-All 'the serve stage changed /seismic' }
if ($Kind -eq 'smoke') { Say "smoke: /seismic itself is untouched (diff exit $($r.rc), $($r.json.new_files) new files)"; if ($r.json.new_files -ne 0) { Stop-All 'the smoke wrote to /seismic' } }
if ($Kind -eq 'serve') {
    $baseline = "out\p7g\$Tag-live-$($Days[0].Substring(5).Replace('-', ''))_seismic_before.txt"
    if ($BaselineListing) { $baseline = $BaselineListing }
    if ($pmap.Count) { $prefix = (& $py -B scripts\p8_plan.py prefixes --map ($pmap -join ',') --uc3 $Uc3Prefix) }      # 8d: all prefixes (p7-exp1b-,p7-exp1c-,p8-)
    else {
    $prefix = $prefix.Substring(0, 7)      # p7-exp1: the new files of the experiment are p7-exp1b-* (07-04 to 07-06) and p7-exp1c-* (07-07)
    }
    $whole = Listing-Diff $baseline "$log`_seismic_after.txt" $prefix "$log`_experiment_diff.json"
    if ($whole.rc -ne 0) { Stop-All 'the /seismic listing diff over the whole experiment found a removed or changed file' }
    Say "the whole experiment: $($whole.json.new_files) new files, $($whole.json.new_folders) new folders; nothing removed, nothing changed (size, time, checksum)"
}
$seisAfter = @(Topics | Where-Object { $_ -like 'seis.*' }).Count
Say "seis.* topics before $seisBefore, after $seisAfter"
if ($seisAfter -ne $seisBefore) { Stop-All 'a seis.* topic appeared' }
Check-Rules 'after'
Say "cluster time of the session so far: $([math]::Round(((Get-Date) - $sessionStart).TotalMinutes, 1)) min after the services were healthy"
Say ("C: free {0} GB at the start, {1:N1} GB at the end of the session (guard {2} GB, lowest seen in the waits: {3})" -f $free, ((Get-PSDrive C).Free / 1GB), $MinFreeGB, $(if ($null -eq $script:cGuardMin) { 'none' } else { ('{0:N1}' -f $script:cGuardMin) + ' GB' }))
if (-not $smoke) { Copy-Item -Force "$log`_seismic_after.txt" $prevListing }
& "$PSScriptRoot\compose.ps1" stop *> "$log`_compose_stop.txt"
Say "cluster stopped (compose stop); session done (exit $($script:exitCode))"
Set-Content "$log`_done.txt" 'done' -Encoding ascii
exit $script:exitCode
