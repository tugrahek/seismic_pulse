# Runs a job from src/jobs in the Spark engine container (compose service "spark", profile spark), local mode.
#   .\scripts\spark-submit.ps1 phase1_chunk_index --mode bounded --topic p1.seis.waveform.chunks
#   .\scripts\spark-submit.ps1 phase1_avro_probe
# Set SPARK_RUN_NAME to give the container a fixed name (needed to stop or kill it from another shell:
#   docker exec <name> touch /tmp/stop     graceful stop between two micro-batches
#   docker kill <name>                     hard kill (SIGKILL)
# SPARK_DRIVER_MEMORY overrides the driver heap (default 896m; 640m for uc1_triggers since Phase 7f: the heap after GC stays below 373 MiB over 60 minutes and the
# larger heap let G1 fill up to the cap before collecting). SPARK_DRIVER_MEMORY=896m restores the earlier heap of UC1; it also serves a second engine container beside the first.
# Driver memory and JVM options are fixed here (they cannot be set after the JVM starts); everything else is in
# src/seismic/session.py and conf/rules.v1.json. The git commit is passed in as CODE_COMMIT for the experiment_runs row.
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
if ($args.Count -lt 1) { [Console]::Error.WriteLine('usage: spark-submit.ps1 <job> [job args...]'); exit 2 }
$job = $args[0]
$rest = @($args | Select-Object -Skip 1)
$commit = (& git -C $root rev-parse --short HEAD).Trim()
if (& git -C $root status --porcelain) { $commit = "$commit-dirty" }
$driverMemory = if ($env:SPARK_DRIVER_MEMORY) { $env:SPARK_DRIVER_MEMORY } elseif ($job -eq 'uc1_triggers') { '640m' } else { '896m' }
# SPARK_EXTRA_JAVA_OPTIONS (probes only, e.g. a GC log) is appended to the JVM options; unset, the command is the same as without it.
$javaOptions = '-Duser.language=en -Duser.country=US'
if ($env:SPARK_EXTRA_JAVA_OPTIONS) { $javaOptions = "$javaOptions $($env:SPARK_EXTRA_JAVA_OPTIONS)" }
$nameArgs = @()
if ($env:SPARK_RUN_NAME) { $nameArgs = @('--name', $env:SPARK_RUN_NAME) }
# Phase 7d: UC1 runs with 2 glibc allocator arenas (MALLOC_ARENA_MAX=2; glibc's own limit is 8 per CPU, 160 here, and filled 600-680 MiB of the container).
# SPARK_MALLOC_ARENA_MAX sets another number for any job; the value "default" restores glibc's limit.
$arena = if ($env:SPARK_MALLOC_ARENA_MAX) { $env:SPARK_MALLOC_ARENA_MAX } elseif ($job -eq 'uc1_triggers') { '2' } else { '' }
if ($arena -and $arena -ne 'default') { $nameArgs += @('-e', "MALLOC_ARENA_MAX=$arena") }
# Phase 7h: the number of task threads of local mode. SPARK_LOCAL_CORES (an integer, Experiment 5: 1, 2 and 4) sets local[N]; unset, the master is local[2] as before.
$cores = if ($env:SPARK_LOCAL_CORES) { $env:SPARK_LOCAL_CORES } else { '2' }
if ($cores -notmatch '^[1-9][0-9]?$') { [Console]::Error.WriteLine("SPARK_LOCAL_CORES must be a whole number from 1 to 99, not '$cores'"); exit 2 }
& "$PSScriptRoot\compose.ps1" run --rm -T @nameArgs -e "CODE_COMMIT=$commit" spark /opt/spark/bin/spark-submit `
    --master "local[$cores]" --driver-memory $driverMemory `
    --driver-java-options $javaOptions `
    "/work/src/jobs/$job.py" @rest
exit $LASTEXITCODE
