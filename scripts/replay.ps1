# Runs a replay tool in the Linux replay image on the compose network (ObsPy cannot run on the Windows host).
#   .\scripts\replay.ps1 run_producer waveform p1.seis.waveform.chunks --bootstrap kafka:19092 --stations dev ...
#   .\scripts\replay.ps1 verify_topic --topic p1.seis.waveform.chunks --compare /out/replay/waveform_dryrun.jsonl
#   .\scripts\replay.ps1 reference_uc1 --start 2019-07-06T03:00:00Z --hours 1
# Mounts: course package (read only) at /assets, prefetched waveforms (read only) at /cache, project src and conf (read
# only) at /work, out/ (writable, logs and dry runs) at /out. The image is built from docker/replay/Dockerfile.
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
if ($args.Count -lt 1) { [Console]::Error.WriteLine('usage: replay.ps1 <run_producer|verify_topic|reference_uc1> [args...]'); exit 2 }
$tool = $args[0]
$rest = @($args | Select-Object -Skip 1)
New-Item -ItemType Directory -Force (Join-Path $root 'out\replay') | Out-Null
# memory limit of the replay container: 768m (Phase 7f: the waveform producer peaks at 591 MiB at 40 stations; at 512m it paused the input at the hour
# boundary for 37-255 s). REPLAY_MEMORY=512m restores the earlier limit.
$memory = if ($env:REPLAY_MEMORY) { $env:REPLAY_MEMORY } else { '768m' }
& docker run --rm --memory $memory --network seismic_default `
    -v "$root\course-assets-v1:/assets:ro" `
    -v "$root\data\waveforms:/cache:ro" `
    -v "$root\src:/work/src:ro" `
    -v "$root\conf:/work/conf:ro" `
    -v "$root\out:/out" `
    seismic-replay:1 python "/work/src/replay/$tool.py" @rest
exit $LASTEXITCODE
