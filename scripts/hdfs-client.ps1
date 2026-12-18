# Runs one of the small HDFS scripts (list-hdfs.sh, list-seismic.sh, hdfs-exists.sh) or a command line (-Command) in a
# throwaway client container: the Hadoop image on the compose network, 384 MiB, -Xmx128m, removed when it ends. The "hdfs dfs" JVMs then count against the client and
# no longer against the NameNode's cgroup (inside it, one listing of /seismic pushed the container from 430 to 680 MiB of
# its 768 while the NameNode's own heap stayed at 87 MiB; see docs/ROADMAP.md, Phase 4f).
#   .\scripts\hdfs-client.ps1 -Script list-hdfs.sh -Path /spike/phase4 -Out out\logs\x.txt
#   .\scripts\hdfs-client.ps1 -Script list-seismic.sh -Out out\logs\y.txt
#   .\scripts\hdfs-client.ps1 -Command 'hdfs dfs -ls -R /spike/phase2/hour | grep x | sort -k8'   # output incl. errors, no quotes inside
#   .\scripts\hdfs-client.ps1 -Script hdfs-exists.sh -Path /spike/phase4/x      # exit code 0 = exists; without -Out the output goes to the console
# Every "docker exec seismic-namenode-1 hdfs ..." starts a client JVM inside the NameNode's cgroup (one -test: +150 MiB for a second).
# The output file is ASCII (CRLF line ends from Set-Content); its content equals the old docker exec redirection.
param(
    [ValidateSet('list-hdfs.sh', 'list-seismic.sh', 'list-seismic-light.sh', 'hdfs-exists.sh', 'hdfs-run.sh')][string]$Script = 'hdfs-run.sh',
    [string]$Command = '',
    [string]$Path = '',
    [string]$Out = ''
)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dir = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
    if (Test-Path -LiteralPath $dir) { $env:Path = "$dir;$env:Path" }
}
$run = @('run', '--rm', '--name', 'seismic-hdfsclient', '--network', 'seismic_default', '--memory', '384m', '--memory-swap', '384m',
         '-e', 'HADOOP_CLIENT_OPTS=-Xmx128m', '-e', 'HADOOP_CONF_DIR=/c', '-e', 'HOME=/tmp',
         '-v', "$(Join-Path $root 'course-assets-v1/docker/conf'):/c:ro", '-v', "$(Join-Path $root 'scripts'):/s:ro",
         '--entrypoint', 'bash', 'apache/hadoop:3.4.1', "/s/$Script")
if ($Command) { $Path = $Command }
if ($Path) { $run += $Path }
$lines = & docker @run 2>$null
$code = $LASTEXITCODE
if ($Out) { Set-Content -LiteralPath (Join-Path $root $Out) -Value $lines -Encoding ascii } else { $lines }
exit $code
