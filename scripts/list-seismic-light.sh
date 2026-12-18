# Phase 8d: the light listing of /seismic for the sessions of a block: every directory and file with size and time, no checksum per file (the full listing,
# scripts/list-seismic.sh, is taken at the start and at the end of a block).  .\scripts\hdfs-client.ps1 -Script list-seismic-light.sh -Out out\logs\<name>.txt
echo "== listing"
hdfs dfs -ls -R /seismic | awk '{print $1, $5, $6, $7, $8}' | sort -k5
echo "== totals (dirs, files, bytes)"
hdfs dfs -count /seismic
