# Every directory and file below an HDFS path, then a checksum per file; the format of list-seismic.sh for any path. Runs
# in a client container, not in the NameNode's:  .\scripts\hdfs-client.ps1 -Script list-hdfs.sh -Path /spike/phase1/live -Out out\logs\<name>.txt
path=${1:?usage: list-hdfs.sh <hdfs path>}
echo "== listing"
hdfs dfs -ls -R "$path" | awk '{print $1, $5, $6, $7, $8}' | sort -k5
echo "== checksums"
hdfs dfs -ls -R "$path" | awk '$1 ~ /^-/ {print $8}' | sort | xargs -r hdfs dfs -checksum
echo "== totals (dirs, files, bytes)"
hdfs dfs -count "$path"
