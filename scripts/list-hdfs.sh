# Every directory and file below an HDFS path, then a checksum per file; the format of list-seismic.sh for any path. Runs
# inside the namenode container:  docker cp scripts/list-hdfs.sh seismic-namenode-1:/tmp/ && docker exec \
#   seismic-namenode-1 bash /tmp/list-hdfs.sh /spike/phase1/live > out/logs/<name>.txt
path=${1:?usage: list-hdfs.sh <hdfs path>}
echo "== listing"
hdfs dfs -ls -R "$path" | awk '{print $1, $5, $6, $7, $8}' | sort -k5
echo "== checksums"
hdfs dfs -ls -R "$path" | awk '$1 ~ /^-/ {print $8}' | sort | xargs -r hdfs dfs -checksum
echo "== totals (dirs, files, bytes)"
hdfs dfs -count "$path"
