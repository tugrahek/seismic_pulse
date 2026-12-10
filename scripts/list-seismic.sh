# Every directory and file below /seismic, then a checksum per file (input of check_uc2_day.py). Runs inside the
# namenode container:  docker cp scripts/list-seismic.sh seismic-namenode-1:/tmp/ && docker exec seismic-namenode-1 \
#   bash /tmp/list-seismic.sh > out/logs/<name>.txt
echo "== listing"
hdfs dfs -ls -R /seismic | awk '{print $1, $5, $6, $7, $8}' | sort -k5
echo "== checksums"
hdfs dfs -ls -R /seismic | awk '$1 ~ /^-/ {print $8}' | sort | xargs hdfs dfs -checksum
echo "== totals (dirs, files, bytes)"
hdfs dfs -count /seismic
