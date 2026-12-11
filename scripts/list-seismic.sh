# Every directory and file below /seismic, then a checksum per file (input of check_uc2_day.py). Runs in a client
# container, not in the NameNode's:  .\scripts\hdfs-client.ps1 -Script list-seismic.sh -Out out\logs\<name>.txt
echo "== listing"
hdfs dfs -ls -R /seismic | awk '{print $1, $5, $6, $7, $8}' | sort -k5
echo "== checksums"
hdfs dfs -ls -R /seismic | awk '$1 ~ /^-/ {print $8}' | sort | xargs hdfs dfs -checksum
echo "== totals (dirs, files, bytes)"
hdfs dfs -count /seismic
