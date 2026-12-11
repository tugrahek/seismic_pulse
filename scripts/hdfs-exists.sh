# Exit code 0 when the HDFS path exists (run in a client container by scripts/hdfs-client.ps1, never inside the NameNode's).
hdfs dfs -test -e "${1:?usage: hdfs-exists.sh <hdfs path>}"
