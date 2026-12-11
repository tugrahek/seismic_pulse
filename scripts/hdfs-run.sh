# Runs one shell command line (hdfs dfs ... | grep ... | sort ...) and prints its output, standard error included, without the
# client's log4j warning (run in a client container by scripts/hdfs-client.ps1 -Command, never inside the NameNode's).
cmd=${1:?usage: hdfs-run.sh '<command line>'}
bash -c "$cmd" 2>&1 | grep -v 'log4j.properties is not found'
exit "${PIPESTATUS[0]}"
