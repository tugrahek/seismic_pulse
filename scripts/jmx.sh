# Prints what HiveServer2's web UI serves for a JMX query, using only bash (the Hive image has no curl or wget):
#   docker exec seismic-hiveserver2-1 bash /tmp/jmx.sh localhost 'java.lang:type=Memory'
exec 3<>/dev/tcp/$1/10002
printf 'GET /jmx?qry=%s HTTP/1.0\r\nHost: %s\r\n\r\n' "$2" "$1" >&3
sed '1,/^\r\?$/d' <&3
