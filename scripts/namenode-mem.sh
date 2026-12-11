# Runs inside the NameNode container (docker exec seismic-namenode-1 sh /tmp/namenode-mem.sh): the cgroup memory split,
# the NameNode JVM's resident size and its GC/heap numbers from the web UI's JMX servlet (curl is in the image).
echo "== cgroup memory"
echo "current $(cat /sys/fs/cgroup/memory.current)  max $(cat /sys/fs/cgroup/memory.max)"
grep -E '^(anon|file|active_file|inactive_file|file_mapped|slab|kernel_stack|sock|shmem|pagetables) ' /sys/fs/cgroup/memory.stat
echo "== java process"
for p in /proc/[0-9]*; do
  if grep -q java "$p/cmdline" 2>/dev/null; then
    echo "pid ${p#/proc/} $(grep -E '^(VmRSS|RssAnon|RssFile)' $p/status | tr -s ' \n' ' ')"
  fi
done
echo "== jmx"
curl -s 'http://localhost:9870/jmx?qry=java.lang:type=Memory' | tr -d '\n ' | sed 's/.*"HeapMemoryUsage"/HeapMemoryUsage/;s/"Verbose".*//'
echo
curl -s 'http://localhost:9870/jmx?qry=java.lang:type=GarbageCollector,name=*' | tr -d '\n ' | grep -o '"name":"[^"]*"\|"CollectionCount":[0-9]*\|"CollectionTime":[0-9]*' | tr '\n' ' '
echo
curl -s 'http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem' | tr -d ' ' | grep -E '"(FilesTotal|BlocksTotal)"' | tr -d '\n'
echo
