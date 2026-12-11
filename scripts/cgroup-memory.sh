# Runs inside a container (scripts/check-serving.ps1): about five times a second, one line with the epoch second, the
# cgroup's memory.current and its inactive_file. "docker stats" shows the difference of the last two.
while true; do
  current=$(cat /sys/fs/cgroup/memory.current)
  inactive=0
  while read -r key value; do
    [ "$key" = inactive_file ] && inactive=$value
  done < /sys/fs/cgroup/memory.stat
  echo "$(date +%s) $current $inactive"
  sleep 0.2
done
