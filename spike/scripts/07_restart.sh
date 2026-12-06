#!/usr/bin/env bash
# Restart, crash recovery and physical backup at the current density. Run on the database machine.
set -u
cd "$(dirname "$0")/.."
MIX="$HOME/.local/bin/mise x -- mix run"
sql() { podman exec vdb-spike mariadb -h127.0.0.1 -P3307 -uroot -pspike-root -N -e "$1" 2>/dev/null; }
now() { date +%s.%N; }
since() { echo "$(now) - $1" | bc | xargs printf '%.1f'; }
wait_ready() { until sql 'select 1' >/dev/null; do sleep 0.2; done; }
echo "### restart, crash and backup at $(sql 'select count(*) from information_schema.schemata where schema_name like "vdb%"') databases ($(date -u +%FT%TZ))"
echo
echo "## clean restart"
t=$(now); podman stop -t 1800 vdb-spike >/dev/null; echo "  clean shutdown:                 $(since $t) s"
t=$(now); podman start vdb-spike >/dev/null; wait_ready; echo "  start until first query works:  $(since $t) s"
$MIX scripts/08_touch.exs "first touch after restart" 300 2>&1 | grep -v "^$"
$MIX scripts/08_touch.exs "second pass" 300 2>&1 | grep -v "^$"
echo "  open files after touches: $(podman exec vdb-spike sh -c 'ls /proc/1/fd | wc -l'), RSS $(( $(ps -o rss= -p $(pgrep -x mariadbd | head -1)) / 1024 )) MiB"
echo
echo "## crash (SIGKILL under write load)"
$MIX scripts/09_writeload.exs load 40 >/dev/null 2>&1 &
sleep 15
podman kill -s KILL vdb-spike >/dev/null; sleep 1
wait
t=$(now); podman start vdb-spike >/dev/null; wait_ready; echo "  start until first query works:  $(since $t) s"
podman logs --since 2m vdb-spike 2>&1 | grep -iE "recover|crash|starting|ready for connections|rolled|log sequence" | cut -c1-170 | tail -12 | sed 's/^/    /'
$MIX scripts/09_writeload.exs verify 2>&1 | grep -v "^$"
$MIX scripts/08_touch.exs "first touch after crash" 300 2>&1 | grep -v "^$"
echo
echo "## physical backup (mariadb-backup)"
podman exec vdb-spike rm -rf /tmp/bk
t=$(now)
podman exec vdb-spike mariadb-backup --backup --target-dir=/tmp/bk --host=127.0.0.1 --port=3307 --user=root --password=spike-root --open-files-limit=520000 > results/backup.log 2>&1
echo "  exit status $? after $(since $t) s; size $(podman exec vdb-spike du -sm /tmp/bk 2>/dev/null | cut -f1) MiB; last line: $(tail -1 results/backup.log | cut -c1-120)"
podman exec vdb-spike rm -rf /tmp/bk
