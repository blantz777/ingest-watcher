#!/bin/bash
# Restarts ingest-watcher on mini3 (login agent com.lantz.ingest-watcher there) and waits until
# it answers. Uses ssh; launchd's ThrottleInterval (30 s) can delay the relaunch.
set -euo pipefail
HEALTH_URL=http://10.0.1.248:8081/ingest/status
ssh mini3 'launchctl kickstart -k "gui/$(id -u)/com.lantz.ingest-watcher"'
echo "com.lantz.ingest-watcher: kickstarted on mini3"
for _ in $(seq 1 90); do
  sleep 2
  if /usr/bin/curl -fs -o /dev/null --max-time 2 "$HEALTH_URL"; then
    echo "ingest-watcher is up ($HEALTH_URL)"
    exit 0
  fi
done
echo "ingest-watcher did not answer $HEALTH_URL within 180 s" >&2
exit 1
