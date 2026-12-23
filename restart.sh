#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# Restarts ingest-watcher on mini3 (login agent net.blantz.ingest-watcher there) and waits until
# it answers. Uses ssh; launchd's ThrottleInterval (30 s) can delay the relaunch.
set -euo pipefail
HEALTH_URL=http://10.0.1.248:8081/ingest/status
ACCESS_URL=http://10.0.1.248:8081/ingest/access
ssh mini3 'launchctl kickstart -k "gui/$(id -u)/net.blantz.ingest-watcher"'
echo "net.blantz.ingest-watcher: kickstarted on mini3"
# A planned restart, for the "Service restarting" alert (git-agent#25; cluster-build
# ops/restart-service.sh records the other services' the same way), on defiant's textfile folder.
python3 "$(cd "$(dirname "$0")" && pwd)/../cluster-build/ops/monitoring/textfile_event.py" restart service=ingest-watcher ok || true
for _ in $(seq 1 90); do
  sleep 2
  if /usr/bin/curl -fs -o /dev/null --max-time 2 "$HEALTH_URL"; then
    echo "ingest-watcher is up ($HEALTH_URL)"
    break
  fi
done
if ! /usr/bin/curl -fs -o /dev/null --max-time 2 "$HEALTH_URL"; then
  echo "ingest-watcher did not answer $HEALTH_URL within 180 s" >&2
  exit 1
fi

# Can fetch scripts write to staging? (StagingAccessCheck; after a JDK change macOS waits for
# Full Disk Access to be granted to the new java binary, and every fetch hangs.)
for _ in $(seq 1 30); do
  sleep 2
  ACCESS=$(/usr/bin/curl -fs --max-time 2 "$ACCESS_URL" || true)
  RESULT=$(printf '%s' "$ACCESS" | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except ValueError:
    sys.exit(2)
if not d.get("checkedAt"):
    sys.exit(2)
for x in d.get("dirs", []):
    if x["state"] != "ok":
        print("  %s: %s -- %s" % (x["dir"], x["state"], x["detail"]))
sys.exit(0 if d.get("ok") else 1)
') && STATUS=0 || STATUS=$?
  if [ "$STATUS" -eq 0 ]; then
    echo "staging is writable"
    exit 0
  elif [ "$STATUS" -eq 1 ]; then
    echo "ingest-watcher can't write to staging; fetches will fail:" >&2
    echo "$RESULT" >&2
    exit 1
  fi
done
echo "no staging check result from $ACCESS_URL within 60 s" >&2
exit 1
