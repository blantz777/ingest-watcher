#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# Checks and builds ingest-watcher (through ../cluster-build, so rag-common comes from source),
# then cluster-build/ops/activate.sh copies the jar to mini3 (keeping the previous releases in
# ~/ingest/releases there), restarts the service and smoke-tests it (a failure rolls back).
# SKIP_CHECKS=1 skips the checks. Any failed step stops the script.
set -euo pipefail

# --rollback: the previous release, restarted and smoke-tested; --list: the releases kept.
case "${1:-}" in --rollback | --list) exec "$(dirname "$0")/../cluster-build/ops/activate.sh" ingest-watcher "$1" ;; esac

GIT="$(cd "$(dirname "$0")/.." && pwd)"

cd "$GIT/cluster-build"
[[ "${SKIP_CHECKS:-0}" == 1 ]] || ./check-all.sh ingest-watcher
./gradlew :ingest-watcher:clean :ingest-watcher:bootJar
cd "$GIT/ingest-watcher"

#scp -r scripts/* mini3:~/ingest/scripts
#ssh mini3 chmod -R 755 ~/ingest/scripts/*.sh
#scp scripts/crontab.txt mini3:~/ingest/scripts
#ssh mini3 "crontab ~/ingest/scripts/crontab.txt"
#scp scripts/run.sh mini3:~/ingest/scripts/run.sh
#ssh mini3 mkdir -p cluster
#scp "$GIT/cluster-build/config/cluster.properties" mini3:~/cluster/cluster.properties
#ssh mini3 chmod 755 ~/ingest/scripts/run.sh

# Release on mini3, kickstart through launchd (restart.sh), smoke test, roll back on failure.
"$GIT/cluster-build/ops/activate.sh" ingest-watcher "$GIT"/ingest-watcher/build/libs/ingest-watcher-*SNAPSHOT.jar
