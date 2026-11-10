#!/bin/bash
# Checks and builds ingest-watcher (through ../cluster-build, so rag-common comes from source),
# copies the jar and run.sh to mini3, restarts the service and waits until it answers.
# SKIP_CHECKS=1 skips the checks. Any failed step stops the script.
set -euo pipefail

GIT="$(cd "$(dirname "$0")/.." && pwd)"

cd "$GIT/cluster-build"
[[ "${SKIP_CHECKS:-0}" == 1 ]] || ./check-all.sh ingest-watcher
./gradlew :ingest-watcher:clean :ingest-watcher:bootJar
cd "$GIT/ingest-watcher"

#scp -r scripts/* mini3:~/ingest/scripts
#ssh mini3 chmod -R 755 ~/ingest/scripts/*.sh
#scp scripts/crontab.txt mini3:~/ingest/scripts
#ssh mini3 "crontab ~/ingest/scripts/crontab.txt"
scp build/libs/ingest*SNAPSHOT.jar mini3:~/ingest/lib
#scp scripts/run.sh mini3:~/ingest/scripts/run.sh
#ssh mini3 mkdir -p cluster
#scp "$GIT/cluster-build/config/cluster.properties" mini3:~/cluster/cluster.properties
#ssh mini3 chmod 755 ~/ingest/scripts/run.sh

# kickstart through launchd on mini3, then wait for the status endpoint.
"$GIT/ingest-watcher/restart.sh"
