#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

[[ -e /Users/brian/ingest/logs/ingest.log ]] && mv /Users/brian/ingest/logs/ingest.log /Users/brian/ingest/logs/ingest.log.last
# ">log 2>&1" (stdout to the log, then stderr to the same place). The old "2>&1 >log" sent stderr
# to wherever run.sh's own stdout went (launchd's /dev/null), so startup errors were lost.
exec java -XX:+UnlockDiagnosticVMOptions --sun-misc-unsafe-memory-access=warn --enable-native-access=ALL-UNNAMED -jar /Users/brian/ingest/lib/ingest-watcher-*.jar "$@" >/Users/brian/ingest/logs/ingest.log 2>&1
