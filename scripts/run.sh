#!/bin/bash

mv /Users/brian/ingest/logs/ingest.log /Users/brian/ingest/logs/ingest.log.last
exec java -XX:+UnlockDiagnosticVMOptions --sun-misc-unsafe-memory-access=warn --enable-native-access=ALL-UNNAMED -jar /Users/brian/ingest/lib/ingest-watcher-*.jar "$@" 2>&1 >/Users/brian/ingest/logs/ingest.log
