#!/bin/bash

mv /home/brian/ingest/logs/ingest.log /home/brian/ingest/logs/ingest.log.last
exec java -XX:+UnlockDiagnosticVMOptions --sun-misc-unsafe-memory-access=warn --enable-native-access=ALL-UNNAMED -jar ~/ingest/lib/ingest-watcher-*.jar "$@" 2>&1 >/home/brian/ingest/logs/ingest.log
