#!/bin/bash
exec java -XX:+UnlockDiagnosticVMOptions --sun-misc-unsafe-memory-access=warn --enable-native-access=ALL-UNNAMED -jar ~/ingest/lib/ingest-watcher-*.jar "$@"
