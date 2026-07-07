#!/bin/bash
# Usage: fetch-httrack.sh <source-name> <httrack args...>
# Runs httrack then writes a timestamp to ~/ingest/status/<source>.last_run
SOURCE=$1
shift
mkdir -p ~/ingest/status
echo "yes" | /usr/local/bin/httrack "$@"
date -u +"%Y-%m-%dT%H:%M:%SZ" > ~/ingest/status/${SOURCE}.last_run
