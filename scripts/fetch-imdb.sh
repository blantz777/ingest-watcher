#!/bin/bash
mkdir -p ~/ingest/status
~/ingest/scripts/fetch-imdb.sh
date -u +"%Y-%m-%dT%H:%M:%SZ" > ~/ingest/status/imdb.last_run
