#!/bin/bash
# Usage: fetch-rss.sh <feed-url> <output-dir>
# Saves the raw RSS/Atom XML; Apache Tika in the Ingestion Watcher extracts the text.
# Fixed filename so the ChangeDetector .sha256 sidecar suppresses re-ingestion of unchanged feeds.
FEED=$1
OUTDIR=$2
SOURCE=$(basename "$OUTDIR")
mkdir -p "$OUTDIR" ~/ingest/status
curl -sL "$FEED" > "$OUTDIR/feed.xml"
date -u +"%Y-%m-%dT%H:%M:%SZ" > ~/ingest/status/${SOURCE}.last_run
