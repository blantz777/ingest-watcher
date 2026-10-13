#!/bin/bash
# Usage: fetch-rss.sh <feed-url> <output-dir>
# Saves the raw RSS/Atom XML; Apache Tika in the Ingestion Watcher extracts the text.
# Fixed filename so the ChangeDetector .sha256 sidecar suppresses re-ingestion of unchanged feeds.
#
# The download goes to a temp file (*.tmp is ignored by the watcher) and is moved into place only
# if curl succeeded and returned something. That makes the swap atomic -- the watcher can never see
# a half-written feed.xml -- and a failed fetch leaves the previous good feed.xml untouched.
# last_run is only written on success, so the dashboard's "fresh" really means "last fetch worked".
FEED=$1
OUTDIR=$2
SOURCE=$(basename "$OUTDIR")
mkdir -p "$OUTDIR" ~/ingest/status
TMP="$OUTDIR/feed.xml.$$.tmp"
if curl -sfL --max-time 120 "$FEED" > "$TMP" && [ -s "$TMP" ]; then
  mv "$TMP" "$OUTDIR/feed.xml"
  date -u +"%Y-%m-%dT%H:%M:%SZ" > ~/ingest/status/${SOURCE}.last_run
else
  echo "fetch-rss: failed to fetch $FEED" >&2
  rm -f "$TMP"
  exit 1
fi
