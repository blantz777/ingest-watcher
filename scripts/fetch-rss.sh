#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# Usage: fetch-rss.sh <feed-url> <output-dir>
# Saves the raw RSS/Atom XML as feed.xml. After the fetch, ingest-watcher's FeedSplitter writes each
# item as its own document (items/<id>.md) and prunes old ones; feed.xml itself isn't ingested.
#
# The download goes to a temp file (*.tmp is ignored by the scanner) and is moved into place only
# if curl succeeded and returned something. That makes the swap atomic -- the scanner can never see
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
