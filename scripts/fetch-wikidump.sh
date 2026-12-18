#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# Usage: fetch-wikidump.sh <source> <dump-url>
# Keeps a Fandom wiki's staging dir in step with its "Current pages" database dump
# (https://<wiki>.fandom.com/wiki/Special:Statistics), replacing the old HTTrack crawl.
#
# Each wiki's dump always lives at the same URL; Fandom overwrites the file when a new dump is
# generated (on request, not on a schedule). So this script asks S3 for the file's ETag first and
# only downloads and converts when it changed -- a run with no new dump costs one HEAD request.
# The converter (wikidump/convert_dump.py) rewrites only articles whose text changed and, with
# --prune, deletes articles that are gone, so ingest-watcher re-ingests just the differences.
#
# A dump that sat unrequested for about a year is moved to S3 Glacier ("DEEP_ARCHIVE") and returns
# 403 until a wiki admin requests a fresh one; that is reported and the existing articles are kept.
# last_run is written only when the staging dir is known to match the current dump.
#
# Storage: dumps (hundreds of MB) and their temporary extraction (several GB) go under
# ~/ingest/wikidump, which on mini3 is a symlink to /Volumes/Shuttle/ingest/wikidump -- the system
# disk is small. If that drive isn't mounted the script stops rather than fill the system disk.
SOURCE=$1
URL=$2
STATE=~/ingest/wikidump/$SOURCE
OUTDIR=~/ingest/staging/$SOURCE
PYTHON=${WIKIDUMP_PYTHON:-~/ingest/wikidump-venv/bin/python}
CONVERTER=${WIKIDUMP_CONVERTER:-~/ingest/scripts/wikidump/convert_dump.py}
if [ -L ~/ingest/wikidump ] && [ ! -d ~/ingest/wikidump/ ]; then
  echo "fetch-wikidump: ~/ingest/wikidump -> $(readlink ~/ingest/wikidump) is not available (drive not mounted?)" >&2
  exit 1
fi
mkdir -p "$STATE" "$OUTDIR" ~/ingest/status || exit 1

stamp() { date -u +"%Y-%m-%dT%H:%M:%SZ" > ~/ingest/status/${SOURCE}.last_run; }

HEADERS=$(curl -sfI --max-time 60 "$URL")
if [ $? -ne 0 ]; then
  echo "fetch-wikidump: cannot reach $URL" >&2
  exit 1
fi
ETAG=$(printf '%s\n' "$HEADERS" | tr -d '\r' | awk -F': ' 'tolower($1)=="etag"{print $2}')

if [ -n "$ETAG" ] && [ "$ETAG" = "$(cat "$STATE/etag" 2>/dev/null)" ]; then
  echo "fetch-wikidump: $SOURCE dump unchanged ($ETAG)"
  stamp
  exit 0
fi

DUMP="$STATE/${URL##*/}"
if ! curl -sSf --max-time 7200 -o "$DUMP.tmp" "$URL" || [ ! -s "$DUMP.tmp" ]; then
  # S3 answers HEAD with 200 for an archived dump and refuses only the download (403), with the
  # reason in the error body.
  if curl -s --max-time 60 -r 0-0 "$URL" | grep -q DEEP_ARCHIVE; then
    echo "fetch-wikidump: $SOURCE dump is archived (DEEP_ARCHIVE); request a new dump on the wiki's Special:Statistics page" >&2
  else
    echo "fetch-wikidump: download of $URL failed" >&2
  fi
  rm -f "$DUMP.tmp"
  exit 1
fi
mv "$DUMP.tmp" "$DUMP"

if ! "$PYTHON" "$CONVERTER" "$DUMP" "$OUTDIR" --prune; then
  echo "fetch-wikidump: conversion of $DUMP failed" >&2
  exit 1
fi
echo "$ETAG" > "$STATE/etag"
stamp
