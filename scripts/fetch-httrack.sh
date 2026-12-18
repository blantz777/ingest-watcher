#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# Usage: fetch-httrack.sh <source-name> <httrack args...>
# Runs httrack, then writes a timestamp to ~/ingest/status/<source>.last_run -- but only if the
# mirror actually completed.
#
# HTTrack's exit code can't be used for this: it returns 0 even when the target is unreachable.
# What it does reliably write is a final "mirror complete in ..." line to hts-log.txt in the output
# dir (-O); a failed session ("No data seems to have been transferred ...") has no such line. So
# success = hts-log.txt was rewritten by this run AND contains that line. Link-level errors
# ("N errors") on an otherwise complete mirror are normal and still count as success.
SOURCE=$1
shift
HTTRACK=${HTTRACK:-/usr/local/bin/httrack}
mkdir -p ~/ingest/status

# Output dir = the argument after -O (which may be "path,cachepath"); httrack defaults to $PWD.
OUTDIR=$PWD
prev=
for arg in "$@"; do
  if [ "$prev" = "-O" ]; then OUTDIR=${arg%%,*}; fi
  prev=$arg
done

MARK=$(mktemp)
echo "yes" | "$HTTRACK" "$@"
LOG="$OUTDIR/hts-log.txt"
if [ -f "$LOG" ] && [ "$LOG" -nt "$MARK" ] && grep -q "mirror complete" "$LOG"; then
  rm -f "$MARK"
  date -u +"%Y-%m-%dT%H:%M:%SZ" > ~/ingest/status/${SOURCE}.last_run
else
  rm -f "$MARK"
  echo "fetch-httrack: mirror of $SOURCE did not complete (no 'mirror complete' in $LOG)" >&2
  exit 1
fi
