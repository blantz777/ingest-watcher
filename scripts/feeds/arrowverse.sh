#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# HTTrack crawl, kept for good: the Arrowverse wiki is effectively frozen and its database dump
# (2025-10-26) is archived in S3 Glacier (DEEP_ARCHIVE). Not scheduled in crontab.txt -- the staged
# pages are left as they are; run this by hand (dashboard Fetch button) if a re-crawl is ever wanted.
# If a fresh dump is ever published, the dump-based equivalent would be:
#   ~/ingest/scripts/fetch-wikidump.sh arrowverse "https://s3.amazonaws.com/wikia_xml_dumps/a/ar/arrow_pages_current.xml.7z"
~/ingest/scripts/fetch-httrack.sh arrowverse "https://arrow.fandom.com/wiki/Arrowverse_Wiki" -O ~/ingest/staging/arrowverse -r3 "+arrow.fandom.com/wiki/*" "-arrow.fandom.com/wiki/Special:*" --mirror
