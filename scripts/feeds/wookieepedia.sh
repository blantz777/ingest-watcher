#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# Wookieepedia from its "Current pages" database dump (replaces the HTTrack crawl). See ../fetch-wikidump.sh.
~/ingest/scripts/fetch-wikidump.sh wookieepedia "https://s3.amazonaws.com/wikia_xml_dumps/s/st/starwars_pages_current.xml.7z"
